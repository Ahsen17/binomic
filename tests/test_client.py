"""Client semantics: registration, submit branches, context lifecycle."""

import logging
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, cast

import pytest
from opentelemetry import trace
from opentelemetry.trace import SpanKind
from pytest_mock import MockerFixture
from result import Err, Ok

from binomic.base import (
    ConfigurationError,
    UnsupportedError,
    ValidationError,
)
from binomic.broker import (
    Broker,
    BrokerError,
    DeadLetterEntryNotFoundError,
    Message,
    MessageEntry,
    QueueCapacityError,
    RedisBroker,
)
from binomic.broker.constants import DEFAULT_NAMESPACE
from binomic.client import (
    Binomic,
    BinomicConfig,
    BinomicFactory,
    DeadLetters,
    Results,
)
from binomic.otel.signatures import (
    MESSAGING_DESTINATION_NAME,
    TASK_NAME,
)
from binomic.task import (
    DuplicateTaskError,
    TaskDiscoveryError,
    TaskNotFoundError,
    TaskSpec,
)

APP_SOURCE = """\
from binomic.task import task


@task("default", mode="direct")
async def alpha() -> None: ...


@task("cronq", mode="cron", cron="*/5 * * * *")
async def cronned() -> None: ...


@task("cronq", mode="interval", interval=10.0)
async def ticked() -> None: ...
"""


@pytest.fixture(scope="module")
def client_app(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A task package with one task of every schedulable mode."""

    root = tmp_path_factory.mktemp("clientapp")
    pkg = root / "clientapp"
    pkg.mkdir()
    (pkg / "__init__.py").touch()
    (pkg / "tasks.py").write_text(APP_SOURCE, encoding="utf-8")

    sys.path.insert(0, str(root))
    return root


@pytest.fixture
def config() -> BinomicConfig:

    return BinomicConfig(queues=["default", "scheduledq", "cronq"])


@pytest.fixture
def make_client(
    client_app: Path,
    config: BinomicConfig,
    fake_broker_backend: None,
) -> Callable[..., Binomic]:
    """Build a client over the sample app with a fakeredis backend."""

    root = str(client_app)
    if root not in sys.path:
        sys.path.insert(0, root)

    def _make(
        module_name: str | Sequence[str] = "clientapp", **overrides: Any
    ) -> Binomic:

        fields: dict[str, Any] = {"config": config}
        fields.update(overrides)

        return Binomic(
            broker_dsn="redis://localhost:6379/0",
            module_name=module_name,
            **fields,
        )

    return _make


class TestConstruction:
    def test_autodiscovers_the_module(self, make_client: Callable[..., Binomic]) -> None:

        client = make_client()

        assert {"alpha", "cronned", "ticked"} <= {spec.name for spec in client._registry}

    def test_unknown_module_fails_construction(
        self, make_client: Callable[..., Binomic]
    ) -> None:

        with pytest.raises(TaskDiscoveryError, match="not found"):
            make_client(module_name="no_such_pkg_xyz")

    @pytest.mark.parametrize("bad_modules", ["", [], ["a", "a"], ["a", "a.b"]])
    def test_invalid_module_names_rejected(
        self,
        make_client: Callable[..., Binomic],
        bad_modules: str | list[str],
    ) -> None:

        with pytest.raises(ValidationError):
            make_client(module_name=bad_modules)

    async def test_autodiscovers_multiple_packages_and_uses_default_namespace(
        self,
        make_client: Callable[..., Binomic],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mocker: MockerFixture,
    ) -> None:

        for pkg_name, fn_name, mode_clause in (
            ("c_mod_a", "multi_direct", 'mode="direct"'),
            ("c_mod_b", "multi_cron", 'mode="cron", cron="*/5 * * * *"'),
        ):
            pkg = tmp_path / pkg_name
            pkg.mkdir()
            (pkg / "__init__.py").touch()
            (pkg / "tasks.py").write_text(
                "from binomic.task import task\n\n\n"
                f'@task("default", {mode_clause})\n'
                f"async def {fn_name}() -> None: ...\n",
                encoding="utf-8",
            )

        monkeypatch.syspath_prepend(tmp_path)

        master = mocker.Mock()
        master.start = mocker.AsyncMock()
        master.close = mocker.AsyncMock()
        captured_master = mocker.patch(
            "binomic.client.client.Master", return_value=master
        )

        client = make_client(module_name=["c_mod_a", "c_mod_b"])

        assert client._module_name == ("c_mod_a", "c_mod_b")
        assert {"multi_direct", "multi_cron"} <= {spec.name for spec in client._registry}

        async with client:
            assert isinstance(client._broker, RedisBroker)
            assert client._broker._group == DEFAULT_NAMESPACE
            assert captured_master.call_args.kwargs["module_name"] == (
                "c_mod_a",
                "c_mod_b",
            )
            assert client._scheduler is not None
            assert client._scheduler._scheduler is not None
            jobs = client._scheduler._scheduler.get_jobs()
            assert [job.args[1].task for job in jobs] == ["multi_cron"]

    def test_duplicate_task_names_across_packages_fail(
        self,
        make_client: Callable[..., Binomic],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:

        for pkg_name in ("c_dup_a", "c_dup_b"):
            pkg = tmp_path / pkg_name
            pkg.mkdir()
            (pkg / "__init__.py").touch()
            (pkg / "tasks.py").write_text(
                "from binomic.task import task\n\n\n"
                '@task("default", mode="direct")\n'
                "async def duplicate_job() -> None: ...\n",
                encoding="utf-8",
            )

        monkeypatch.syspath_prepend(tmp_path)

        with pytest.raises(DuplicateTaskError):
            make_client(module_name=["c_dup_a", "c_dup_b"])


class TestSubmit:
    async def test_direct_enqueues_immediately(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
    ) -> None:

        client = make_client()
        await client.start()

        message = make_message(task="alpha")
        res = await client.submit(message)

        broker = client._broker
        assert isinstance(broker, RedisBroker)
        entries = await broker._ensure_client().xrange(
            f"{broker._group}:default:stream", "-", "+"
        )
        assert entries is not None
        assert len(entries) == 1

        assert isinstance(res, Ok)
        entry = res.ok_value
        assert entry.id == entries[0][0]
        assert entry.queue == "default"
        assert entry.message.id == message.id
        assert entry.message.task == "alpha"

        await client.close()

    async def test_unknown_task_returns_err(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
    ) -> None:

        client = make_client()
        await client.start()

        res = await client.submit(make_message(task="ghost"))

        assert isinstance(res, Err)
        assert isinstance(res.err_value, TaskNotFoundError)

        await client.close()

    async def test_scheduled_modes_are_not_submittable(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
    ) -> None:

        client = make_client()
        await client.start()

        res = await client.submit(make_message(task="cronned"))

        assert isinstance(res, Err)
        assert isinstance(res.err_value, ValidationError)
        assert res.err_value.extra == {"task": "cronned", "mode": "cron"}

        await client.close()

    async def test_enqueue_degradation_returns_err_without_counting(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        mocker: MockerFixture,
        otel_sdk: Any,
    ) -> None:

        client = make_client(
            config=BinomicConfig(
                queues=["default", "scheduledq", "cronq"],
                otel_enabled=True,
            )
        )
        await client.start()
        mocker.patch.object(client, "_enqueue", return_value=None)
        spy = mocker.spy(client._submissions, "add")

        res = await client.submit(make_message(task="alpha"))

        assert isinstance(res, Err)
        assert isinstance(res.err_value, BrokerError)
        spy.assert_not_called()

        await client.close()

    async def test_malformed_scheduled_specs_raise_configuration_error(
        self, make_client: Callable[..., Binomic]
    ) -> None:

        client = make_client()
        client._registry._specs["bad_interval"] = TaskSpec(
            name="bad_interval",
            queue="default",
            func=lambda: None,
            mode="interval",
            interval=0,
        )

        with pytest.raises(ConfigurationError, match="interval"):
            await client._register_interval_cron_tasks()

        client._registry._specs.pop("bad_interval")
        client._registry._specs["bad_cron"] = TaskSpec(
            name="bad_cron",
            queue="default",
            func=lambda: None,
            mode="cron",
            cron="",
        )

        with pytest.raises(ConfigurationError, match="cron"):
            await client._register_interval_cron_tasks()

        await client.close()


class TestContext:
    async def test_config_knobs_flow_into_the_worker_policy(
        self,
        make_client: Callable[..., Binomic],
        mocker: MockerFixture,
    ) -> None:
        """Every user-facing knob on BinomicConfig reaches the WorkerPolicy
        the master is assembled with."""

        master = mocker.Mock()
        master.start = mocker.AsyncMock()
        master.close = mocker.AsyncMock()
        captured = mocker.patch("binomic.client.client.Master", return_value=master)

        client = make_client(
            config=BinomicConfig(
                queues=["default"],
                workers=2,
                concurrency=7,
                max_attempts=5,
                task_timeout=12.5,
                read_count=3,
                poll_interval=0.2,
                heartbeat_interval=1.5,
                reclaim_interval=45.0,
                dlq_retention=60.0,
                result_ttl=120.0,
            )
        )

        async with client:
            policy = captured.call_args.kwargs["policy"].worker_policy

        assert policy.concurrency == 7
        assert policy.max_attempts == 5
        assert policy.task_timeout == 12.5
        assert policy.read_count == 3
        assert policy.poll_interval == 0.2
        assert policy.heartbeat_interval == 1.5
        assert policy.reclaim_interval == 45.0
        assert policy.dlq_retention == 60.0
        assert policy.result_ttl == 120.0

    async def test_registers_cron_and_interval_jobs(
        self,
        make_client: Callable[..., Binomic],
        mocker: MockerFixture,
    ) -> None:
        """Entering the context registers every cron/interval task as a job
        whose body enqueues the task's message; the Master is assembled but
        mocked out here — real supervision is the integration suite's job."""

        master = mocker.Mock()
        master.start = mocker.AsyncMock()
        master.close = mocker.AsyncMock()
        mocker.patch("binomic.client.client.Master", return_value=master)

        client = make_client()

        async with client:
            scheduler = client._scheduler
            assert scheduler is not None
            underlying = scheduler._scheduler
            assert underlying is not None
            jobs = underlying.get_jobs()
            by_kind = sorted((type(job.trigger).__name__, job.args[0]) for job in jobs)
            assert by_kind == [
                ("CronTrigger", "cronq"),
                ("IntervalTrigger", "cronq"),
            ]

            # Each periodic job carries a prebuilt Message for its task.
            for job in jobs:
                assert isinstance(job.args[1], Message)
                assert job.args[1].task in {"cronned", "ticked"}

        # Torn down: master first, then the client's own resources.
        master.close.assert_awaited_once()
        assert client._broker is None
        assert client._scheduler is None

    async def test_master_failure_propagates_and_still_closes(
        self,
        make_client: Callable[..., Binomic],
        mocker: MockerFixture,
    ) -> None:

        master = mocker.Mock()
        master.start = mocker.AsyncMock(side_effect=RuntimeError("boom"))
        master.close = mocker.AsyncMock()
        mocker.patch("binomic.client.client.Master", return_value=master)

        client = make_client()

        # anyio's task group wraps the child failure in an ExceptionGroup.
        with pytest.raises(BaseExceptionGroup) as exc_info:
            async with client:
                pass

        assert any(
            isinstance(exc, RuntimeError) and "boom" in str(exc)
            for exc in exc_info.value.exceptions
        )
        master.close.assert_awaited_once()
        assert client._broker is None

    async def test_close_is_idempotent(
        self, make_client: Callable[..., Binomic], mocker: MockerFixture
    ) -> None:

        master = mocker.Mock()
        master.start = mocker.AsyncMock()
        master.close = mocker.AsyncMock()
        mocker.patch("binomic.client.client.Master", return_value=master)

        client = make_client()

        async with client:
            pass

        # Context exit already closed everything; a second close is a no-op.
        await client.close()

        assert client._broker is None
        assert client._scheduler is None


class TestStartClose:
    async def test_start_wires_broker_and_scheduler(
        self, make_client: Callable[..., Binomic]
    ) -> None:

        client = make_client()
        await client.start()

        assert isinstance(client._broker, RedisBroker)
        assert client._broker._running
        assert client._scheduler is not None

        await client.close()

    async def test_close_releases_everything(
        self, make_client: Callable[..., Binomic]
    ) -> None:

        client = make_client()
        await client.start()
        await client.close()

        assert client._broker is None
        assert client._scheduler is None


class TestBinomicFactory:
    def test_create_returns_singleton(
        self, client_app: Path, config: BinomicConfig
    ) -> None:

        # The fixture materialises the sample app and puts it on sys.path;
        # without requesting it here, xdist may run this test in a worker
        # that never discovered the package.
        assert client_app.is_dir()

        factory = BinomicFactory(
            broker_dsn="redis://localhost:6379/0",
            module_name="clientapp",
            config=config,
        )

        assert factory.create() is factory.create()

    def test_create_builds_a_binomic(
        self, client_app: Path, config: BinomicConfig
    ) -> None:

        assert client_app.is_dir()

        client = BinomicFactory(
            broker_dsn="redis://localhost:6379/0",
            module_name="clientapp",
            config=config,
        ).create()

        assert isinstance(client, Binomic)
        assert client._module_name == ("clientapp",)

    def test_factory_rejects_invalid_module_names(self, config: BinomicConfig) -> None:

        with pytest.raises(ValidationError):
            BinomicFactory(
                broker_dsn="redis://localhost:6379/0",
                module_name=["pkg", "pkg.sub"],
                config=config,
            )


class TestTelemetrySubmission:
    async def test_direct_submit_emits_a_producer_span(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        otel_sdk: Any,
    ) -> None:

        span_exporter, _ = otel_sdk
        span_exporter.clear()

        client = make_client(
            config=BinomicConfig(
                queues=["default", "scheduledq", "cronq"],
                otel_enabled=True,
            )
        )
        await client.start()

        message = make_message(task="alpha")
        await client.submit(message)

        (create,) = [
            span
            for span in span_exporter.get_finished_spans()
            if span.name == "create default"
        ]

        assert create.kind is SpanKind.PRODUCER
        assert create.attributes is not None
        assert create.attributes["messaging.operation.name"] == "create"

        broker = client._broker
        assert isinstance(broker, RedisBroker)

        context = await broker.trace_context("default", str(message.id))
        assert context is not None
        assert context["traceparent"].startswith("00-")

        await client.close()

    async def test_disabled_submission_stores_no_context(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        otel_sdk: Any,
    ) -> None:

        span_exporter, _ = otel_sdk
        span_exporter.clear()

        client = make_client()
        await client.start()

        message = make_message(task="alpha")
        await client.submit(message)

        assert not span_exporter.get_finished_spans()

        broker = client._broker
        assert isinstance(broker, RedisBroker)
        assert await broker.trace_context("default", str(message.id)) is None

        await client.close()


def _rejection_points(metric_reader: Any) -> list[Any]:
    """Collect every ``binomic.task.rejections`` data point accumulated."""

    points: list[Any] = []
    data = metric_reader.get_metrics_data()
    for resource_metrics in data.resource_metrics if data else []:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                if metric.name == "binomic.task.rejections":
                    points.extend(metric.data.data_points)

    return points


class TestCapacityRejection:
    async def test_direct_rejection_raises_and_counts(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        otel_sdk: Any,
    ) -> None:

        _, metric_reader = otel_sdk

        client = make_client(
            config=BinomicConfig(
                queues=["default", "scheduledq", "cronq"],
                capacity=1,
                otel_enabled=True,
            )
        )
        await client.start()

        first = await client.submit(make_message(task="alpha"))
        assert isinstance(first, Ok)

        rejected = await client.submit(make_message(task="alpha"))

        assert isinstance(rejected, Err)
        assert isinstance(rejected.err_value, QueueCapacityError)
        assert rejected.err_value.current == 1
        assert rejected.err_value.capacity == 1

        points = _rejection_points(metric_reader)
        assert sum(int(point.value) for point in points) >= 1
        assert any(
            point.attributes.get(TASK_NAME) == "alpha"
            and point.attributes.get(MESSAGING_DESTINATION_NAME) == "default"
            for point in points
        )

        await client.close()

    async def test_scheduled_rejection_is_counted_and_dropped(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        otel_sdk: Any,
    ) -> None:

        _, metric_reader = otel_sdk

        client = make_client(
            config=BinomicConfig(
                queues=["default", "scheduledq", "cronq"],
                capacity=1,
                otel_enabled=True,
            )
        )
        await client.start()

        broker = client._broker
        assert isinstance(broker, RedisBroker)
        assert (
            await broker.enqueue("scheduledq", make_message(task="cronned")) is not None
        )

        before = sum(int(point.value) for point in _rejection_points(metric_reader))

        # A scheduler job has no caller channel: nothing escapes the call and
        # the rejection lands in the counter instead.
        await client._deliver_scheduled("scheduledq", make_message(task="cronned"))

        after = sum(int(point.value) for point in _rejection_points(metric_reader))
        assert after == before + 1

        await client.close()

    async def test_periodic_round_keeps_its_producer_span(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        otel_sdk: Any,
    ) -> None:
        """Cron/interval rounds go through ``_enqueue``: each delivery
        produces its own producer span and trace context."""

        span_exporter, _ = otel_sdk
        span_exporter.clear()

        client = make_client(
            config=BinomicConfig(
                queues=["default", "scheduledq", "cronq"], otel_enabled=True
            )
        )
        await client.start()

        message = make_message(task="cronned")
        await client._deliver_scheduled("cronq", message)

        assert any(
            span.name == "create cronq" for span in span_exporter.get_finished_spans()
        )

        broker = client._broker
        assert isinstance(broker, RedisBroker)
        context = await broker.trace_context("cronq", str(message.id))
        assert context is not None
        assert context["traceparent"].startswith("00-")

        await client.close()

    async def test_disabled_telemetry_emits_no_rejections(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        otel_sdk: Any,
    ) -> None:

        _, metric_reader = otel_sdk

        client = make_client(
            config=BinomicConfig(queues=["default", "scheduledq", "cronq"], capacity=1)
        )
        await client.start()

        # Gated off: no counter exists, so nothing can be emitted.
        assert client._rejections is None

        broker = client._broker
        assert isinstance(broker, RedisBroker)
        assert (
            await broker.enqueue("scheduledq", make_message(task="cronned")) is not None
        )

        before = sum(int(point.value) for point in _rejection_points(metric_reader))
        await client._deliver_scheduled("scheduledq", make_message(task="cronned"))
        after = sum(int(point.value) for point in _rejection_points(metric_reader))

        assert after == before

        await client.close()

    async def test_scheduled_rejection_logs_and_drops(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        caplog: pytest.LogCaptureFixture,
    ) -> None:

        client = make_client(
            config=BinomicConfig(
                queues=["default", "scheduledq", "cronq"],
                capacity=1,
            )
        )
        await client.start()

        broker = client._broker
        assert isinstance(broker, RedisBroker)
        assert (
            await broker.enqueue("scheduledq", make_message(task="cronned")) is not None
        )

        # A scheduler job has no caller channel: the rejection is logged,
        # counted and dropped — nothing propagates out of the delivery call.
        with caplog.at_level(logging.WARNING, logger="binomic.client.client"):
            await client._deliver_scheduled("scheduledq", make_message(task="cronned"))

        assert any(
            "queue capacity reached" in record.getMessage() for record in caplog.records
        )
        entries = await broker._ensure_client().xrange(
            f"{broker._group}:scheduledq:stream", "-", "+"
        )
        assert entries is not None
        assert len(entries) == 1

        await client.close()


class TestBrokerCapability:
    async def test_enabled_submit_survives_a_broker_without_telemetry(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
        otel_sdk: Any,
    ) -> None:

        class LegacyBroker:
            """Shape-compatible Broker predating the context handoff."""

            def __init__(self) -> None:

                self.calls: list[tuple[str, Message]] = []

            async def enqueue(self, queue: str, message: Message) -> MessageEntry:

                self.calls.append((queue, message))

                return MessageEntry(
                    id="1-0",
                    queue=queue,
                    message=message,
                    enqueued_at=1.0,
                )

        client = make_client(
            config=BinomicConfig(
                queues=["default", "scheduledq", "cronq"],
                otel_enabled=True,
            )
        )
        legacy = LegacyBroker()
        client._broker = cast("Broker", legacy)

        message = make_message(task="alpha")

        with trace.get_tracer("test").start_as_current_span("parent"):
            res = await client.submit(message)

        # No context kwarg reached the broker, and the message was delivered.
        assert isinstance(res, Ok)
        assert legacy.calls == [("default", message)]


class TestDeadLetters:
    async def test_handle_delegates_to_a_capable_broker(
        self,
        make_client: Callable[..., Binomic],
        make_message: Callable[..., Message],
    ) -> None:
        """``dead_letters`` resolves the broker once, hands it to a
        ``DeadLetters`` handle, and the handle's methods are thin
        delegation with the queue bound at creation. The stub keeps
        `dlq_prune` because the structural probe requires the full
        capability; the handle's `prune` reaches it on demand."""

        replayed_entry = MessageEntry(
            id="2-0",
            queue="q",
            message=make_message(task="alpha"),
            enqueued_at=2.0,
        )

        class CapableBroker:
            def __init__(self) -> None:

                self.calls: list[tuple[str, tuple[Any, ...]]] = []
                self.replay_result: MessageEntry | None = replayed_entry
                self.replay_error: BaseException | None = None

            async def dlq_depth(self, queue: str) -> int:

                self.calls.append(("dlq_depth", (queue,)))
                return 7

            async def dlq_list(
                self,
                queue: str,
                limit: int = 50,
                cursor: str | None = None,
            ) -> "tuple[list[Any], str | None]":

                self.calls.append(("dlq_list", (queue, limit, cursor)))
                return [], None

            async def dlq_read(self, queue: str, entry_id: str) -> None:

                self.calls.append(("dlq_read", (queue, entry_id)))

            async def dlq_replay(self, queue: str, entry_id: str) -> MessageEntry | None:

                self.calls.append(("dlq_replay", (queue, entry_id)))

                if self.replay_error is not None:
                    raise self.replay_error

                return self.replay_result

            async def dlq_prune(self, queue: str, retention: float) -> int:

                self.calls.append(("dlq_prune", (queue, retention)))
                return 3

        client = make_client()
        broker = CapableBroker()
        client._broker = cast("Broker", broker)

        handle_res = await client.dead_letters("q")

        assert isinstance(handle_res, Ok)
        dead_letters = handle_res.ok_value
        assert isinstance(dead_letters, DeadLetters)

        assert await dead_letters.depth() == Ok(7)
        assert await dead_letters.list(limit=10, cursor="5-1") == Ok(([], None))
        assert await dead_letters.read("5-1") == Ok(None)
        assert await dead_letters.replay("5-1") == Ok(replayed_entry)
        assert await dead_letters.prune(60.0) == Ok(3)

        broker.replay_result = None
        degraded = await dead_letters.replay("5-1")
        assert isinstance(degraded, Err)
        assert isinstance(degraded.err_value, BrokerError)

        broker.replay_error = DeadLetterEntryNotFoundError("q", "missing")
        missing = await dead_letters.replay("missing")
        assert isinstance(missing, Err)
        assert isinstance(missing.err_value, DeadLetterEntryNotFoundError)

        # The queue is bound at creation; the handle never re-consults the
        # client, and the client itself carries no dlq_* shortcuts.
        assert broker.calls == [
            ("dlq_depth", ("q",)),
            ("dlq_list", ("q", 10, "5-1")),
            ("dlq_read", ("q", "5-1")),
            ("dlq_replay", ("q", "5-1")),
            ("dlq_prune", ("q", 60.0)),
            ("dlq_replay", ("q", "5-1")),
            ("dlq_replay", ("q", "missing")),
        ]
        assert not any(
            hasattr(client, name)
            for name in ("dlq_depth", "dlq_list", "dlq_read", "dlq_replay", "dlq_prune")
        )

    async def test_handle_refuses_a_broker_without_the_capability(
        self,
        make_client: Callable[..., Binomic],
    ) -> None:

        client = make_client()
        client._broker = cast("Broker", object())

        res = await client.dead_letters("default")

        assert isinstance(res, Err)
        assert isinstance(res.err_value, UnsupportedError)
        assert "BrokerDeadLetterCapability" in str(res.err_value)


class TestResultsHandle:
    async def test_resolves_results_handle_with_task_timeout(
        self,
        make_client: Callable[..., Binomic],
    ) -> None:

        client = make_client(
            config=BinomicConfig(
                queues=["default", "scheduledq", "cronq"],
                task_timeout=33.0,
            )
        )

        res = await client.results("default")

        assert isinstance(res, Ok)
        handle = res.ok_value
        assert isinstance(handle, Results)
        assert handle._default_timeout == 33.0

        await client.close()

    async def test_refuses_a_broker_without_result_capability(
        self,
        make_client: Callable[..., Binomic],
    ) -> None:

        client = make_client()
        client._broker = cast("Broker", object())

        res = await client.results("default")

        assert isinstance(res, Err)
        assert isinstance(res.err_value, UnsupportedError)
        assert "BrokerResultCapability" in str(res.err_value)
