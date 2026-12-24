import time
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Final

import anyio
import structlog

from binomic.broker import (
    BrokerDeadLetterCapability,
    BrokerFactory,
    BrokerLifecycleCapability,
    BrokerTelemetryCapability,
    MessageEntry,
)
from binomic.broker.constants import DEFAULT_NAMESPACE
from binomic.otel import otel
from binomic.otel.signatures import QUEUE_NAME, WORKER_CONSUMER
from binomic.task.discover import normalize_module_names

from .handler import WorkerHandler

if TYPE_CHECKING:
    from collections.abc import Iterable

    from anyio import Event
    from anyio.abc import TaskGroup

    from binomic.broker import Broker

    from .policies import WorkerPolicy
    from .presences import SlavePresence


__all__ = ("Worker",)


logger = structlog.stdlib.get_logger(__name__)

DLQ_PRUNE_INTERVAL: Final[float] = 60.0


class Worker:
    """One consumer process: pull from the broker, execute, ack or requeue.

    ``run`` is the subprocess entry point; ``arun`` builds the broker and the
    handler, then pumps acquired entries through an anyio memory stream to a
    pool of consumers until terminated. Liveness is reported by beating on
    the presence cell the master handed in.
    """

    def __init__(
        self,
        broker_dsn: str,
        module_name: str | Sequence[str],
        consumer: str,
        policy: "WorkerPolicy",
        presence: "SlavePresence",
        **broker_config: Any,
    ) -> None:

        self._broker_dsn = broker_dsn
        self._module_name: tuple[str, ...] = normalize_module_names(module_name)
        self._consumer = consumer
        self._policy = policy
        self._presence = presence
        self._broker_config = broker_config

        self._broker: Broker | None = None
        self._timers: TaskGroup | None = None
        self._terminate: Event | None = None
        self._handler: WorkerHandler | None = None
        self._inflight: Any | None = None
        self._queue_snapshot: dict[str, tuple[int, float | None]] = {}

    async def _ensure_broker(self) -> "Broker":

        if self._broker is None:
            self._broker = BrokerFactory(
                dsn=self._broker_dsn,
                queues=self._policy.queues,
                namespace=DEFAULT_NAMESPACE,
                **self._broker_config,
            ).create()

            if isinstance(self._broker, BrokerLifecycleCapability):
                await self._broker.start()

        return self._broker

    async def _ensure_handler(self) -> "WorkerHandler":

        if self._handler is None:
            self._handler = WorkerHandler(
                module_name=self._module_name,
                consumer=self._consumer,
                broker=await self._ensure_broker(),
                worker_policy=self._policy,
            )

            self._handler.start()

        return self._handler

    def _ensure_terminate(self) -> "Event":

        if self._terminate is None:
            self._terminate = anyio.Event()

        return self._terminate

    async def start(self) -> None:
        """Build the broker, handler and terminate event without consuming."""

        await self._ensure_broker()
        await self._ensure_handler()
        self._ensure_terminate()

    async def close(self) -> None:
        """Stop pulling, cancel in-flight tasks and release the broker."""

        if self._terminate is not None:
            if not self._terminate.is_set():
                self._terminate.set()
            self._terminate = None

            await anyio.sleep(1)

        if self._timers is not None:
            if not (scope := self._timers.cancel_scope).cancel_called:
                scope.cancel()
            self._timers = None

        if self._handler is not None:
            self._handler.close()
            self._handler = None

        if self._broker is not None:
            if isinstance(self._broker, BrokerLifecycleCapability):
                await self._broker.close()
            self._broker = None

    async def _heartbeat(self, terminate: "Event") -> None:

        while not terminate.is_set():
            self._presence.heartbeat()

            await anyio.sleep(self._policy.heartbeat_interval)

    def _setup_queue_gauges(self) -> None:

        def depth() -> "Iterable[tuple[float, dict[str, str]]]":

            return [
                (float(snapshot[0]), {QUEUE_NAME: queue})
                for queue, snapshot in dict(self._queue_snapshot).items()
            ]

        def oldest_age() -> "Iterable[tuple[float, dict[str, str]]]":

            observations: list[tuple[float, dict[str, str]]] = []

            for queue, (_, age) in dict(self._queue_snapshot).items():
                if age is not None:
                    observations.append((age, {QUEUE_NAME: queue}))

            return observations

        if otel is not None:
            otel.create_observable_gauge(
                name="binomic.queue.depth",
                unit="{message}",
                observe=depth,
            )
            otel.create_observable_gauge(
                name="binomic.queue.oldest_pending.age",
                unit="s",
                observe=oldest_age,
            )

    async def _observe_queues(self, terminate: "Event") -> None:

        broker = await self._ensure_broker()

        if not isinstance(broker, BrokerTelemetryCapability):
            return

        last_observed = time.monotonic()

        while not terminate.is_set():
            now = time.monotonic()

            if now - last_observed >= self._policy.reclaim_interval:
                last_observed = now

                for queue in self._policy.queues:
                    try:
                        observed = await broker.observe(queue)

                    except Exception:
                        # A probe hiccup keeps the previous snapshot value.
                        logger.debug(
                            "Queue observation failed",
                            queue=queue,
                            exc_info=True,
                        )

                        continue

                    if observed is not None:
                        self._queue_snapshot[queue] = observed

            await anyio.sleep(self._policy.poll_interval)

    async def _prune_dlq(self, terminate: "Event") -> None:

        broker = await self._ensure_broker()

        if self._policy.dlq_retention is None:
            return

        if not isinstance(broker, BrokerDeadLetterCapability):
            logger.debug(
                "DLQ pruning unavailable: broker lacks BrokerDeadLetterCapability",
                consumer=self._consumer,
            )

            return

        last_pruned = time.monotonic()

        while not terminate.is_set():
            now = time.monotonic()

            if now - last_pruned >= DLQ_PRUNE_INTERVAL:
                last_pruned = now

                for queue in self._policy.queues:
                    pruned = await broker.dlq_prune(
                        queue,
                        self._policy.dlq_retention,
                    )

                    if pruned:
                        logger.info(
                            "DLQ records pruned",
                            queue=queue,
                            count=pruned,
                        )

            await anyio.sleep(self._policy.poll_interval)

    async def arun(self) -> None:  # noqa: C901
        """Run the pull/execute loop until ``close`` sets the terminate event."""

        await self.start()

        handler = await self._ensure_handler()
        terminate = self._ensure_terminate()

        observable = isinstance(
            await self._ensure_broker(),
            BrokerTelemetryCapability,
        )

        if self._policy.otel_enabled and otel is not None:
            self._inflight = otel.create_up_down_counter(
                name="binomic.worker.inflight.tasks",
                unit="{task}",
            )

            if observable:
                self._setup_queue_gauges()

        logger.info("Worker started", consumer=self._consumer)

        sender, receiver = anyio.create_memory_object_stream[MessageEntry](
            self._policy.concurrency,
        )

        async def _poll_messages() -> None:
            nonlocal sender, terminate

            while not terminate.is_set():
                entries = await (await self._ensure_broker()).acquire(
                    consumer=self._consumer,
                    count=self._policy.read_count,
                )

                if not entries:
                    await anyio.sleep(self._policy.poll_interval)

                for entry in entries:
                    await sender.send(entry)

        async def _poll_reclaims() -> None:
            nonlocal terminate, handler

            last_reclaimed = time.monotonic()

            while not terminate.is_set():
                now = time.monotonic()
                if now - last_reclaimed >= self._policy.reclaim_interval:
                    last_reclaimed = now
                    await handler.reclaim()

                await anyio.sleep(self._policy.poll_interval)

        async def _worker_consumer() -> None:
            nonlocal terminate, receiver, handler

            while not terminate.is_set():
                try:
                    entry = await receiver.receive()
                except anyio.EndOfStream:
                    break
                except anyio.ClosedResourceError:
                    break

                if (counter := self._inflight) is not None:
                    counter.add(1, attributes={WORKER_CONSUMER: self._consumer})

                try:
                    await handler.handle(entry)

                finally:
                    if (counter := self._inflight) is not None:
                        counter.add(-1, attributes={WORKER_CONSUMER: self._consumer})

        try:
            async with anyio.create_task_group() as timers:
                self._timers = timers
                timers.start_soon(self._heartbeat, terminate)
                timers.start_soon(_poll_messages)
                timers.start_soon(_poll_reclaims)
                timers.start_soon(self._prune_dlq, terminate)

                if self._policy.otel_enabled and observable:
                    timers.start_soon(self._observe_queues, terminate)

                for _ in range(self._policy.concurrency):
                    timers.start_soon(_worker_consumer)

                await terminate.wait()
                timers.cancel_scope.cancel()

        finally:
            await sender.aclose()
            await receiver.aclose()
            logger.info("Worker stopped", consumer=self._consumer)
            await self.close()

    def run(self) -> None:
        """Subprocess entry point: run the init hook, then ``arun``."""

        if (init := self._policy.worker_init) is not None:
            init()

        anyio.run(self.arun)
