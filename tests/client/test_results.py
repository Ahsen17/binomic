import time
from collections.abc import Callable
from typing import cast

import anyio
import pytest
from result import Err, Ok

from binomic.base import ValidationError
from binomic.broker import (
    BrokerError,
    BrokerResultCapability,
    Message,
    Outcome,
    OutcomeError,
    RedisBroker,
    WaitTimeoutError,
)
from binomic.client import Results


class StubResultBroker:
    """In-memory BrokerResultCapability stub for unit testing Results."""

    def __init__(self) -> None:

        self.outcomes: dict[str, Outcome] = {}
        self.wait_calls: list[tuple[str, str, float | None]] = []
        self.raise_on_call: BaseException | None = None

    async def result_save(
        self,
        queue: str,
        outcome: Outcome,
        ttl: float | None = None,
    ) -> bool:

        self.outcomes[str(outcome.id)] = outcome
        return True

    async def result_read(
        self,
        queue: str,
        message_id: str,
    ) -> Outcome | None:

        if self.raise_on_call is not None:
            raise self.raise_on_call

        return self.outcomes.get(message_id)

    async def result_wait(
        self,
        queue: str,
        message_id: str,
        timeout: float | None = None,
    ) -> Outcome:

        self.wait_calls.append((queue, message_id, timeout))

        if self.raise_on_call is not None:
            raise self.raise_on_call

        if message_id in self.outcomes:
            return self.outcomes[message_id]

        raise WaitTimeoutError(
            queue=queue,
            message_id=message_id,
            timeout=0.0 if timeout is None else timeout,
        )

    async def result_delete(self, queue: str, message_id: str) -> bool:

        if self.raise_on_call is not None:
            raise self.raise_on_call

        return self.outcomes.pop(message_id, None) is not None

    async def result_clear(self, queue: str) -> int:

        if self.raise_on_call is not None:
            raise self.raise_on_call

        count = len(self.outcomes)
        self.outcomes.clear()

        return count


class TestResultsRead:
    async def test_pending_returns_ok_none_and_completed_none_is_distinguishable(
        self,
        make_message: Callable[..., Message],
    ) -> None:

        broker = StubResultBroker()
        results = Results(cast("BrokerResultCapability", broker), "default")
        msg = make_message()

        assert await results.read(msg.id) == Ok(None)

        done_none = Outcome(id=msg.id, status="ok", value=None, at=time.time())
        await broker.result_save("default", done_none)

        res = await results.read(str(msg.id))

        assert res == Ok(done_none)
        assert isinstance(res, Ok)
        assert res.ok_value is not None
        assert res.ok_value.value is None

    async def test_dead_and_error_outcomes_map_to_err_outcome_error(
        self,
        make_message: Callable[..., Message],
    ) -> None:

        broker = StubResultBroker()
        results = Results(cast("BrokerResultCapability", broker), "default")
        m1 = make_message()
        m2 = make_message()

        await broker.result_save(
            "default",
            Outcome(
                id=m1.id,
                status="dead",
                reason="max_attempts",
                error="ValueError: bad",
                at=1.0,
            ),
        )
        await broker.result_save(
            "default",
            Outcome(id=m2.id, status="error", error="TypeError", at=2.0),
        )

        r1 = await results.read(m1.id)
        r2 = await results.read(m2.id)

        assert isinstance(r1, Err)
        assert isinstance(r1.err_value, OutcomeError)
        assert r1.err_value.status == "dead"
        assert r1.err_value.reason == "max_attempts"

        assert isinstance(r2, Err)
        assert isinstance(r2.err_value, OutcomeError)
        assert r2.err_value.status == "error"

    async def test_blank_id_and_broker_failure_map_to_err(self) -> None:

        broker = StubResultBroker()
        results = Results(cast("BrokerResultCapability", broker), "default")

        blank = await results.read("   ")

        assert isinstance(blank, Err)
        assert isinstance(blank.err_value, ValidationError)

        broker.raise_on_call = RuntimeError("redis down")
        failed = await results.read("msg-1")

        assert isinstance(failed, Err)
        assert isinstance(failed.err_value, BrokerError)


class TestResultsWait:
    async def test_wait_uses_default_timeout_and_allows_none_override(
        self,
        make_message: Callable[..., Message],
    ) -> None:

        broker = StubResultBroker()
        results = Results(
            cast("BrokerResultCapability", broker),
            "default",
            default_timeout=45.0,
        )
        msg = make_message()
        await broker.result_save(
            "default",
            Outcome(id=msg.id, status="ok", value={"x": 1}, at=1.0),
        )

        res1 = await results.wait(msg.id)
        res2 = await results.wait(msg.id, timeout=None)

        assert res1 == Ok({"x": 1})
        assert res2 == Ok({"x": 1})
        assert broker.wait_calls == [
            ("default", str(msg.id), 45.0),
            ("default", str(msg.id), None),
        ]

    async def test_wait_rejects_non_positive_timeout_and_maps_timeout_and_dead(
        self,
        make_message: Callable[..., Message],
    ) -> None:

        broker = StubResultBroker()
        results = Results(cast("BrokerResultCapability", broker), "default")
        msg = make_message()

        bad = await results.wait(msg.id, timeout=0.0)

        assert isinstance(bad, Err)
        assert isinstance(bad.err_value, ValidationError)

        for non_finite in (float("nan"), float("inf")):
            bad_nf = await results.wait(msg.id, timeout=non_finite)

            assert isinstance(bad_nf, Err)
            assert isinstance(bad_nf.err_value, ValidationError)

        timed_out = await results.wait(msg.id, timeout=0.05)

        assert isinstance(timed_out, Err)
        assert isinstance(timed_out.err_value, WaitTimeoutError)

        await broker.result_save(
            "default",
            Outcome(id=msg.id, status="dead", reason="timeout", at=1.0),
        )
        dead = await results.wait(msg.id, timeout=1.0)

        assert isinstance(dead, Err)
        assert isinstance(dead.err_value, OutcomeError)

    async def test_wait_propagates_cancellation_and_system_exit(
        self,
        make_message: Callable[..., Message],
    ) -> None:

        broker = StubResultBroker()
        results = Results(cast("BrokerResultCapability", broker), "default")
        msg = make_message()

        broker.raise_on_call = anyio.get_cancelled_exc_class()()

        with pytest.raises(anyio.get_cancelled_exc_class()):
            await results.wait(msg.id, timeout=1.0)

        broker.raise_on_call = SystemExit(2)

        with pytest.raises(SystemExit):
            await results.wait(msg.id, timeout=1.0)


class TestResultsDeleteAndClear:
    async def test_delete_and_clear_with_real_redis_broker(
        self,
        make_broker: Callable[..., RedisBroker],
        make_message: Callable[..., Message],
    ) -> None:

        broker = make_broker(["default"])
        await broker.start()

        try:
            results = Results(broker, "default")
            m1 = make_message()
            m2 = make_message()

            await broker.result_save(
                "default", Outcome(id=m1.id, status="ok", value="a", at=1.0)
            )
            await broker.result_save(
                "default", Outcome(id=m2.id, status="ok", value="b", at=1.0)
            )

            assert await results.delete(m1.id) == Ok(True)
            assert await results.delete(m1.id) == Ok(False)
            assert await results.read(m1.id) == Ok(None)

            assert await results.clear() == Ok(1)
            assert await results.read(m2.id) == Ok(None)

        finally:
            await broker.close()

    async def test_delete_blank_and_clear_failure_map_to_err(self) -> None:

        broker = StubResultBroker()
        results = Results(cast("BrokerResultCapability", broker), "default")

        bad = await results.delete("")

        assert isinstance(bad, Err)
        assert isinstance(bad.err_value, ValidationError)

        broker.raise_on_call = RuntimeError("boom")
        cleared = await results.clear()

        assert isinstance(cleared, Err)
        assert isinstance(cleared.err_value, BrokerError)
