"""Result pipeline: end-to-end outcome storage, wakeup, TTL, and error mapping."""

from uuid import uuid4

import anyio
import pytest
from redis.asyncio import Redis as AsyncRedis
from result import Err, Ok

from binomic.broker import (
    Message,
    Outcome,
    OutcomeError,
    WaitTimeoutError,
)
from binomic.broker.constants import DEFAULT_NAMESPACE
from binomic.client import Binomic, BinomicConfig
from test_integration import RESULT_QUEUE
from test_integration.helpers import wait_until

WAIT_TIMEOUT: float = 15.0


@pytest.mark.integration
class TestResultPipeline:
    async def test_sync_async_none_and_management_lifecycle(
        self,
        broker_dsn: str,
    ) -> None:

        config = BinomicConfig(
            queues=[RESULT_QUEUE],
            workers=1,
            concurrency=2,
            result_ttl=60.0,
        )
        client = Binomic(
            broker_dsn=broker_dsn,
            module_name="test_integration",
            config=config,
        )

        async with client:
            handle_res = await client.results(RESULT_QUEUE)
            assert isinstance(handle_res, Ok)
            results = handle_res.ok_value

            sync_msg = Message(task="compute_sync", args=[3, 4])
            async_msg = Message(task="compute_async", args=["binomic"])
            none_msg = Message(task="return_none")

            assert await results.read(sync_msg.id) == Ok(None)

            assert isinstance(await client.submit(sync_msg), Ok)
            assert isinstance(await client.submit(async_msg), Ok)
            assert isinstance(await client.submit(none_msg), Ok)

            assert await results.wait(sync_msg.id, timeout=WAIT_TIMEOUT) == Ok({"sum": 7})
            assert await results.wait(async_msg.id, timeout=WAIT_TIMEOUT) == Ok("BINOMIC")
            assert await results.wait(none_msg.id, timeout=WAIT_TIMEOUT) == Ok(None)

            read_none = await results.read(none_msg.id)
            assert isinstance(read_none, Ok)
            assert isinstance(read_none.ok_value, Outcome)
            assert read_none.ok_value.value is None

            # Repeatable read, then explicit delete and queue clear.
            assert isinstance(await results.read(sync_msg.id), Ok)
            assert await results.delete(sync_msg.id) == Ok(True)
            assert await results.read(sync_msg.id) == Ok(None)

            cleared = await results.clear()
            assert isinstance(cleared, Ok)
            assert cleared.ok_value >= 2
            assert await results.read(async_msg.id) == Ok(None)

    async def test_ttl_expiration(
        self,
        broker_dsn: str,
    ) -> None:

        config = BinomicConfig(
            queues=[RESULT_QUEUE],
            workers=1,
            concurrency=1,
            result_ttl=0.3,
        )
        client = Binomic(
            broker_dsn=broker_dsn,
            module_name="test_integration",
            config=config,
        )

        async with client:
            results = (await client.results(RESULT_QUEUE)).unwrap()
            msg = Message(task="compute_sync", args=[1, 2])
            (await client.submit(msg)).unwrap()

            assert await results.wait(msg.id, timeout=WAIT_TIMEOUT) == Ok({"sum": 3})

            await anyio.sleep(0.5)
            assert await results.read(msg.id) == Ok(None)

    async def test_retry_then_success_wakes_waiter(
        self,
        broker_dsn: str,
        probe_dsn: str,
    ) -> None:

        attempts_key = f"binomic:result_retry:{uuid4()}"
        config = BinomicConfig(
            queues=[RESULT_QUEUE],
            workers=1,
            concurrency=1,
            max_attempts=3,
        )
        client = Binomic(
            broker_dsn=broker_dsn,
            module_name="test_integration",
            config=config,
        )

        async with client:
            results = (await client.results(RESULT_QUEUE)).unwrap()
            msg = Message(task="flaky_result", args=[probe_dsn, attempts_key])
            (await client.submit(msg)).unwrap()

            res = await results.wait(msg.id, timeout=WAIT_TIMEOUT)
            assert res == Ok("recovered")

    async def test_dlq_timeout_and_max_attempts_wake_waiter_with_err(
        self,
        broker_dsn: str,
    ) -> None:

        config = BinomicConfig(
            queues=[RESULT_QUEUE],
            workers=1,
            concurrency=1,
            max_attempts=1,
            task_timeout=0.4,
        )
        client = Binomic(
            broker_dsn=broker_dsn,
            module_name="test_integration",
            config=config,
        )

        async with client:
            results = (await client.results(RESULT_QUEUE)).unwrap()

            fail_msg = Message(task="always_fail_result")
            (await client.submit(fail_msg)).unwrap()
            fail_res = await results.wait(fail_msg.id, timeout=WAIT_TIMEOUT)

            assert isinstance(fail_res, Err)
            assert isinstance(fail_res.err_value, OutcomeError)
            assert fail_res.err_value.status == "dead"
            assert fail_res.err_value.reason == "max_attempts"

            slow_msg = Message(task="slow_result_task")
            (await client.submit(slow_msg)).unwrap()
            slow_res = await results.wait(slow_msg.id, timeout=WAIT_TIMEOUT)

            assert isinstance(slow_res, Err)
            assert isinstance(slow_res.err_value, OutcomeError)
            assert slow_res.err_value.status == "dead"
            assert slow_res.err_value.reason == "timeout"

    async def test_unserializable_return_acks_and_returns_outcome_error(
        self,
        broker_dsn: str,
        redis_client: AsyncRedis,
    ) -> None:

        config = BinomicConfig(
            queues=[RESULT_QUEUE],
            workers=1,
            concurrency=1,
        )
        client = Binomic(
            broker_dsn=broker_dsn,
            module_name="test_integration",
            config=config,
        )

        async with client:
            results = (await client.results(RESULT_QUEUE)).unwrap()
            msg = Message(task="unserializable_result")
            (await client.submit(msg)).unwrap()

            res = await results.wait(msg.id, timeout=WAIT_TIMEOUT)

            assert isinstance(res, Err)
            assert isinstance(res.err_value, OutcomeError)
            assert res.err_value.status == "error"

            async def acked() -> bool:

                pending = await redis_client.xpending(
                    f"{DEFAULT_NAMESPACE}:{RESULT_QUEUE}:stream",
                    DEFAULT_NAMESPACE,
                )

                return bool(pending["pending"] == 0)

            await wait_until(acked)

    async def test_wait_timeout_returns_err(
        self,
        broker_dsn: str,
    ) -> None:

        config = BinomicConfig(
            queues=[RESULT_QUEUE],
            workers=1,
            concurrency=1,
        )
        client = Binomic(
            broker_dsn=broker_dsn,
            module_name="test_integration",
            config=config,
        )

        async with client:
            results = (await client.results(RESULT_QUEUE)).unwrap()
            msg = Message(task="slow_result_task")
            (await client.submit(msg)).unwrap()

            res = await results.wait(msg.id, timeout=0.1)

            assert isinstance(res, Err)
            assert isinstance(res.err_value, WaitTimeoutError)
