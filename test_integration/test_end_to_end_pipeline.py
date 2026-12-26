"""End-to-end pipeline: the client submits a task and a worker executes it."""

from uuid import uuid4

import anyio
import pytest
from redis.asyncio import Redis as AsyncRedis
from result import Ok

from binomic.broker import Message
from binomic.broker.constants import DEFAULT_NAMESPACE
from binomic.client import Binomic, BinomicConfig
from test_integration import E2E_QUEUE
from test_integration.helpers import wait_until

EXECUTION_TIMEOUT: float = 30.0


@pytest.mark.integration
class TestEndToEndPipeline:
    async def test_task_runs_in_subprocess_and_is_acked(
        self,
        broker_dsn: str,
        probe_dsn: str,
        redis_client: AsyncRedis,
    ) -> None:

        result_key = f"binomic:e2e:{uuid4()}"

        config = BinomicConfig(queues=[E2E_QUEUE], workers=1, concurrency=2)
        client = Binomic(
            broker_dsn=broker_dsn,
            module_name="test_integration",
            config=config,
        )

        async with client:
            submitted = await client.submit(
                Message(task="write_result", args=[probe_dsn, result_key]),
            )

            assert isinstance(submitted, Ok)

            executed = False
            with anyio.move_on_after(EXECUTION_TIMEOUT):
                while not await redis_client.exists(result_key):
                    await anyio.sleep(0.1)
                executed = True

            assert executed, (
                f"task did not write {result_key} within {EXECUTION_TIMEOUT}s"
            )
            assert await redis_client.get(result_key) == "done"

            async def acked() -> bool:

                pending = await redis_client.xpending(
                    f"{DEFAULT_NAMESPACE}:{E2E_QUEUE}:stream",
                    DEFAULT_NAMESPACE,
                )

                return bool(pending["pending"] == 0)

            # The task writes its result before returning, so the ack can
            # still be in flight when the key first appears.
            await wait_until(acked)
