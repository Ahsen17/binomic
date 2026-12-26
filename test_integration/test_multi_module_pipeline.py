"""Multi-module pipeline: one client and worker pool execute tasks from two packages."""

from uuid import uuid4

import anyio
import pytest
from redis.asyncio import Redis as AsyncRedis
from result import Ok

from binomic.broker import Message
from binomic.broker.constants import DEFAULT_NAMESPACE
from binomic.client import Binomic, BinomicConfig
from test_integration.helpers import wait_until
from test_integration.multi_a import MULTI_QUEUE

EXECUTION_TIMEOUT: float = 30.0


@pytest.mark.integration
class TestMultiModulePipeline:
    async def test_tasks_from_multiple_packages_run_and_ack(
        self,
        broker_dsn: str,
        probe_dsn: str,
        redis_client: AsyncRedis,
    ) -> None:

        key_a = f"binomic:e2e:multi_a:{uuid4()}"
        key_b = f"binomic:e2e:multi_b:{uuid4()}"

        client = Binomic(
            broker_dsn=broker_dsn,
            module_name=[
                "test_integration.multi_a",
                "test_integration.multi_b",
            ],
            config=BinomicConfig(queues=[MULTI_QUEUE], workers=1, concurrency=2),
        )

        async with client:
            res_a = await client.submit(
                Message(task="write_multi_a", args=[probe_dsn, key_a])
            )
            res_b = await client.submit(
                Message(task="write_multi_b", args=[probe_dsn, key_b])
            )

            assert isinstance(res_a, Ok)
            assert isinstance(res_b, Ok)

            executed = False
            with anyio.move_on_after(EXECUTION_TIMEOUT):
                while not (
                    await redis_client.exists(key_a) and await redis_client.exists(key_b)
                ):
                    await anyio.sleep(0.1)
                executed = True

            assert executed, (
                f"multi-module tasks did not complete within {EXECUTION_TIMEOUT}s"
            )
            assert await redis_client.get(key_a) == "from_a"
            assert await redis_client.get(key_b) == "from_b"

            async def acked() -> bool:

                pending = await redis_client.xpending(
                    f"{DEFAULT_NAMESPACE}:{MULTI_QUEUE}:stream",
                    DEFAULT_NAMESPACE,
                )
                return bool(pending["pending"] == 0)

            await wait_until(acked)
