"""Task module discovered by worker subprocesses through autodiscover.

This module is named ``tasks`` so ``autodiscover("test_integration")`` imports
it inside the worker subprocess as well as in the test process.
"""

import anyio
import redis

from binomic.task import task
from test_integration import (
    E2E_QUEUE,
    RESULT_QUEUE,
    RETRY_QUEUE,
)


@task(E2E_QUEUE, mode="direct")
def write_result(dsn: str, key: str) -> None:

    client = redis.Redis.from_url(dsn, decode_responses=True)
    try:
        client.set(key, "done")
    finally:
        client.close()


@task(RETRY_QUEUE, mode="direct")
def count_then_fail(dsn: str, key: str) -> None:
    """Count the attempt, then fail: every run is a failed attempt."""

    client = redis.Redis.from_url(dsn, decode_responses=True)
    try:
        client.incr(key)
    finally:
        client.close()

    raise RuntimeError("deliberate failure")


@task(RESULT_QUEUE, mode="direct", result=True)
def compute_sync(x: int, y: int) -> dict[str, int]:

    return {"sum": x + y}


@task(RESULT_QUEUE, mode="direct", result=True)
async def compute_async(label: str) -> str:

    await anyio.sleep(0.05)
    return label.upper()


@task(RESULT_QUEUE, mode="direct", result=True)
async def return_none() -> None:

    return None


@task(RESULT_QUEUE, mode="direct", result=True)
def flaky_result(dsn: str, key: str) -> str:

    client = redis.Redis.from_url(dsn, decode_responses=True)
    try:
        attempt = int(client.incr(key))
    finally:
        client.close()

    if attempt < 2:
        raise RuntimeError("transient")

    return "recovered"


@task(RESULT_QUEUE, mode="direct", result=True)
def always_fail_result() -> None:

    raise ValueError("permanent")


@task(RESULT_QUEUE, mode="direct", result=True)
async def slow_result_task() -> str:

    await anyio.sleep(2.0)
    return "late"


@task(RESULT_QUEUE, mode="direct", result=True)
def unserializable_result() -> object:

    return object()
