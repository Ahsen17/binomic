import redis

from binomic.task import task
from test_integration.multi_a import MULTI_QUEUE


@task(MULTI_QUEUE, mode="direct")
def write_multi_a(dsn: str, key: str) -> None:

    client = redis.Redis.from_url(dsn, decode_responses=True)
    try:
        client.set(key, "from_a")

    finally:
        client.close()
