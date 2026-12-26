from typing import Any, cast

from binomic.task import TaskSpec


class TestTaskSpec:
    def test_result_defaults_to_false(self) -> None:

        def work(x: int) -> int:

            return x + 1

        spec = TaskSpec(name="work", queue="default", func=work, mode="direct")

        assert spec.result is False

    async def test_call_supports_sync_and_async_callables(self) -> None:

        def sync_fn(x: int) -> int:

            return x * 2

        async def async_fn(x: int) -> int:

            return x * 3

        sync_spec = TaskSpec(
            name="sync_fn", queue="default", func=sync_fn, mode="direct", result=True
        )
        async_spec = TaskSpec(
            name="async_fn", queue="default", func=async_fn, mode="direct", result=True
        )

        # Callable[P, T] binds T to the coroutine type for async functions.
        res = cast("Any", await async_spec(4))

        assert sync_spec.result is True
        assert await sync_spec(4) == 8
        assert res == 12
