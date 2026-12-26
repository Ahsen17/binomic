import anyio
import pytest
from result import Err, Ok

from binomic.base import ValidationError
from binomic.broker import BrokerError
from binomic.client.guard import guard


class TestGuard:
    async def test_returns_ok_on_success(self) -> None:

        async def op() -> int:

            return 42

        assert await guard(op, message="failed") == Ok(42)

    async def test_preserves_binomic_error_in_err(self) -> None:

        err = ValidationError("bad input", extra={"field": "x"})

        async def op() -> int:

            raise err

        res = await guard(op, message="failed")

        assert res == Err(err)

    async def test_wraps_non_binomic_exception_as_broker_error(self) -> None:

        async def op() -> int:

            raise RuntimeError("boom")

        res = await guard(op, message="broker failed", extra={"queue": "q"})

        assert isinstance(res, Err)
        assert isinstance(res.err_value, BrokerError)
        assert res.err_value.message == "broker failed"
        assert res.err_value.extra == {"queue": "q", "cause": "RuntimeError"}

    async def test_propagates_cancellation_and_system_exit(self) -> None:

        async def cancel_op() -> None:

            raise anyio.get_cancelled_exc_class()

        with pytest.raises(anyio.get_cancelled_exc_class()):
            await guard(cancel_op, message="failed")

        async def exit_op() -> None:

            raise SystemExit(1)

        with pytest.raises(SystemExit):
            await guard(exit_op, message="failed")
