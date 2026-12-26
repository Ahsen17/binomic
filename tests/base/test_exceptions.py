import anyio
import pytest

from binomic.base import (
    BinomicError,
    ConfigurationError,
    DependencyError,
    StateError,
    UnsupportedError,
    ValidationError,
)
from binomic.broker import (
    BrokerError,
    DeadLetterEntryNotFoundError,
    OutcomeError,
    QueueCapacityError,
    WaitTimeoutError,
)
from binomic.task import (
    DuplicateTaskError,
    TaskDiscoveryError,
    TaskNotFoundError,
)


class TestBinomicError:
    def test_is_an_exception(self) -> None:

        assert issubclass(BinomicError, Exception)

    @pytest.mark.parametrize(
        "error",
        [
            ValidationError,
            ConfigurationError,
            UnsupportedError,
            StateError,
            DependencyError,
            DuplicateTaskError,
            TaskDiscoveryError,
            TaskNotFoundError,
            QueueCapacityError,
            DeadLetterEntryNotFoundError,
            BrokerError,
            OutcomeError,
            WaitTimeoutError,
        ],
    )
    def test_domain_errors_share_the_base(self, error: type[BinomicError]) -> None:

        assert issubclass(error, BinomicError)

    def test_default_message_and_to_dict(self) -> None:

        err = ValidationError(extra={"field": "capacity"})

        assert err.code == "VALIDATION_ERROR"
        assert err.message == ValidationError.default_message
        assert str(err) == ValidationError.default_message
        assert err.to_dict() == {
            "code": "VALIDATION_ERROR",
            "message": ValidationError.default_message,
            "extra": {"field": "capacity"},
        }

    def test_custom_message_and_defensive_extra_copy(self) -> None:

        raw_extra = {"module": "billing"}
        err = BinomicError("custom failure", extra=raw_extra)
        raw_extra["module"] = "mutated"

        payload = err.to_dict()
        payload["extra"]["added"] = 1

        assert err.code == "BINOMIC_ERROR"
        assert err.message == "custom failure"
        assert err.extra == {"module": "billing"}

    def test_catch_sync_context_translates_matching_exception(self) -> None:

        with pytest.raises(ValidationError) as exc_info:
            with ValidationError.catch(
                ValueError,
                message="invalid value",
                extra={"field": "limit"},
            ):
                raise ValueError("bad input")

        err = exc_info.value
        assert err.message == "invalid value"
        assert isinstance(err.__cause__, ValueError)
        assert err.extra == {"field": "limit", "cause": "ValueError"}

    def test_catch_sync_context_ignores_non_matching_exception(self) -> None:

        with pytest.raises(TypeError, match="wrong type"):
            with ValidationError.catch(ValueError):
                raise TypeError("wrong type")

    def test_catch_passes_through_existing_binomic_error(self) -> None:

        original = ConfigurationError("already structured")

        with pytest.raises(ConfigurationError) as exc_info:
            with ValidationError.catch():
                raise original

        assert exc_info.value is original

    @pytest.mark.parametrize("exc_cls", [KeyboardInterrupt, SystemExit])
    def test_catch_passes_through_base_exceptions(
        self, exc_cls: type[BaseException]
    ) -> None:

        with pytest.raises(exc_cls):
            with BinomicError.catch():
                raise exc_cls()

    async def test_catch_passes_through_anyio_cancelled(self) -> None:

        cancelled_cls = anyio.get_cancelled_exc_class()

        with pytest.raises(cancelled_cls):
            async with BinomicError.catch():
                raise cancelled_cls()

    async def test_catch_async_context_translates_exception(self) -> None:

        with pytest.raises(DependencyError) as exc_info:
            async with DependencyError.catch(ImportError):
                raise ImportError("missing pkg")

        err = exc_info.value
        assert err.message == DependencyError.default_message
        assert isinstance(err.__cause__, ImportError)
        assert err.extra == {"cause": "ImportError"}

    def test_catch_sync_decorator_preserves_return_and_translates_error(self) -> None:

        @ValidationError.catch(KeyError, extra={"op": "lookup"})
        def lookup(mapping: dict[str, int], key: str) -> int:

            return mapping[key]

        assert lookup({"a": 1}, "a") == 1

        with pytest.raises(ValidationError) as exc_info:
            lookup({}, "missing")

        assert isinstance(exc_info.value.__cause__, KeyError)
        assert exc_info.value.extra == {"op": "lookup", "cause": "KeyError"}

    async def test_catch_async_decorator_preserves_return_and_translates_error(
        self,
    ) -> None:

        @StateError.catch(RuntimeError, message="bad state")
        async def step(fail: bool) -> str:

            if fail:
                raise RuntimeError("boom")

            return "ok"

        assert await step(False) == "ok"

        with pytest.raises(StateError) as exc_info:
            await step(True)

        assert exc_info.value.message == "bad state"
        assert isinstance(exc_info.value.__cause__, RuntimeError)
        assert exc_info.value.extra == {"cause": "RuntimeError"}

    def test_catch_rejects_custom_initializer_subclass(self) -> None:

        with pytest.raises(UnsupportedError, match="custom initializer") as excinfo:
            QueueCapacityError.catch()

        assert excinfo.value.extra == {"error_class": "QueueCapacityError"}
