import functools
import inspect
from collections.abc import Callable, Coroutine
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Literal,
    Self,
    overload,
)

if TYPE_CHECKING:
    from types import TracebackType

__all__ = (
    "BinomicError",
    "ConfigurationError",
    "DependencyError",
    "StateError",
    "UnsupportedError",
    "ValidationError",
)


class _ErrorCatcher:
    """Dual sync/async context manager and decorator translating exceptions."""

    __slots__ = ("_extra", "_message", "_on", "_target_cls")

    def __init__(
        self,
        target_cls: type["BinomicError"],
        *,
        on: tuple[type[Exception], ...],
        message: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:

        self._target_cls = target_cls
        self._on: tuple[type[Exception], ...] = on or (Exception,)
        self._message = message
        self._extra = extra

    def _translate(
        self,
        exc_val: BaseException | None,
    ) -> Literal[False]:

        if exc_val is None:
            return False

        if not isinstance(exc_val, Exception):
            return False

        if isinstance(exc_val, BinomicError):
            return False

        if not isinstance(exc_val, self._on):
            return False

        extra = dict(self._extra) if self._extra is not None else {}
        extra.setdefault("cause", type(exc_val).__name__)

        raise self._target_cls(self._message, extra=extra) from exc_val

    def __enter__(self) -> Self:

        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> Literal[False]:

        return self._translate(exc_val)

    async def __aenter__(self) -> Self:

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> Literal[False]:

        return self._translate(exc_val)

    @overload
    def __call__[**P, R](
        self, fn: Callable[P, Coroutine[Any, Any, R]]
    ) -> Callable[P, Coroutine[Any, Any, R]]: ...

    @overload
    def __call__[**P, R](self, fn: Callable[P, R]) -> Callable[P, R]: ...

    def __call__[**P](self, fn: Callable[P, Any]) -> Callable[P, Any]:

        if inspect.iscoroutinefunction(fn):

            @functools.wraps(fn)
            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:

                async with self:
                    return await fn(*args, **kwargs)

            return async_wrapper

        @functools.wraps(fn)
        def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:

            with self:
                return fn(*args, **kwargs)

        return sync_wrapper


class BinomicError(Exception):
    """Base class for structured binomic exceptions."""

    code: ClassVar[str] = "BINOMIC_ERROR"
    default_message: ClassVar[str] = "An unexpected error occurred."

    def __init__(
        self,
        message: str | None = None,
        *,
        extra: dict[str, Any] | None = None,
    ) -> None:

        self.message = message if message is not None else self.default_message
        self.extra: dict[str, Any] = dict(extra) if extra is not None else {}

        super().__init__(self.message)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the error into a structured payload for logging."""

        return {
            "code": self.code,
            "message": self.message,
            "extra": dict(self.extra),
        }

    @classmethod
    def catch(
        cls,
        *on: type[Exception],
        message: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> _ErrorCatcher:
        """Create a context manager / decorator translating matching exceptions."""

        if cls.__init__ is not BinomicError.__init__:
            raise UnsupportedError(
                f"{cls.__name__} defines a custom initializer and does not support catch()",
                extra={"error_class": cls.__name__},
            )

        return _ErrorCatcher(cls, on=on, message=message, extra=extra)


class ValidationError(BinomicError):
    """Exception raised when input arguments or parameters fail validation."""

    code: ClassVar[str] = "VALIDATION_ERROR"
    default_message: ClassVar[str] = "Validation failed."


class ConfigurationError(BinomicError):
    """Exception raised when binomic or component configuration is invalid."""

    code: ClassVar[str] = "CONFIGURATION_ERROR"
    default_message: ClassVar[str] = "Invalid configuration."


class UnsupportedError(BinomicError):
    """Exception raised when an operation, backend, or capability is unsupported."""

    code: ClassVar[str] = "UNSUPPORTED_ERROR"
    default_message: ClassVar[str] = "Operation or option is not supported."


class StateError(BinomicError):
    """Exception raised when an operation is invoked in an invalid runtime state."""

    code: ClassVar[str] = "STATE_ERROR"
    default_message: ClassVar[str] = "Invalid runtime state."


class DependencyError(BinomicError):
    """Exception raised when a required optional dependency is missing."""

    code: ClassVar[str] = "DEPENDENCY_ERROR"
    default_message: ClassVar[str] = "Required optional dependency is missing."
