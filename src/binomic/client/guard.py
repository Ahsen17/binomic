from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from result import Err, Ok

from binomic.base import BinomicError
from binomic.broker import BrokerError

if TYPE_CHECKING:
    from result import Result


async def guard[R](
    op: Callable[[], Awaitable[R]],
    *,
    message: str,
    extra: dict[str, Any] | None = None,
) -> "Result[R, BinomicError]":
    """Run ``op`` and translate failures into ``Err(BinomicError)``.

    Existing ``BinomicError`` subclasses pass through into ``Err`` directly;
    other ``Exception`` subclasses are wrapped via ``BrokerError.catch``;
    non-``Exception`` ``BaseException``s (such as cancellation) propagate.
    """

    try:
        with BrokerError.catch(
            Exception,
            message=message,
            extra=extra,
        ):
            return Ok(await op())

    except BinomicError as err:
        return Err(err)
