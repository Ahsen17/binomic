from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Final

from result import Err, Ok

from binomic.base import BinomicError, ValidationError
from binomic.broker import BrokerError, OutcomeError

if TYPE_CHECKING:
    from uuid import UUID

    from result import Result

    from binomic.broker import BrokerResultCapability, Outcome


__all__ = ("Results",)


class _Unset:
    """Sentinel distinguishing omitted ``timeout`` from explicit ``None``."""


_UNSET: Final[_Unset] = _Unset()


class Results:
    """Operations on one queue's task outcomes.

    Constructed by ``Binomic.results`` with a broker already resolved and
    probed for ``BrokerResultCapability``. All operations return
    ``result.Result[..., BinomicError]``, mapping pending queries to
    ``Ok(None)`` and timeouts, dead/error outcomes, validation errors, and
    broker failures to ``Err(...)``.
    """

    def __init__(
        self,
        broker: "BrokerResultCapability",
        queue: str,
        default_timeout: float | None = 600.0,
    ) -> None:

        self._broker = broker
        self._queue = queue
        self._default_timeout = default_timeout

    @staticmethod
    def _normalize_id(message_id: "UUID | str") -> str:

        normalized = str(message_id).strip()

        if not normalized:
            raise ValidationError(
                "`message_id` must not be empty",
                extra={"field": "message_id"},
            )

        return normalized

    def _outcome_error(self, outcome: "Outcome") -> OutcomeError:

        return OutcomeError(
            queue=self._queue,
            message_id=str(outcome.id),
            status=outcome.status,
            reason=outcome.reason,
            error=outcome.error,
        )

    async def _guard[R](
        self,
        op: Callable[[], Awaitable[R]],
        *,
        message: str,
        extra: dict[str, Any],
    ) -> "Result[R, BinomicError]":

        try:
            with BrokerError.catch(
                Exception,
                message=message,
                extra=extra,
            ):
                return Ok(await op())

        except BinomicError as err:
            return Err(err)

    async def read(
        self,
        message_id: "UUID | str",
    ) -> "Result[Outcome | None, BinomicError]":
        """Return the stored ``Outcome`` for ``message_id``, or ``Ok(None)``."""

        try:
            key = self._normalize_id(message_id)

        except ValidationError as err:
            return Err(err)

        res = await self._guard(
            lambda: self._broker.result_read(self._queue, key),
            message="Failed to read task result",
            extra={"queue": self._queue, "message_id": key},
        )

        if isinstance(res, Err):
            return res

        outcome = res.ok_value

        if outcome is None:
            return Ok(None)

        if outcome.status == "ok":
            return Ok(outcome)

        return Err(self._outcome_error(outcome))

    async def wait(
        self,
        message_id: "UUID | str",
        *,
        timeout: float | _Unset | None = _UNSET,
    ) -> "Result[Any, BinomicError]":
        """Wait for ``message_id`` to complete and return ``Ok(value)`` or ``Err``."""

        effective_timeout = (
            self._default_timeout if isinstance(timeout, _Unset) else timeout
        )

        if effective_timeout is not None and effective_timeout <= 0:
            return Err(
                ValidationError(
                    f"`timeout` must be positive, got {effective_timeout}",
                    extra={"field": "timeout", "timeout": effective_timeout},
                )
            )

        try:
            key = self._normalize_id(message_id)

        except ValidationError as err:
            return Err(err)

        res = await self._guard(
            lambda: self._broker.result_wait(
                self._queue,
                key,
                timeout=effective_timeout,
            ),
            message="Failed to wait for task result",
            extra={"queue": self._queue, "message_id": key},
        )

        if isinstance(res, Err):
            return res

        outcome = res.ok_value

        if outcome.status == "ok":
            return Ok(outcome.value)

        return Err(self._outcome_error(outcome))

    async def delete(
        self,
        message_id: "UUID | str",
    ) -> "Result[bool, BinomicError]":
        """Delete one stored outcome by ``message_id``."""

        try:
            key = self._normalize_id(message_id)

        except ValidationError as err:
            return Err(err)

        return await self._guard(
            lambda: self._broker.result_delete(self._queue, key),
            message="Failed to delete task result",
            extra={"queue": self._queue, "message_id": key},
        )

    async def clear(self) -> "Result[int, BinomicError]":
        """Delete all stored outcomes in this queue and return the count."""

        return await self._guard(
            lambda: self._broker.result_clear(self._queue),
            message="Failed to clear task results",
            extra={"queue": self._queue},
        )
