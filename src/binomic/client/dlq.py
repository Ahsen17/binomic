from typing import TYPE_CHECKING

from result import Err, Ok

from binomic.broker import BrokerError

from .guard import guard

if TYPE_CHECKING:
    from result import Result

    from binomic.base import BinomicError
    from binomic.broker import (
        BrokerDeadLetterCapability,
        DeadLetterEntry,
        MessageEntry,
    )

__all__ = ("DeadLetters",)


class DeadLetters:
    """Operations on one queue's dead letters.

    Constructed by ``Binomic.dead_letters`` with a broker already resolved
    and probed for the DLQ capability; a thin, stateless facade — the queue
    is fixed at creation and every call delegates to the broker and returns
    ``result.Result[..., BinomicError]``. Cleanup runs two ways: the worker's
    retention sweep (``dlq_retention``) is the automatic default, and
    ``prune`` is the explicit on-demand trigger.
    """

    def __init__(self, broker: "BrokerDeadLetterCapability", queue: str) -> None:

        self._broker = broker
        self._queue = queue

    async def depth(self) -> "Result[int, BinomicError]":
        """Return how many dead letters the queue currently holds."""

        return await guard(
            lambda: self._broker.dlq_depth(self._queue),
            message="Failed to read dead-letter queue depth",
            extra={"queue": self._queue},
        )

    async def list(
        self,
        limit: int = 50,
        cursor: str | None = None,
    ) -> "Result[tuple[list[DeadLetterEntry], str | None], BinomicError]":
        """Page through the dead letters oldest-first."""

        return await guard(
            lambda: self._broker.dlq_list(self._queue, limit, cursor),
            message="Failed to list dead-letter records",
            extra={"queue": self._queue, "limit": limit, "cursor": cursor},
        )

    async def read(
        self,
        entry_id: str,
    ) -> "Result[DeadLetterEntry | None, BinomicError]":
        """Return one full record by stream entry id, or ``Ok(None)``."""

        return await guard(
            lambda: self._broker.dlq_read(self._queue, entry_id),
            message="Failed to read dead-letter record",
            extra={"queue": self._queue, "entry_id": entry_id},
        )

    async def replay(
        self,
        entry_id: str,
    ) -> "Result[MessageEntry, BinomicError]":
        """Re-deliver a dead letter as a brand-new message; the record stays."""

        res = await guard(
            lambda: self._broker.dlq_replay(self._queue, entry_id),
            message="Failed to replay dead-letter record",
            extra={"queue": self._queue, "entry_id": entry_id},
        )

        if isinstance(res, Err):
            return res

        entry = res.ok_value

        if entry is None:
            return Err(
                BrokerError(
                    "DLQ replay enqueue degraded",
                    extra={"queue": self._queue, "entry_id": entry_id},
                )
            )

        return Ok(entry)

    async def prune(self, retention: float) -> "Result[int, BinomicError]":
        """Delete dead letters older than ``retention`` seconds; return the count.

        The explicit counterpart of the worker's automatic sweep — same
        primitive, invoked on demand. ``retention`` must be positive; deletion
        is irreversible, including records never replayed.
        """

        return await guard(
            lambda: self._broker.dlq_prune(self._queue, retention),
            message="Failed to prune dead-letter records",
            extra={"queue": self._queue, "retention": retention},
        )
