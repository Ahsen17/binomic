from collections.abc import Mapping
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from .message import DeadLetterEntry, Message, MessageEntry

if TYPE_CHECKING:
    from .message import Outcome

__all__ = (
    "Broker",
    "BrokerDeadLetterCapability",
    "BrokerLifecycleCapability",
    "BrokerResultCapability",
    "BrokerTelemetryCapability",
)


@runtime_checkable
class Broker(Protocol):
    """The delivery-path surface every broker implements.

    Messages are enqueued into a queue, acquired by a named consumer, then
    acked, dead-lettered or requeued. ``retry`` preserves the original
    ``enqueued_at``; ``reclaim`` rewrites it for recovered deliveries.
    """

    async def enqueue(
        self,
        queue: str,
        message: Message,
        context: Mapping[str, str] | None = None,
    ) -> MessageEntry | None: ...

    async def acquire(
        self,
        consumer: str,
        count: int,
    ) -> list[MessageEntry]: ...

    async def ack(self, entry: MessageEntry) -> int: ...

    async def dead(self, entry: MessageEntry) -> int: ...

    async def retry(self, entry: MessageEntry) -> int: ...

    async def reclaim(
        self,
        consumer: str,
        min_idle_ms: int,
        count: int,
        gc_idle_ms: int,
    ) -> int: ...


@runtime_checkable
class BrokerLifecycleCapability(Protocol):
    """The start/stop half of the broker surface.

    Clients and workers bring a broker up through this mixin, so any
    implementation that wires its own connections on ``start`` fits the
    framework regardless of inheritance.
    """

    async def start(self) -> None: ...

    async def close(self) -> None: ...


@runtime_checkable
class BrokerTelemetryCapability(Protocol):
    """Optional observability probes a broker may implement.

    Kept out of ``Broker`` so custom brokers stay valid without them; the
    framework probes this capability and degrades (root spans, no queue
    gauges) when it is absent.
    """

    async def trace_context(
        self,
        queue: str,
        message_id: str,
    ) -> dict[str, str] | None:
        """Read the delivery trace context stored for a message id.

        ``None`` means no context was stored or the read degraded; telemetry
        then falls back to a root span.
        """

    async def observe(self, queue: str) -> tuple[int, float | None] | None:
        """Probe queue depth for observability, outside the delivery path.

        Returns ``(depth, oldest entry age in seconds)``; the age is ``None``
        on an empty stream and the whole result ``None`` when the probe
        degrades, so a hiccup never reads as an empty queue.
        """


@runtime_checkable
class BrokerDeadLetterCapability(Protocol):
    """Optional DLQ management surface a broker may implement.

    Kept out of ``Broker`` so custom brokers stay valid without it; callers
    (the ``Binomic`` convenience methods and the worker's prune sweep) probe
    for the capability with ``isinstance``. Reads are plain commands whose
    connection errors propagate — management is an explicit operation, not a
    delivery-path concern — while the prune script keeps the ``ScriptResponse``
    degrade contract.
    """

    async def dlq_depth(self, queue: str) -> int:
        """Return how many records the queue's DLQ currently holds."""

        ...

    async def dlq_list(
        self,
        queue: str,
        limit: int = 50,
        cursor: str | None = None,
    ) -> tuple[list[DeadLetterEntry], str | None]:
        """Page through the DLQ oldest-first.

        Returns ``(records, next_cursor)``; ``next_cursor`` is ``None`` at
        the end of the stream, otherwise feed it back as ``cursor`` (an
        exclusive bound, so pages never repeat or skip). Entries whose hash
        record is missing are skipped, not errors.
        """

        ...

    async def dlq_read(self, queue: str, entry_id: str) -> DeadLetterEntry | None:
        """Return one full record by DLQ stream entry id, or ``None``."""

        ...

    async def dlq_replay(self, queue: str, entry_id: str) -> MessageEntry | None:
        """Re-deliver a DLQ record as a brand-new message.

        The replay carries a fresh UUID and ``attempt = 1`` (a full retry
        budget) and targets the record's original queue; the source record is
        kept. Raises ``DeadLetterEntryNotFoundError`` when the id is unknown,
        and ``QueueCapacityError`` out of ``enqueue`` on a full queue;
        ``None`` means the enqueue degraded (warning already logged).
        """

        ...

    async def dlq_prune(self, queue: str, retention: float) -> int:
        """Delete records that entered the DLQ more than ``retention`` seconds ago.

        The entry age comes from the DLQ stream entry id's millisecond stamp,
        so the payload is never decoded; at most one bounded batch is deleted
        per call. ``retention`` must be positive. Returns the number of records
        deleted; script failures degrade to ``0``.
        """

        ...


@runtime_checkable
class BrokerResultCapability(Protocol):
    """Optional task-result storage and wakeup surface a broker may implement.

    Kept out of ``Broker`` so custom brokers remain valid without it; the
    worker degrades (logs and skips persistence) when absent, while
    ``Binomic.results`` returns ``Err(UnsupportedError)``.
    """

    async def result_save(
        self,
        queue: str,
        outcome: "Outcome",
        ttl: float | None = None,
    ) -> bool:
        """Persist ``outcome`` for its message id with optional ``ttl`` seconds."""

        ...

    async def result_read(
        self,
        queue: str,
        message_id: str,
    ) -> "Outcome | None":
        """Return the stored ``Outcome`` for ``message_id``, or ``None``."""

        ...

    async def result_wait(
        self,
        queue: str,
        message_id: str,
        timeout: float | None = None,
    ) -> "Outcome":
        """Wait until ``Outcome`` for ``message_id`` is stored or ``timeout`` elapses."""

        ...

    async def result_delete(
        self,
        queue: str,
        message_id: str,
    ) -> bool:
        """Delete a stored result record by ``message_id``; return whether deleted."""

        ...

    async def result_clear(self, queue: str) -> int:
        """Delete all stored result records for ``queue`` and return the count."""

        ...
