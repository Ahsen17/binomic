from typing import ClassVar

from binomic.base import BinomicError

__all__ = (
    "DeadLetterEntryNotFoundError",
    "QueueCapacityError",
)


class QueueCapacityError(BinomicError):
    """Exception raised when a submission is rejected on a full queue.

    ``Broker.enqueue`` raises it when the target queue's unacknowledged
    total has reached the effective ``capacity``; ``current`` is the depth
    observed at rejection and ``capacity`` the limit that was applied.
    """

    code: ClassVar[str] = "QUEUE_CAPACITY_REACHED"
    default_message: ClassVar[str] = "Queue capacity reached."

    def __init__(self, current: int, capacity: int) -> None:

        self.current = current
        self.capacity = capacity

        super().__init__(
            f"Queue capacity reached (current={current}, capacity={capacity})",
            extra={"current": current, "capacity": capacity},
        )


class DeadLetterEntryNotFoundError(BinomicError):
    """Exception raised when a DLQ entry id has no record to operate on.

    ``Broker.dlq_replay`` raises it when the entry was never in the DLQ or
    has since been pruned; the DLQ keeps no tombstones, so the id is simply
    gone.
    """

    code: ClassVar[str] = "DEAD_LETTER_ENTRY_NOT_FOUND"
    default_message: ClassVar[str] = "Dead letter entry not found."

    def __init__(self, queue: str, entry_id: str) -> None:

        self.queue = queue
        self.entry_id = entry_id

        super().__init__(
            f"Dead letter entry not found (queue={queue}, entry_id={entry_id})",
            extra={"queue": queue, "entry_id": entry_id},
        )
