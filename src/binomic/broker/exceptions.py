from typing import ClassVar

from binomic.base import BinomicError

__all__ = (
    "BrokerError",
    "DeadLetterEntryNotFoundError",
    "OutcomeError",
    "QueueCapacityError",
    "WaitTimeoutError",
)


class BrokerError(BinomicError):
    """Exception raised when a broker operation fails or degrades unexpectedly."""

    code: ClassVar[str] = "BROKER_ERROR"
    default_message: ClassVar[str] = "Broker operation failed."


class OutcomeError(BinomicError):
    """Exception representing a terminal ``dead`` or ``error`` task outcome."""

    code: ClassVar[str] = "OUTCOME_ERROR"
    default_message: ClassVar[str] = "Task execution failed."

    def __init__(
        self,
        queue: str,
        message_id: str,
        status: str,
        reason: str | None = None,
        error: str | None = None,
    ) -> None:

        self.queue = queue
        self.message_id = message_id
        self.status = status
        self.reason = reason
        self.error = error

        detail = f"queue={queue}, message_id={message_id}, status={status}"

        if reason is not None:
            detail = f"{detail}, reason={reason}"

        if error is not None:
            detail = f"{detail}, error={error}"

        super().__init__(
            f"Task outcome error ({detail})",
            extra={
                "queue": queue,
                "message_id": message_id,
                "status": status,
                "reason": reason,
                "error": error,
            },
        )


class WaitTimeoutError(BinomicError):
    """Exception raised when waiting for a task result exceeds its timeout."""

    code: ClassVar[str] = "WAIT_TIMEOUT"
    default_message: ClassVar[str] = "Timed out waiting for task result."

    def __init__(self, queue: str, message_id: str, timeout: float) -> None:

        self.queue = queue
        self.message_id = message_id
        self.timeout = timeout

        super().__init__(
            "Timed out waiting for task result "
            f"(queue={queue}, message_id={message_id}, timeout={timeout})",
            extra={
                "queue": queue,
                "message_id": message_id,
                "timeout": timeout,
            },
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
