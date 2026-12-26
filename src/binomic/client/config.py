import math
from collections.abc import Callable

from binomic.base import BaseStruct, ValidationError

__all__ = ("BinomicConfig",)


class BinomicConfig(BaseStruct):
    """Binomic configuration.

    ``workers`` is the number of worker subprocesses the master spawns and
    ``concurrency`` the number of tasks each worker executes concurrently;
    every stream in ``queues`` is consumed by all workers.
    ``max_attempts`` is how many times a message may be delivered before it is
    moved to the DLQ. ``task_timeout`` is a message's total delivery deadline
    in seconds, measured from enqueue; execution receives the part still left
    after the queue wait. ``read_count`` and ``poll_interval`` shape each
    worker's fetch loop; ``heartbeat_interval`` and ``reclaim_interval`` set
    the liveness beat and crash-recovery cadence.
    ``capacity`` caps every queue's unacknowledged total (its stream length:
    messages stay in the stream from submission until ack or dead), so
    submissions onto a full queue are rejected immediately; unlimited by
    default. Retry and reclaim re-entries keep the total constant and never
    consume capacity.
    ``dlq_retention`` is how long a record may sit in a queue's dead-letter
    queue before the worker's periodic sweep deletes it; ``None`` disables
    the sweep and keeps DLQ records forever. ``result_ttl`` is how long task
    outcomes remain readable after completion; ``None`` keeps them until
    deleted explicitly.
    ``worker_init`` runs once per worker subprocess before its event loop
    starts (the hook for installing OpenTelemetry SDK providers), and
    ``otel_enabled`` gates all telemetry — with the default ``False`` binomic
    emits nothing and leaves message envelopes untouched. Structlog logs are
    not affected by the switch.
    """

    queues: list[str]

    workers: int = 1
    concurrency: int = 5

    max_attempts: int = 3

    task_timeout: float = 600.0
    read_count: int = 10
    poll_interval: float = 0.1
    heartbeat_interval: float = 5.0
    reclaim_interval: float = 30.0

    dlq_retention: float | None = 7 * 86400.0
    result_ttl: float | None = 600.0

    capacity: int | None = None

    worker_init: Callable[[], None] | None = None
    otel_enabled: bool = False

    def __post_init__(self) -> None:

        if self.capacity is not None and self.capacity < 0:
            raise ValidationError(
                f"`capacity` must be None or a non-negative integer, got {self.capacity}",
                extra={"field": "capacity", "capacity": self.capacity},
            )

        if self.dlq_retention is not None and self.dlq_retention <= 0:
            raise ValidationError(
                f"`dlq_retention` must be None or a positive number, "
                f"got {self.dlq_retention}",
                extra={"field": "dlq_retention", "dlq_retention": self.dlq_retention},
            )

        if self.result_ttl is not None and (
            not math.isfinite(self.result_ttl) or self.result_ttl <= 0
        ):
            raise ValidationError(
                f"`result_ttl` must be None or a positive finite number, "
                f"got {self.result_ttl}",
                extra={"field": "result_ttl", "result_ttl": self.result_ttl},
            )
