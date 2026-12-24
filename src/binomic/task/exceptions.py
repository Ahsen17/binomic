from typing import ClassVar

from binomic.base import BinomicError

__all__ = (
    "DuplicateTaskError",
    "TaskDiscoveryError",
    "TaskNotFoundError",
)


class DuplicateTaskError(BinomicError):
    """Exception raised when a task with the same name already exists."""

    code: ClassVar[str] = "DUPLICATE_TASK"
    default_message: ClassVar[str] = "Task already registered."


class TaskNotFoundError(BinomicError):
    """Exception raised when a task with the given name does not exist."""

    code: ClassVar[str] = "TASK_NOT_FOUND"
    default_message: ClassVar[str] = "Task not found."


class TaskDiscoveryError(BinomicError):
    """Exception raised when task package discovery fails."""

    code: ClassVar[str] = "TASK_DISCOVERY_ERROR"
    default_message: ClassVar[str] = "Failed to discover task packages."
