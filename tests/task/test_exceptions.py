from binomic.base import BinomicError
from binomic.task import (
    DuplicateTaskError,
    TaskDiscoveryError,
    TaskNotFoundError,
)


class TestExceptionHierarchy:
    def test_duplicate_task_error_is_binomic_error(self) -> None:

        assert issubclass(DuplicateTaskError, BinomicError)
        err = DuplicateTaskError(extra={"task": "alpha"})
        assert err.to_dict()["code"] == "DUPLICATE_TASK"
        assert err.extra == {"task": "alpha"}

    def test_task_not_found_error_is_binomic_error(self) -> None:

        assert issubclass(TaskNotFoundError, BinomicError)
        err = TaskNotFoundError(extra={"task": "ghost"})
        assert err.to_dict()["code"] == "TASK_NOT_FOUND"
        assert err.extra == {"task": "ghost"}

    def test_task_discovery_error_is_binomic_error(self) -> None:

        assert issubclass(TaskDiscoveryError, BinomicError)
        err = TaskDiscoveryError(extra={"package": "missing"})
        assert err.to_dict()["code"] == "TASK_DISCOVERY_ERROR"
        assert err.extra == {"package": "missing"}
