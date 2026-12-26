from binomic.base import BinomicError
from binomic.broker import (
    BrokerError,
    DeadLetterEntryNotFoundError,
    OutcomeError,
    QueueCapacityError,
    WaitTimeoutError,
)


class TestBrokerErrors:
    def test_broker_error_supports_catch(self) -> None:

        with BrokerError.catch(RuntimeError, message="redis down") as catcher:
            assert catcher is not None

        try:
            with BrokerError.catch(RuntimeError, message="redis down"):
                raise RuntimeError("boom")
        except BrokerError as err:
            assert err.code == "BROKER_ERROR"
            assert err.message == "redis down"
            assert err.extra["cause"] == "RuntimeError"
            assert isinstance(err.__cause__, RuntimeError)
        else:
            raise AssertionError("Expected BrokerError")

    def test_outcome_error_fields_and_to_dict(self) -> None:

        err = OutcomeError(
            queue="default",
            message_id="msg-1",
            status="dead",
            reason="timeout",
            error="TimeoutError",
        )

        assert isinstance(err, BinomicError)
        assert err.code == "OUTCOME_ERROR"
        assert err.queue == "default"
        assert err.message_id == "msg-1"
        assert err.status == "dead"
        assert err.reason == "timeout"
        assert err.error == "TimeoutError"
        assert err.to_dict()["extra"] == {
            "queue": "default",
            "message_id": "msg-1",
            "status": "dead",
            "reason": "timeout",
            "error": "TimeoutError",
        }

    def test_wait_timeout_error_fields_and_to_dict(self) -> None:

        err = WaitTimeoutError(queue="default", message_id="msg-2", timeout=5.0)

        assert isinstance(err, BinomicError)
        assert err.code == "WAIT_TIMEOUT"
        assert err.queue == "default"
        assert err.message_id == "msg-2"
        assert err.timeout == 5.0
        assert err.to_dict()["extra"] == {
            "queue": "default",
            "message_id": "msg-2",
            "timeout": 5.0,
        }

    def test_existing_errors_preserve_attributes(self) -> None:

        cap = QueueCapacityError(current=10, capacity=10)
        dlq = DeadLetterEntryNotFoundError(queue="q", entry_id="1-0")

        assert cap.current == 10
        assert cap.capacity == 10
        assert dlq.queue == "q"
        assert dlq.entry_id == "1-0"
