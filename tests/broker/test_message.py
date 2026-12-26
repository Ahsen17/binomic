from collections.abc import Callable
from uuid import UUID

from binomic.broker import DeadLetterEntry, Message, MessageEntry, Outcome


class TestMessageDefaults:
    def test_id_defaults_to_uuid7(self) -> None:

        msg = Message(task="noop")

        assert isinstance(msg.id, UUID)
        assert msg.id.version == 7

    def test_ids_are_unique_per_instance(self) -> None:

        first = Message(task="noop")
        second = Message(task="noop")

        assert first.id != second.id

    def test_args_kwargs_default_none(self) -> None:
        """Parameterless tasks are the common case; None unpacks through the
        handler's ``args or ()`` without materializing containers."""

        msg = Message(task="noop")

        assert msg.args is None
        assert msg.kwargs is None

    def test_attempt_defaults_to_one(self) -> None:

        assert Message(task="noop").attempt == 1


class TestMessageSerialization:
    def test_round_trip_preserves_fields(
        self, make_message: Callable[..., Message]
    ) -> None:

        msg = make_message(attempt=2, args=[1, "two"], kwargs={"key": 3})

        assert Message.from_json(msg.to_json()) == msg

    def test_round_trip_preserves_none_containers(self) -> None:

        msg = Message(task="noop")

        restored = Message.from_json(msg.to_json())

        assert restored.args is None
        assert restored.kwargs is None

    def test_to_json_contains_core_fields(
        self, make_message: Callable[..., Message]
    ) -> None:

        raw = make_message(task="deploy").to_json()

        assert '"id":"' in raw
        assert '"task":"deploy"' in raw
        assert '"attempt":1' in raw
        assert '"args":null' in raw
        assert '"kwargs":null' in raw


class TestMessageEntry:
    def test_from_dict_assembles_fields(
        self, make_message: Callable[..., Message]
    ) -> None:

        msg = make_message(task="deploy", args=[1])
        entry = MessageEntry.from_dict(
            {
                "id": "1-1",
                "queue": "default",
                "message": msg.to_dict(),
                "enqueued_at": 1_760_000_000,
            }
        )

        assert entry.id == "1-1"
        assert entry.queue == "default"
        assert entry.message == msg
        assert entry.enqueued_at == 1_760_000_000

    def test_enqueued_at_carries_fractional_seconds(self) -> None:
        """Stamps are full-precision seconds: fractional values survive the
        round trip, so sub-second `task_timeout` budgets never race the
        over-age check on truncation error."""

        entry = MessageEntry.from_dict(
            {
                "id": "1-1",
                "queue": "default",
                "message": Message(task="noop").to_dict(),
                "enqueued_at": 1_760_000_000.5,
            }
        )

        assert entry.enqueued_at == 1_760_000_000.5

    def test_enqueued_at_still_accepts_legacy_int_stamps(self) -> None:
        """Bodies stamped by the previous whole-seconds scheme keep decoding."""

        entry = MessageEntry.from_dict(
            {
                "id": "1-1",
                "queue": "default",
                "message": Message(task="noop").to_dict(),
                "enqueued_at": 1_760_000_000,
            }
        )

        assert entry.enqueued_at == 1_760_000_000


class TestDeadLetterEntry:
    def test_from_entry_derives_dead_at_from_entry_id(self) -> None:

        entry = MessageEntry(
            id="1700000000123-5",
            queue="default",
            message=Message(task="noop"),
            enqueued_at=1_760_000_000.5,
        )

        record = DeadLetterEntry.from_entry(entry)

        assert record.id == "1700000000123-5"
        assert record.queue == "default"
        assert record.message is entry.message
        assert record.enqueued_at == 1_760_000_000.5
        assert record.dead_at == 1_700_000_000.123


class TestOutcome:
    def test_round_trip_ok_with_none_and_structured_values(self) -> None:

        msg = Message(task="noop")
        ok_none = Outcome(id=msg.id, status="ok", value=None, at=1_760_000_000.25)
        ok_val = Outcome(
            id=msg.id,
            status="ok",
            value={"sum": 3, "items": [1, 2]},
            at=1_760_000_000.5,
        )

        restored_none = Outcome.from_json(ok_none.to_json())
        restored_val = Outcome.from_json(ok_val.to_json())

        assert restored_none == ok_none
        assert restored_none.value is None
        assert restored_val == ok_val

    def test_round_trip_dead_and_error_states(self) -> None:

        msg = Message(task="noop")
        dead = Outcome(
            id=msg.id,
            status="dead",
            reason="max_attempts",
            error="ValueError: bad",
            at=1_760_000_001.0,
        )
        err = Outcome(
            id=msg.id,
            status="error",
            error="TypeError: unserializable",
            at=1_760_000_002.0,
        )

        assert Outcome.from_json(dead.to_json()) == dead
        assert Outcome.from_json(err.to_json()) == err
