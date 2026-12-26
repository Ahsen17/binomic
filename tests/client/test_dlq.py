from collections.abc import Callable
from typing import Any, cast

from result import Err, Ok

from binomic.broker import (
    BrokerDeadLetterCapability,
    BrokerError,
    DeadLetterEntryNotFoundError,
    Message,
    MessageEntry,
)
from binomic.client import DeadLetters


class TestDeadLetters:
    async def test_handle_delegates_and_maps_outcomes(
        self,
        make_message: Callable[..., Message],
    ) -> None:
        """``DeadLetters`` delegates queue-bound DLQ methods and wraps outcomes
        into ``result.Result[..., BinomicError]``."""

        replayed_entry = MessageEntry(
            id="2-0",
            queue="q",
            message=make_message(task="alpha"),
            enqueued_at=2.0,
        )

        class CapableBroker:
            def __init__(self) -> None:

                self.calls: list[tuple[str, tuple[Any, ...]]] = []
                self.replay_result: MessageEntry | None = replayed_entry
                self.error: BaseException | None = None

            async def dlq_depth(self, queue: str) -> int:

                self.calls.append(("dlq_depth", (queue,)))

                if self.error is not None:
                    raise self.error

                return 7

            async def dlq_list(
                self,
                queue: str,
                limit: int = 50,
                cursor: str | None = None,
            ) -> "tuple[list[Any], str | None]":

                self.calls.append(("dlq_list", (queue, limit, cursor)))
                return [], None

            async def dlq_read(self, queue: str, entry_id: str) -> None:

                self.calls.append(("dlq_read", (queue, entry_id)))

            async def dlq_replay(self, queue: str, entry_id: str) -> MessageEntry | None:

                self.calls.append(("dlq_replay", (queue, entry_id)))

                if self.error is not None:
                    raise self.error

                return self.replay_result

            async def dlq_prune(self, queue: str, retention: float) -> int:

                self.calls.append(("dlq_prune", (queue, retention)))
                return 3

        broker = CapableBroker()
        dead_letters = DeadLetters(cast("BrokerDeadLetterCapability", broker), "q")

        assert await dead_letters.depth() == Ok(7)
        assert await dead_letters.list(limit=10, cursor="5-1") == Ok(([], None))
        assert await dead_letters.read("5-1") == Ok(None)
        assert await dead_letters.replay("5-1") == Ok(replayed_entry)
        assert await dead_letters.prune(60.0) == Ok(3)

        broker.replay_result = None
        degraded = await dead_letters.replay("5-1")

        assert isinstance(degraded, Err)
        assert isinstance(degraded.err_value, BrokerError)

        broker.error = DeadLetterEntryNotFoundError("q", "missing")
        missing = await dead_letters.replay("missing")

        assert isinstance(missing, Err)
        assert isinstance(missing.err_value, DeadLetterEntryNotFoundError)

        broker.error = RuntimeError("redis down")
        depth_err = await dead_letters.depth()

        assert isinstance(depth_err, Err)
        assert isinstance(depth_err.err_value, BrokerError)

        assert broker.calls == [
            ("dlq_depth", ("q",)),
            ("dlq_list", ("q", 10, "5-1")),
            ("dlq_read", ("q", "5-1")),
            ("dlq_replay", ("q", "5-1")),
            ("dlq_prune", ("q", 60.0)),
            ("dlq_replay", ("q", "5-1")),
            ("dlq_replay", ("q", "missing")),
            ("dlq_depth", ("q",)),
        ]
