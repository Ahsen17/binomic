import os
import socket
import time
from collections.abc import Iterable, Sequence
from multiprocessing import get_context
from typing import TYPE_CHECKING, Any, Final, Literal

import anyio
import structlog

from binomic.base import UnsupportedError
from binomic.otel import otel
from binomic.otel.signatures import RESTART_REASON, WORKER_CONSUMER
from binomic.task.discover import normalize_module_names

from .presences import MasterPresence, SlavePresence
from .worker import Worker

if TYPE_CHECKING:
    from multiprocessing.process import BaseProcess

    from .policies import MasterPolicy


__all__ = ("Master",)


logger = structlog.stdlib.get_logger(__name__)

TERMINATE_TIMEOUT: Final[float] = 5.0


class Master:
    """Supervises a fleet of worker subprocesses.

    Every worker beats on a heartbeat cell the master created; the visor
    restarts any worker whose beat stalls or whose process dies, and hands
    the replacement a fresh cell.
    """

    def __init__(
        self,
        broker_dsn: str,
        module_name: str | Sequence[str],
        policy: "MasterPolicy",
        method: Literal["spawn"] = "spawn",
        **broker_kwargs: Any,
    ) -> None:

        self._broker_dsn = broker_dsn
        self._module_name: tuple[str, ...] = normalize_module_names(module_name)
        self._policy = policy
        self._method = method
        self._broker_kwargs = broker_kwargs

        self._consumer_prefix = f"{socket.gethostname()}-{os.getpid()}"
        self._subprocesses: dict[str, BaseProcess] = {}
        self._presence = MasterPresence()

        self._restarts: Any | None = None

        if self._policy.worker_policy.otel_enabled and otel is not None:
            self._restarts = otel.create_counter(
                name="binomic.worker.restarts",
                unit="{worker}",
            )

            otel.create_observable_gauge(
                name="binomic.worker.heartbeat.age",
                unit="s",
                observe=self._heartbeat_ages,
            )

    def _heartbeat_ages(
        self,
    ) -> Iterable[tuple[float, dict[str, str]]]:

        now = time.time()

        return [
            (now - beat, {WORKER_CONSUMER: consumer})
            for consumer, beat in self._presence.presence().items()
        ]

    def _run_proc(self, consumer: str) -> None:

        heartbeat = get_context("spawn").Value("d", 0.0)

        worker = Worker(
            broker_dsn=self._broker_dsn,
            module_name=self._module_name,
            consumer=consumer,
            policy=self._policy.worker_policy,
            presence=SlavePresence(heartbeat),
            **self._broker_kwargs,
        )

        match self._method:
            case "spawn" as method:
                ctx = get_context(method)
                process = ctx.Process(
                    name=consumer,
                    target=worker.run,
                )

                process.start()

            case _:
                raise UnsupportedError(
                    f"Unsupported start method: {self._method}",
                    extra={"method": self._method},
                )

        self._presence.watch(consumer, heartbeat)
        self._subprocesses[consumer] = process

        logger.info("Worker spawned", consumer=consumer, pid=process.pid)

    def _stop_proc(self, process: "BaseProcess") -> None:

        if process.is_alive():
            process.terminate()
            process.join(timeout=TERMINATE_TIMEOUT)

            if process.is_alive():
                process.kill()

            logger.info(
                "Worker terminated",
                consumer=process.name,
                pid=process.pid,
            )

    async def _visor(self) -> None:

        while True:
            await anyio.sleep(
                self._policy.worker_policy.heartbeat_interval * 2,
            )

            now = time.time()
            status = self._presence.presence()

            for consumer, process in self._subprocesses.items():
                # TODO: no first-beat grace — the presence cell starts at 0.0,
                # so a worker still starting up (spawn + imports + autodiscover
                # + broker connect) is killed and restarted every visor cycle.
                # Intentional for now: a start that slow is itself a fault worth
                # surfacing. Revisit with a first-beat grace window, keeping the
                # is_alive() arm always active.
                stalled = (
                    now - status.get(consumer, 0.0)
                    > self._policy.worker_policy.heartbeat_interval * 3
                )

                if stalled or not process.is_alive():
                    reason = "heartbeat" if stalled else "dead"

                    logger.warning(
                        "Worker restarted",
                        consumer=consumer,
                        reason=reason,
                    )

                    if self._restarts is not None:
                        self._restarts.add(
                            1,
                            attributes={
                                WORKER_CONSUMER: consumer,
                                RESTART_REASON: reason,
                            },
                        )

                    await anyio.to_thread.run_sync(self._stop_proc, process)

                    # Restart worker
                    self._run_proc(consumer)

    async def start(self) -> None:
        """Spawn the configured workers and run the supervision loop."""

        try:
            for i in range(self._policy.workers):
                self._run_proc(f"{self._consumer_prefix}-consumer-{i}")

            await self._visor()

        finally:
            await self.close()

    async def close(self) -> None:
        """Terminate every supervised worker, escalating to kill on timeout."""

        with anyio.CancelScope(shield=True):
            for process in self._subprocesses.values():
                await anyio.to_thread.run_sync(self._stop_proc, process)
