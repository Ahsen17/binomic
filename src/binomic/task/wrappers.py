import inspect
from collections.abc import Callable
from typing import Literal, cast, overload

from binomic.base import ValidationError

from .types import OnDeadHook, TaskSpec

__all__ = ("task",)


@overload
def task[**P, T](
    queue: str,
    *,
    mode: Literal["direct"] = "direct",
    result: bool = False,
    on_dead: OnDeadHook | None = None,
) -> Callable[[Callable[P, T]], TaskSpec[P, T]]: ...


@overload
def task[**P, T](
    queue: str,
    *,
    mode: Literal["cron"],
    cron: str,
    result: Literal[False] = False,
    on_dead: OnDeadHook | None = None,
) -> Callable[[Callable[P, T]], TaskSpec[P, T]]: ...


@overload
def task[**P, T](
    queue: str,
    *,
    mode: Literal["interval"],
    interval: float,
    result: Literal[False] = False,
    on_dead: OnDeadHook | None = None,
) -> Callable[[Callable[P, T]], TaskSpec[P, T]]: ...


def task[**P, T](
    queue: str,
    *,
    mode: Literal["direct", "cron", "interval"] = "direct",
    cron: str | None = None,
    interval: float | None = None,
    result: bool = False,
    on_dead: OnDeadHook | None = None,
) -> Callable[[Callable[P, T]], TaskSpec[P, T]]:
    """Declare a task in ``queue`` and return its ``TaskSpec``.

    ``direct`` tasks are submitted by name and execute as soon as a worker
    picks the message; setting ``result=True`` persists their return value
    for later retrieval. ``cron`` and ``interval`` tasks are periodic: the
    client registers them when its async context starts, so they take no
    arguments, forbid ``result=True``, and reject ``submit``. ``on_dead`` is
    an optional notification hook, called once after the message enters the
    DLQ.
    """

    if on_dead is not None and not callable(cast("object", on_dead)):
        raise ValidationError(
            "`on_dead` must be callable",
            extra={"field": "on_dead"},
        )

    match str(mode):
        case "direct":
            pass

        case "cron":
            if cron is None:
                raise ValidationError(
                    "`cron` must be a valid cron expression",
                    extra={"field": "cron", "mode": "cron"},
                )

        case "interval":
            if interval is None or interval <= 0:
                raise ValidationError(
                    "`interval` must be a positive number",
                    extra={"field": "interval", "interval": interval, "mode": "interval"},
                )

        case _:
            raise ValidationError(
                f"Unsupported task mode `{mode}`; expected direct, cron or interval",
                extra={"field": "mode", "mode": mode},
            )

    def decorator(fn: Callable[P, T]) -> TaskSpec[P, T]:

        if mode in ("cron", "interval"):
            if result:
                raise ValidationError(
                    "`result` is only supported for direct tasks",
                    extra={"task": fn.__name__, "mode": mode, "field": "result"},
                )

            sig = inspect.signature(fn)
            if len(sig.parameters.values()) > 0:
                raise ValidationError(
                    "Cron/Interval tasks must not have any parameters",
                    extra={"task": fn.__name__, "mode": mode},
                )

        return TaskSpec(
            name=fn.__name__,
            queue=queue,
            func=fn,
            mode=mode,
            cron=cron,
            interval=interval,
            result=result,
            on_dead_hook=on_dead,
        )

    return decorator
