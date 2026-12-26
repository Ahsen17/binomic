# Task modes and scheduling

A task's mode is fixed **at declaration time**, and it decides when the task
runs: immediately on submission, or repeatedly on a schedule. There are three
modes — `direct`, `cron`, and `interval`. See [Architecture](architecture.md)
for where they sit in the submission path.

## Declaring tasks

```python
from binomic.task import task


@task("default")
def example(index: int = 0) -> None: ...
```

The first positional argument is the **queue name** and must match a queue in
`BinomicConfig`'s `queues`; `mode` is keyword-only and defaults to `"direct"`.
Tasks are registered under the function name **as written** (case-sensitive),
which is how you refer to a task when submitting it; names are unique within the
registry, so registering a second task under the same name raises
`DuplicateTaskError`. Each task can also declare a dead-letter notification
hook with `on_dead` (`@task(..., on_dead=fn)`): once its message enters the
DLQ — timeout, staleness, or exhausted `max_attempts` — `fn(entry, reason,
exc)` is called once; the contract is described in
[Reliability](reliability.md).

| Mode | Extra argument | When it runs | Takes arguments |
|-|-|-|-|
| `direct` | none (default) | immediately on submission | yes |
| `cron` | `cron`: cron expression string | repeatedly, on the cron expression | **no** |
| `interval` | `interval`: interval in seconds | repeatedly, every given number of seconds | **no** |

```python
# Run every 5 minutes (cron expression: minute/hour/day/month/weekday)
@task("default", mode="cron", cron="*/5 * * * *")
def periodic() -> None: ...


# Run every 30 seconds
@task("default", mode="interval", interval=30)
def poll() -> None: ...
```

Validation happens immediately at declaration time, raising `ValidationError` for
anything invalid:

- a missing required argument: the `cron` / `interval` modes each require their
  corresponding argument;
- a periodic task that takes arguments: functions in `cron` and `interval`
  mode **must take no arguments** — a periodic firing has no call arguments to
  pass (see the next section for why);
- an unsupported mode: `mode` accepts only the three above; any other value
  (including the old `"delay"`) raises `ValidationError` at declaration time.

Interval values only have to be **positive**, and that is checked by the
decorator at **declaration time** (`interval <= 0` raises `ValidationError`).
`TaskScheduler` itself is a generic callable wrapper that knows nothing about
task semantics, so it performs no such validation — see "Using the scheduler
directly" below.

```{note}
`cron` and `interval` fire according to the **scheduler's timezone**, which
defaults to **UTC**. Automatic registration of periodic tasks by the client
takes no timezone configuration, so `cron="0 9 * * *"` means **9 AM UTC**, not
9 AM local time. To fire on another timezone, register the task yourself with
`TaskScheduler(timezone=...)` as shown below.
```

## Submitting tasks

`Binomic.submit` hands a `Message` to the client, but it **supports only the
`direct` mode**: the message is written to the task's declared queue
immediately, and `Result[MessageEntry, BinomicError]` is returned (`Ok(MessageEntry)`
carries stream entry id, queue, message and enqueue stamp; internal degradations,
unknown tasks, or capacity rejections return `Err(BinomicError)`). Calling
`submit` on a `cron` or `interval` task returns `Err(ValidationError)` — periodic tasks
do not accept one-off submissions; their firings are registered automatically
by the client at startup (see the next section). Only `direct` tasks may declare
`result=True` (periodic tasks with `result=True` raise `ValidationError` at
decoration time), allowing callers to read or await `msgspec.json`-encoded
outcomes via `await binomic.results(queue)`. Which stream a message lands
in is decided by the **queue in the task declaration**; `submit` does not take
a caller-specified queue.

```{note}
The framework offers no one-off delayed task mode. To run something after a
delay, wait inside the task function, or use the public `TaskScheduler.delay()`
to schedule any callable as a deferred job.
```

```python
from binomic.broker import Message

# `binomic` is built as shown in the quick start
async with binomic:
    entry = (await binomic.submit(Message(task="example", args=[1]))).unwrap()
```

## Registering periodic tasks

As the client enters its context (`async with binomic`), it walks every `cron`
/ `interval` task in the registry and registers one periodic job per task:
each firing enqueues a message to that task's queue. This also explains the
constraint from the previous section — a periodic firing's message carries no
call arguments, so a periodic task must be a function that takes none.

## Using the scheduler directly

`TaskScheduler` is public API and can be used independently of the client.

```python
import asyncio

from binomic.task import TaskScheduler


def send_reminder(user_id: str) -> None:
    print(f"reminder for {user_id}")


async def main() -> None:
    scheduler = TaskScheduler()
    scheduler.start()  # requires a running event loop
    scheduler.delay(func=send_reminder, delay=5.0, args=("u-1",))

    await asyncio.sleep(6)  # wait for the job to come due
    scheduler.close()


asyncio.run(main())
```

`TaskScheduler` takes plain callables and knows nothing about `TaskSpec`: the
delay, cron expression and interval are supplied by the caller, and `func` is
invoked as-is when a job is due. `delay()` is a generic scheduling primitive,
not a task mode: a worker's failed redelivery uses it to defer
`broker.retry`.

- **Requires a running event loop**: `TaskScheduler` is built on APScheduler's
  `AsyncIOScheduler`, which captures the current event loop in place when
  `start()` is called — calling `start()` outside an event loop raises
  `RuntimeError: no running event loop`. The three methods are themselves
  synchronous, but they presuppose a running event loop (the client path
  satisfies this naturally, since it starts the scheduler inside its own loop).
- **Construction**: `TaskScheduler(timezone=UTC)`, with UTC as the default
  timezone; the triggers created by all three methods use that timezone.
- **Methods**: `delay(func, *, delay, args=None, kwargs=None)`,
  `cron(func, *, cron, args=None, kwargs=None)`, and
  `interval(func, *, interval, args=None, kwargs=None)` are all **synchronous
  methods**; `func` is the callable to invoke when a job is due, and `args` /
  `kwargs` are passed through to it unchanged. The scheduler knows nothing
  about task semantics; an invalid timing value surfaces as a trigger
  construction error from APScheduler.
- **Where validation lives**: task semantics (mode, required arguments,
  positivity, `on_dead` being callable) are checked by the `@task` decorator
  at **declaration time**; `Binomic.submit` accepts only `direct` tasks. The
  scheduler only schedules. A worker's failed redelivery calls
  `scheduler.delay` directly to defer `broker.retry` (see
  [Reliability](reliability.md)).
- **Lifecycle**: jobs only start firing after `start()` is called, and `close()`
  stops them. Both are synchronous methods; `close()` stops the underlying
  `AsyncIOScheduler` on the next tick of the event loop. Note that calling
  `close()` immediately after scheduling leaves no time for the job to fire
  (the example above waits with `await asyncio.sleep(6)`).
- **A late job still runs**: jobs scheduled through `delay` carry
  `misfire_grace_time=None`, so even when the scheduler only gets around to one
  after its `run_date` (the event loop was busy, or the process stalled), it
  still fires instead of being discarded as a missed run — a deferred job
  stands for work that must happen; `cron` / `interval` keep APScheduler's
  default grace.
