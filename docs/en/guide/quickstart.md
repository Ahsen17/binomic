# Quick start

## Installation

```bash
# uv
uv add binomic

# pip
pip install binomic
```

## Declare tasks

Declare tasks in a `tasks.py` module inside your application package (the
worker discovers every `tasks.py` module through `autodiscover`):

```python
# myapp/tasks.py
import time

from binomic.task import task


@task("default")
def example(index: int = 0) -> None:
    print(f"[{index}] Current time: {time.time()}")


@task("default", result=True)
def add(a: int, b: int) -> int:
    return a + b


@task("default", mode="cron", cron="*/5 * * * *")  # runs every 5 minutes
def periodic() -> None: ...


@task("default", mode="interval", interval=30)  # runs every 30 seconds
def poll() -> None: ...
```

The first positional argument is the **queue name** and must match a queue in
the client's `queues` configuration. Tasks are registered under the function
name **as written** (case-sensitive: `example`, `periodic`, and `poll`
above), which is how you refer to a task when submitting it.

Functions in the two periodic modes, `cron` and `interval`, **take no
arguments** — a periodic firing has no call arguments to pass, so declaring
one raises `ValidationError` outright (all framework errors inherit from
`BinomicError`). See [Task modes and scheduling](scheduling.md) for the full
description of all three modes.

## Start and submit

```python
from binomic.client import Binomic, BinomicConfig, BinomicFactory
from binomic.broker import Message

factory = BinomicFactory(
    broker_dsn="redis://localhost:6379/0",
    module_name="myapp",
    config=BinomicConfig(queues=["default"], workers=2, concurrency=5),
)

binomic: Binomic = factory.create()

# Entering the context starts the master (spawning worker subprocesses)
# and exposes the submission entry point; construction has already
# discovered and registered every tasks.py module inside myapp
async with binomic:
    entry = (await binomic.submit(Message(task="add", args=[1, 2]))).unwrap()
    results = (await binomic.results("default")).unwrap()
    total = (await results.wait(entry.message.id)).unwrap()
```

- Operational methods on `Binomic`, `DeadLetters`, and `Results` return
  `result.Result[..., BinomicError]` (`Ok` / `Err`); only `direct` tasks
  declared with `@task(..., result=True)` persist an `Outcome` in Redis under
  `message.id` (for `BinomicConfig.result_ttl` seconds, `600.0` by default),
  retrievable via `Results.read` (`Ok(None)` while pending, `Ok(Outcome)` once
  ready) or `Results.wait` (`Ok(value)`);

- `broker_dsn` is the **only** Redis connection you supply: both delivery and
  consumption go through the Redis Streams it points at, while the master's
  liveness supervision of workers goes over inter-process IPC and needs no Redis;
- in `BinomicConfig`, `workers` is the number of worker subprocesses the
  master spawns, `concurrency` is the number of tasks each worker runs
  concurrently, and `max_attempts` is the attempt budget for a single message, while
  `capacity` is one unacknowledged-total cap shared by every queue (default
  `None`, unlimited) — see [Reliability](reliability.md) for both; `task_timeout` (total
  delivery deadline, in seconds), `read_count` and `poll_interval` (the fetch
  loop), and `heartbeat_interval` and `reclaim_interval` (the liveness beat
  and crash-recovery cadence) are fields too, with defaults in the API
  reference;
- a `Message`'s `task` is the task name and `args` / `kwargs` carry the call
  arguments (the example above calls `example` with `index=1`). Which stream a
  message lands in is decided by the **queue in the task declaration** — a
  message neither needs nor can specify a queue;
- `module_name` accepts either a single package name (`"myapp"`) or a sequence
  of non-overlapping packages (such as `["myapp", "shared_tasks"]` or
  `["svc.billing", "svc.orders"]`) so one client and worker fleet loads tasks
  across multiple packages. Empty inputs, duplicates, and parent/child overlaps
  (e.g., `["a", "a.b"]`) are rejected with `ValidationError`, and duplicate
  task names across packages raise `DuplicateTaskError`;
- the Redis key prefix and consumer group name (`namespace`) use a fixed
  internal constant (`"binomic"`) rather than a user-facing parameter, so the
  client and workers share one namespace automatically (use separate Redis
  databases for independent Binomic deployments);
- `enqueued_at` needs no manual assignment: the client-side broker stamps it
  -- not onto the `Message` itself -- at the moment of **actual delivery**,
  which is also why periodic tasks see the current time on every
  delivery;
- telemetry is enabled with `otel_enabled`, and `worker_init` installs the SDK
  inside each worker subprocess; see [Observability](observability.md).
