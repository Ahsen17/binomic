<div align="center">

# Binomic

A customized async task framework built on anyio and Redis Streams

[中文](README.md) **·** [English]

[![Tests](https://github.com/Ahsen17/binomic/actions/workflows/pytest.yml/badge.svg)](https://github.com/Ahsen17/binomic/actions/workflows/pytest.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.12+-blue.svg)](pyproject.toml)

</div>

---

## Introduction

Binomic is a customized async task framework: tasks are declared with a
decorator, messages are delivered over Redis Streams, multiprocess workers
consume and execute them, and an in-process master supervision loop oversees
the fleet and reclaims work from dead consumers. Message payloads are serialized with
[msgspec](https://jcristharif.com/msgspec/) JSON, and task IDs use UUIDv7.

## Features

- **Declarative tasks**: the `@task()` decorator with `direct` (immediate),
  `cron` (cron expression), and `interval` (fixed interval) modes; `direct`
  tasks can opt into `result=True` to persist return values
- **Redis Streams broker**: reliable delivery built on consumer groups and the
  PEL, with `xautoclaim`-based reclaim of messages from dead consumers; client
  and management APIs (`Binomic`, `DeadLetters`, `Results`) uniformly return
  `result.Result[..., BinomicError]` (`Ok` / `Err`)
- **Retries and dead-letter queue**: failed messages are redelivered after a
  backoff (1.5 seconds, doubling, capped at 30) up to `max_attempts`
  (3 by default); timed-out, stale and exhausted messages land in a dead
  letter queue (DLQ) that can be inspected, replayed and auto-pruned under a
  retention policy (7 days by default), and observed through an `on_dead`
  hook
- **Multiprocess workers**: the master spawns worker subprocesses via
  multiprocessing and supervises them with a presence heartbeat
- **Observability (optional)**: unified structlog logging, plus optional
  traces and metrics via `binomic[otel]` -- cross-process correlated spans and
  metrics such as execution duration, delivery lag and queue depth. Enable it
  with `BinomicConfig.otel_enabled`; the SDK and export stay with the
  application. See the [observability guide](docs/en/guide/observability.md)
- **Type safe**: fully mypy strict and ruff checked, with a generic
  `TaskSpec[P, T]` task registry
- **Litestar integration**: the built-in `BinomicPlugin` injects the Binomic
  client into Litestar dependencies

## Installation

```bash
# uv
uv add binomic

# pip
pip install binomic
```

Requires Python ≥ 3.12 and Redis ≥ 7.x.

## Quick start

### 1. Declare tasks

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

The first positional argument is the queue name (it must match the `queues`
configuration), and tasks are registered under the function name as written
(case-sensitive); functions in `cron` and `interval` mode take no arguments.
A task can also declare a dead-letter notification hook with `on_dead=fn`:
once its message enters the DLQ (timeout, staleness, or exhausted
`max_attempts`), `fn(entry, reason, exc)` is called once (no return value;
hook errors are logged and swallowed) — see the
[reliability guide](docs/en/guide/reliability.md).

### 2. Start and submit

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

Which stream a message lands in is decided by the queue in the task
declaration (a message does not specify one), and `enqueued_at` is stamped by
the client-side broker at enqueue time (not onto the `Message`), so it needs no manual
assignment. `submit` supports only the `direct` mode and returns
`Result[MessageEntry, BinomicError]` (internal enqueue degradations and full
queues surface as `Err(...)`): `cron` and `interval` tasks are registered
automatically when the client starts, and calling `submit` on them returns
`Err(ValidationError)` (all framework errors inherit from `BinomicError`). For
`direct` tasks declared with `result=True`, the worker stores a JSON-encoded
`Outcome` under `message.id` (retained for `BinomicConfig.result_ttl` seconds,
`600.0` by default) readable and awaitable via `Binomic.results(queue)`
(`Results`: `read` / `wait` / `delete` / `clear`). The
worker tuning knobs are `BinomicConfig` fields too:
`task_timeout` / `read_count` / `poll_interval` / `heartbeat_interval` /
`reclaim_interval` — see the [reliability guide](docs/en/guide/reliability.md).
The producer-side capacity limit `capacity` (one cap for every queue's
unacknowledged total, `None` unlimited by default) is one of its fields too;
see the same guide. The telemetry switch `otel_enabled` and the subprocess
hook `worker_init` are
`BinomicConfig` fields too; see the
[observability guide](docs/en/guide/observability.md). `module_name` accepts a
single package name or a sequence of non-overlapping packages, while the Redis
key prefix and consumer group name (`namespace`) use a fixed internal constant
(`"binomic"`) shared automatically by both client and workers; it is not a
user-facing parameter.

### 3. Integrate with Litestar

```python
from binomic.client import BinomicConfig
from binomic.plugin.litestar import BinomicPlugin
from litestar import Litestar

app = Litestar(
    plugins=[
        BinomicPlugin(
            app_name="myapp",
            broker_dsn="redis://localhost:6379/0",
            config=BinomicConfig(queues=["default"]),
        )
    ],
)
```

Inside handlers, the `Binomic` client is injected through the `binomic`
parameter; `BinomicPlugin` also accepts an optional `module_name` parameter
(defaulting to `app_name`) to load tasks across multiple packages.

## Architecture

```mermaid
flowchart TD
    P[Producer<br>Binomic client] -->|submit: direct| B[RedisBroker<br>Redis Streams]
    P -.->|registered at startup: cron / interval| S
    S -->|enqueued when due| B
    B -->|consumer group / PEL| W1[Worker 0<br>subprocess]
    B -->|consumer group / PEL| W2[Worker 1<br>subprocess]
    W1 -.->|failure: redeliver after a backoff<br>timeout / stale / exhausted: to the DLQ| B
    M[Master<br>supervision loop] -->|restart when unresponsive| W1
    M -->|restart when unresponsive| W2
    W1 -.->|presence heartbeat: IPC| M
    W2 -.->|presence heartbeat: IPC| M
```

- **Producer**: `Binomic.submit` creates a broker via `BrokerFactory` based on
  the broker DSN scheme and enqueues the message; `cron` and `interval` tasks
  do not go through `submit` and are registered as periodic jobs when the
  client starts.
- **Scheduler**: `TaskScheduler` creates the matching trigger for each of the
  `cron` / `interval` modes and enqueues through the same path as `direct`
  once a job is due. Each worker holds one of its own too, carrying the
  backoff of a failed redelivery.
- **Broker**: `RedisBroker` writes messages to Redis Streams: per-queue
  `:stream` (entry ids only) + `:hash` (full envelopes), plus `:context`
  (trace context by message id, swept on ack/dead) when telemetry is enabled;
  the DLQ uses `:dlq:stream` + `:dlq:hash`. Workers read them through a consumer
  group, and messages stranded in a dead consumer's PEL are redelivered via
  `reclaim` (`xautoclaim`), which bumps `attempt` and stamps anew. Failure
  retries keep the original stamp — `task_timeout` is a total delivery
  deadline.
- **Master / Worker**: the master supervision loop runs inside the client
  process and spawns worker subprocesses through multiprocessing, supervising
  their liveness. The heartbeat goes over
  **inter-process IPC** (one shared `multiprocessing.Value` per worker, created
  by the master and handed to the child through its constructor) rather than
  through Redis -- so beyond `is_alive()` it can still recognise a process that
  is up but has stopped beating; the master polls at a multiple of
  `heartbeat_interval` and terminates and rebuilds a worker the moment it is
  found unresponsive. Each worker executes tasks concurrently within its process via
  `anyio`. A task that succeeds is `ack`ed; one that fails is redelivered
  **after a backoff** while `max_attempts` lasts — the copy and the ack of the
  original are one atomic Lua call; timed-out, stale and exhausted messages
  land in the dead letter queue (DLQ); a cancelled task is **not** `ack`ed,
  leaving its message to `reclaim`.

## Roadmap

The list below tracks the known gaps and the planned iteration order; a
checked box means done. For what has landed, see
[CHANGELOG.md](CHANGELOG.md).

- [x] **P0 · OTel-instrumented supervision** -- the Master's supervision surface
  is now on `binomic[otel]`: a `binomic.worker.heartbeat.age` gauge and a
  `binomic.worker.restarts` counter (with the `binomic.worker.reason`
  attribute), emitted by the supervision loop in the client process for both
  alerting and audit; orderly shutdown is not counted as restarts
- [x] **P0 · Delayed task mode** -- adjudicated: **removed**. Task modes are
  now `direct` / `cron` / `interval`; to run something later, wait inside the
  task function or schedule it with the public `TaskScheduler.delay()`
  (in-process and non-durable; see the
  [scheduling guide](docs/en/guide/scheduling.md))
- [x] **P0 · Bounded storage** -- ack/dead/reclaim `XDEL` terminal entries;
  radix-tree nodes are released once fully deleted, so live queues are a
  sliding window that does not grow with history (verified empirically). The
  DLQ retention policy has since landed with the operations tooling
  (`dlq_retention`, 7 days by default, disableable)
- [x] **P1 · DLQ operations tooling** -- a standardized management surface for
  replay, inspection and retention: `await client.dead_letters(queue)` returns
  a queue-bound `DeadLetters` operations handle (depth / list / read / replay /
  prune; custom brokers are probed via `BrokerDeadLetterCapability`); replays redeliver
  to the original queue as brand-new messages (fresh UUID, `attempt` reset to 1,
  source record kept); the retention field `dlq_retention` (7 days by default,
  `None` disables) drives the worker's periodic pruning of expired records
  (the automatic sweep is the default; the handle's `prune(retention)` is the
  explicit trigger over the same primitive). **Behavior change**: the DLQ went
  from "deliberately never auto-pruned" to a 7-day default. See the
  reliability guide
- [x] **P1 · Configuration** -- `task_timeout` / `heartbeat_interval` /
  `reclaim_interval` / `read_count` / `poll_interval` are now `BinomicConfig`
  fields, mapped into the `WorkerPolicy` on context entry
- [x] **P1 · Dead-letter queue** -- timed-out, stale and exhausted messages
  land in the DLQ (`{namespace}:{queue}:dlq:stream` + `:dlq:hash`), inspectable
  and replayable
- [ ] **P2 · Large-scale stability testing** -- soak tests across multiple
  instances, Redis flaps and network partitions
- [x] **P2 · Redis HA compatibility** -- verified the eight broker scripts that
  existed at verification time (6 operations + observe/context) and
  consumer-group semantics under
  Sentinel/Cluster: Sentinel is usable (data-plane semantics equivalent to a
  standalone Redis, connection brought by the caller), Cluster is structurally
  unsupported (keyless script routing, multi-key scripts across slots,
  client-rejected multi-queue `XREADGROUP`). Verification assets live in
  `assets/` and `test_integration/ha/` (`pytest -m ha`); conclusions in the
  reliability guide. The later `dlq_prune` script has the same multi-key shape,
  so the Cluster constraints are unchanged.
- [x] **P2 · Producer-side capacity limit** -- `BinomicConfig.capacity` caps
  every queue's unacknowledged total (the stream length); submissions onto a
  full queue are rejected immediately: `direct` raises `QueueCapacityError`,
  scheduled paths log, count the rejection and drop the round; the check is
  atomic with the enqueue in one script, and retry/reclaim keep the depth
  constant so they never consume capacity. See the reliability guide
- [x] **P2 · Producer-side rate limiting** -- adjudicated as not built: the
  delivery rate is orthogonal to the two existing dimensions, `capacity`
  (inventory) and `concurrency` (execution concurrency); the gap is real but
  no scenario drives it, and the control surface gains no rate dimension. See
  the [technical debt page](docs/en/guide/tech-debt.md)
- [x] **P2 · Multi-instance** -- consumer names carry hostname + master-pid
  prefixes, so instances never collide on the same host or across hosts, and
  reclaim sweeps away dead empty-PEL consumers, so several client instances can
  share one Redis database
- [x] **P2 · Observability** -- unified structlog logging (submission,
  execution, retry/DLQ, supervision and lifecycle) plus optional traces and
  metrics via `binomic[otel]`: producer/consumer spans correlated across
  processes, plus execution duration, delivery lag, phase counters, queue
  depth and in-flight tasks. `BinomicConfig.otel_enabled` turns it on; SDK
  assembly and export stay with the application. Custom brokers that skip
  `BrokerTelemetryCapability` degrade to root spans and no queue gauges

## Development

```bash
make install    # set up the virtual environment and install dependencies
make check      # lint + type check + full test suite
make coverage   # coverage report (fail_under = 80)
make changelog  # regenerate CHANGELOG.md with git-cliff
```

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/);
see [CONTRIBUTING_en.md](CONTRIBUTING_en.md) for details.

## Changelog

[CHANGELOG.md](CHANGELOG.md) is generated from the commit history by
[git-cliff](https://git-cliff.org) and must not be edited by hand.

## License

[MIT](LICENSE)
