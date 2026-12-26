# Reliability

A message that has been sent out can fail, overrun its timeout, or go
stranded. This page covers how Binomic handles each case: **retrying a
failure**, **timeouts and staleness**, the **dead letter queue (DLQ)**, and
**Redis HA topology compatibility**. See [Architecture](architecture.md) for
where they sit in the pipeline.

## Attempts and the deadline

`Message` carries an `attempt` field (default `1`) that is serialized with
the payload, so it travels with the message across processes and across
redeliveries. `task_timeout` is a message's **total delivery deadline**: it
starts at the first enqueue and redelivery does not reset it. Together they
decide every message's fate.

- the client's first delivery: `attempt = 1`;
- a worker whose task fails: the broker-side Lua script bumps `attempt`, and
  the message is redelivered after a backoff;
- `reclaim` picking up a message stranded by a dead worker: `attempt` is
  bumped and the stamp **renewed** (see below).

## Retrying a failure

When a task raises, the worker:

1. logs the failure;
2. if `attempt + 1 > max_attempts` (default `3`), the message goes to the
   **dead letter queue** and the flow ends;
3. otherwise the worker's own scheduler defers an atomic broker re-enqueue by
   a **backoff** — a single Lua call that writes the copy and acks the
   original together. The copy's `attempt` is already bumped, while its
   `enqueued_at` **keeps the original value** (the deadline accumulates
   across retries, see below).

```{note}
Redelivery is **not** immediate: the backoff starts at 1.5 seconds, doubles
each time (3 / 6 / 12 / 24 seconds) and caps at **30 seconds**. The wait is
held by a scheduler the worker owns, and it is scheduled to run even when the
loop reaches it late — a busy event loop never silently skips a retry. The
backoff is currently fixed; if you need a different rhythm, wait inside the
task function itself.
```

## The capacity limit

`BinomicConfig.capacity` caps **every queue's** unacknowledged total (`None`
means unlimited and is the default; `0` rejects every new submission). The
unacknowledged total is the queue stream's length `XLEN`: a message stays in
the stream from enqueue until ack/dead/retry/reclaim removes it, so
**in-flight** messages — taken by a consumer but not yet acknowledged — count
as well.

The check and the write run atomically inside one Lua script: at the limit the
`enqueue` writes nothing and answers with a rejection, which the broker raises
as `QueueCapacityError` (carrying the depth and the limit observed at
rejection). The two submission paths behave differently:

- `direct`: `submit` returns `Err(QueueCapacityError)` to the caller, who
  decides between retrying and giving up;
- `cron` / `interval`: delivery happens inside a scheduler job with no channel
  back to a caller — a rejection is logged as a warning, counted
  (`binomic.task.rejections`, gated by `otel_enabled`) and that delivery is
  dropped; a periodic task simply comes back next round.

Retry and reclaim re-entries keep the depth constant (each script adds the new
entry before removing the old one), so system-recovery paths never consume
capacity and are never rejected for it. With several instances sharing one
Redis database the count is global across them.

Note: do not bypass binomic and run `XADD` / `XDEL` / `XTRIM` against the
stream directly — the first skips the capacity check, the others release or
cut the depth and defeat the limit.

## Timeout and staleness (straight to the DLQ)

`task_timeout` bites in two places, both meaning "total delivery deadline":

- **execution timeout**: execution receives the **remaining budget**
  (`task_timeout` minus the time already spent queued); when it runs out the
  task is cancelled — the message goes **straight to the DLQ, with no retry**;
- **staleness**: a message whose `enqueued_at` is older than `task_timeout`
  (it queued too long) is not executed and goes straight to the DLQ.

A failure retry does **not** reset the deadline: the copy keeps the original
`enqueued_at`, so a message whose "queueing + execution + backoff" total
exceeds `task_timeout` is judged stale and DLQ'd on its next delivery. The
one exception is `reclaim` (below).

## The dead letter queue (DLQ)

Three kinds of message end up in the DLQ: execution timeouts, stale
messages, and exhausted `max_attempts`. The DLQ is a pair of keys per queue —
`{namespace}:{queue}:dlq:stream` plus `:dlq:hash`. The copy's `attempt`
matches the last delivery (terminal states do not bump it) and the payload is
preserved whole: inspectable and replayable.

### DLQ management surface

A broker implementing `BrokerDeadLetterCapability` (the built-in `RedisBroker` does)
exposes inspection, replay and pruning methods. The client does not mirror
them directly: `await client.dead_letters(queue)` resolves the broker and
probes the capability (returning `Err(UnsupportedError)` when the broker lacks
it), returning `Ok(DeadLetters)` — a **`DeadLetters` operations handle** bound to that queue.
Inspection, replay and on-demand pruning go through the handle and return `Result[..., BinomicError]`. The worker's
periodic sweep (see "Retention") is the automatic default; the handle's
`prune` is the explicit trigger over the same primitive:

| Handle method | Delegates to | Behavior |
|-|-|-|
| `dead_letters.depth()` | `dlq_depth(queue)` | Returns `Ok(count)` of dead letters currently held |
| `dead_letters.list(limit=50, cursor=None)` | `dlq_list(...)` | Pages oldest-first, returning `Ok((records, next_cursor))`; the cursor is an exclusive bound, so pages never repeat or skip |
| `dead_letters.read(entry_id)` | `dlq_read(...)` | Returns `Ok(DeadLetterEntry)` by stream entry id, or `Ok(None)` |
| `dead_letters.replay(entry_id)` | `dlq_replay(...)` | Replay (semantics below), returning `Ok(MessageEntry)` or `Err(...)` |
| `dead_letters.prune(retention)` | `dlq_prune(...)` | Delete records that entered the DLQ more than `retention` seconds ago (`retention` must be positive), returning `Ok(count)` |

Records come back as `DeadLetterEntry` (subclassing `MessageEntry`): `id` (the
DLQ stream entry id — the handle for replays and deletion), `queue`,
`message` (the original message, with its terminal `attempt`), `enqueued_at`
(the last delivery stamp), plus `dead_at` (when the message entered the DLQ,
derived from the entry id's millisecond stamp — never stored).

### Replay semantics

`dlq_replay` re-delivers a DLQ record to its original queue as a **brand-new
message**:

- a fresh UUID and `attempt` reset to `1` — the replay gets the full retry
  budget, which is what "rerun after the fix" needs;
- the original payload is preserved whole;
- **the source record is kept**: replaying never deletes the DLQ record,
  which stays as the trace that this message was replayed;
- the same entry may be replayed repeatedly, and every replay is a fresh
  execution — whether and how often to replay is the caller's judgment;
- a full target queue returns `Err(QueueCapacityError)` (same as `submit`); an
  unknown entry (including one already pruned) returns
  `Err(DeadLetterEntryNotFoundError)`; an internal enqueue degradation returns
  `Err(BrokerError)`.

### Retention (automatic cleanup)

**Behavior change**: DLQ records are no longer kept forever. `dlq_retention`
(a `BinomicConfig` and `WorkerPolicy` field, default `7 * 86400.0` — seven
days) bounds how long a record may sit in the DLQ: the worker sweeps every 60
seconds and atomically deletes expired records (stream entry and hash record
together); deletion lands at most one sweep after the retention elapses.

- set it to `None` to disable the sweep and restore the old keep-forever
  behavior;
- the age comes from the DLQ stream entry id's prefix (the Redis server
  millisecond stamp), so pruning never decodes payloads; a single call
  deletes at most 1000 records and the rest wait for the next sweep;
- deletion is irreversible: records not yet replayed expire like any other —
  for long-lived archives set `dlq_retention` to `None` or a larger value.

The death reason (execution timeout / staleness / exhausted attempts) is not
written into the DLQ record: the `on_dead` hook already reports it in real
time when the message enters the DLQ (next section), while the inspection
surface shows what happened (task, arguments, attempts, times); the
adjudication of that gap lives in [tech debt](tech-debt.md).

## Dead-letter notification hooks (on_dead)

The DLQ is not a silent end: a task can declare a **dead-letter notification
hook** with `@task(..., on_dead=fn)`. After a message enters the DLQ through
any of the three paths above, the worker calls `fn` once — after the DLQ
write has completed — handing over the message context:

```python
from binomic.broker import MessageEntry
from binomic.task import OnDeadReason, task


def alert(
    entry: MessageEntry,
    reason: OnDeadReason,
    exc: BaseException | None,
) -> None:
    print(f"[{reason}] {entry.message.task} on {entry.queue} is dead")


@task("default", on_dead=alert)
async def charge() -> None: ...
```

The hook contract:

- called with the **positional arguments** `fn(entry, reason, exc)`: `entry`
  is the consumer-side envelope `MessageEntry` (queue, stream entry id,
  payload, and the delivery stamp); `reason` is one of `"timeout"` /
  `"expired"` / `"max_attempts"`; `exc` is the triggering exception — the
  `TimeoutError` instance for an execution timeout, the task's original
  exception at exhausted attempts, and `None` for staleness;
- **no return value**: the hook is a notification about a fact, not control
  flow — return values are ignored; later dispositions such as replays go
  through the DLQ management surface above;
- sync and async functions both work;
- **delivery semantics are never affected**: an exception raised by a hook is
  logged (warning) and swallowed, and the consume loop carries on; only
  cancellation (and exit signals) propagate as-is;
- **best-effort resolution**: the hook rides on the task declaration and
  reaches the worker through the same `autodiscover` path; if the message's
  task name is not registered, the hook is skipped and the DLQ write is
  unaffected;
- **hooks must be fast**: they run outside `task_timeout` with no timeout
  budget — a hanging hook pins one concurrency slot.

The type aliases `OnDeadReason` and `OnDeadHook` are exported from
`binomic.task` for annotating hook functions.

## reclaim: crash recovery

When a worker process dies (crash, SIGKILL), nobody acks what sat in its PEL.
Other consumers run `XAUTOCLAIM` every `reclaim_interval`, taking over
messages idle for more than `min_idle_ms` (`task_timeout` in milliseconds,
floored at 10 seconds). Unlike a failure retry, a reclaimed copy is **stamped
anew**: the worker died — a *lost delivery*, not a task failure — so the copy
gets a full fresh deadline window. Otherwise the stranding time alone would
already read as stale, and every reclaimed message would arrive dead on
arrival. `attempt` is bumped as usual.

Beyond the `XAUTOCLAIM` arm, the same script also performs a
**consumer-metadata sweep**: consumer names carry hostname + master-pid
prefixes (so instances never collide on the same host or across hosts), and scaling instances up and down leaves
dead consumers behind in the group. Consumers whose PEL is empty and whose
idle time exceeds `gc_idle_ms` (derived from the policy, floored at ten
`reclaim_interval`s) are dropped. A consumer with pending entries is never
touched — `DELCONSUMER` would destroy its unacked entries and strand those
messages for good.

## Neither retried nor dead-lettered

- an unregistered task name (`TaskNotFoundError`): redelivering the same
  payload cannot change the outcome, so the message is acked and dropped;
- a cancelled task, or a worker that received an exit signal (`SystemExit` /
  `KeyboardInterrupt`): the exception propagates as-is, the message is **not
  acked** and stays in the PEL for the next `reclaim` to hand to another
  consumer.

Payload integrity is guarded at the broker: `acquire` / `reclaim` clean up
entries whose body cannot be read (`XACK` + `XDEL`); such corruption does not
count as an attempt.

## Redis HA topology compatibility

`RedisBroker` targets a **directly-connected, single-instance** Redis. Below
are the conclusions of the Sentinel / Cluster compatibility verification
(2026-10, measured against real topologies; see the assets note at the end).

### Sentinel: usable (you bring the connection)

Data-plane semantics are fully equivalent to a standalone Redis: the 8 broker
scripts that existed at verification time, and the consumer-group semantics,
passed against the Sentinel-resolved primary (the later `dlq_prune` script has
the same multi-key shape and does not change the conclusion). The framework ships no Sentinel wiring; resolve the primary with
redis-py's `Sentinel` and inject it:

```python
from redis.asyncio import Redis
from redis.asyncio.sentinel import Sentinel

from binomic.broker import RedisBroker

sentinel = Sentinel([("127.0.0.1", 26380), ("127.0.0.1", 26381), ("127.0.0.1", 26382)])


class SentinelBroker(RedisBroker):
    """Wire the broker to the primary resolved by Sentinel."""

    def _ensure_client(self) -> Redis:
        if self._client is None:
            self._client = sentinel.master_for("mymaster", decode_responses=True)
        return self._client


broker = SentinelBroker(
    dsn="redis://localhost:6379/0", queues=["default"], namespace="binomic"
)
```

This relies on the private `_ensure_client` seam (the same seam the
verification suite uses). It is a documented compatibility path, not a
supported API — a framework upgrade may require adjusting the subclass.

### Cluster: not supported

All three structural conflicts were reproduced against a real 3-primary /
3-replica cluster (Redis 7.4):

1. Broker scripts are invoked **keylessly** (`keys=[]`) and build key names
   from ARGV, so each invocation is routed to an arbitrary primary; touching
   a key that lives elsewhere fails with
   `Script attempted to access a non local key ...`. Single-key scripts
   succeed only about one third of the time — the nondeterminism itself is
   the incompatibility.
2. Most scripts touch several keys in one call (stream, hash, the DLQ pair,
   context); these keys carry no hash tags and land on different slots.
3. The multi-queue `XREADGROUP` inside `acquire` is rejected by the client:
   `XREADGROUP - all keys must map to the same key slot`.

None of these can be worked around from the outside — gathering the keys
under hash tags is a framework-level redesign of the key layout. For Cluster
requirements, use a standalone or Sentinel deployment, or wait for framework
support.

### The verification assets

`assets/sentinel/` and `assets/cluster/` orchestrate both topologies with
Docker Compose (host networking, ports offset from the defaults; see
`assets/README.md`); `uv run pytest test_integration/ha -m ha` runs the
suites, and they skip entirely when the environments are down. Verified
against Redis 7.4.11 and redis-py 8.1.0.
