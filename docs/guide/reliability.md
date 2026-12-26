# 可靠性

一条消息投出去之后可能执行失败、超时或滞留。这一页说明各类情形的处置：
**失败重试**、**超时与超龄**、**死信队列（DLQ）**，以及 **Redis 高可用拓扑的
兼容性**。它们在链路中的位置见[架构](architecture.md)。

## 尝试次数与时限

`Message` 带一个 `attempt` 字段（默认 `1`），随 payload 一起序列化，跨进程、跨重投
都跟着消息走。`task_timeout` 则是一条消息的**投递总时限**：从首次入队起算，重投不
重置。两者配合给出每条消息的处置规则。

- 客户端首次投递：`attempt = 1`；
- Worker 执行失败：`attempt` 由 broker 侧 Lua 脚本 +1，随后退避重投；
- `reclaim` 回收宕机 worker 滞留的消息：`attempt` +1，且**重新写入时间戳**（见下文）。

## 失败重试

任务抛异常时，Worker 按以下顺序处理：

1. 记一条失败日志；
2. 若 `attempt + 1 > max_attempts`（默认 `3`），消息进**死信队列**，流程结束；
3. 否则经 Worker 自有的调度器按**退避**延时调用 broker 的原子重投脚本——它把
   「写入副本」与「ack 原件」合并为一次 Lua 调用，副本的 `attempt` 已 +1，而
   `enqueued_at` **保留原值**（时限跨重投累计，见下文）。

```{note}
重投**不是**立即发生的：退避首跳 1.5 秒，逐次翻倍（3 / 6 / 12 / 24 秒），封顶
**30 秒**，由 Worker 自己持有的调度器承担，并且「迟到也执行」——不会因为事件循环
繁忙而被静默跳过。退避间隔目前固定，不可配置；需要别的节奏时，请在任务函数内部
自行等待。
```

## 容量上限

`BinomicConfig.capacity` 为**所有队列**的未确认总数设置统一上限（`None` 表示
不限流，为默认值；`0` 表示拒绝全部新提交）。未确认总数即队列 stream 的长度
`XLEN`：消息自入队起留在 stream 中，直到 ack/dead/retry/reclaim 将其移除，因此
**在途**（已被消费者取走、尚未确认）的消息同样计入。

检查与入队在同一个 Lua 脚本内原子完成：深度达到上限时，本次 `enqueue` 不执行
写入并返回拒绝，broker 将其抛为 `QueueCapacityError`（携带拒绝时的深度与上限）。
两条提交路径的行为不同：

- `direct`：`submit` 返回 `Err(QueueCapacityError)`，由调用方决定重试或放弃；
- `cron` / `interval`：投递发生在调度作业内部、没有调用方通道，被拒时记录 warning
  日志、计数（`binomic.task.rejections`，受 `otel_enabled` 门控）并放弃该次投递；
  周期任务下一轮自然重试。

retry 与 reclaim 的重入前后深度不变（同脚本内先加新、后删旧），因此系统恢复
路径永远不占容量、也不会被容量拒绝。多实例共享同一 Redis 时，计数为全局合计。

注意：请勿绕过 binomic 直接对 stream 执行 `XADD` / `XDEL` / `XTRIM`——前者绕过
容量检查，后者直接释放或削减深度，使上限失去意义。

## 超时与超龄（直送 DLQ）

`task_timeout` 在两处生效，语义都是「投递总时限」：

- **执行超时**：任务拿到的是**剩余预算**（`task_timeout` 减去排队已耗时），预算耗尽
  即被取消——消息**直接进 DLQ，不重试**；
- **超龄**：消息的 `enqueued_at` 距今已超过 `task_timeout`（排队太久）——不执行，
  直接进 DLQ。

失败重投**不重置**时限：副本保留原 `enqueued_at`，所以「排队 + 执行 + 退避」累计
超过 `task_timeout` 的消息，会在下次投递时被超龄判定送入 DLQ。唯一的例外是
`reclaim`（见下文）。

## 死信队列（DLQ）

进入 DLQ 的三类消息：执行超时、排队超龄、`max_attempts` 耗尽。DLQ 是每个队列一对
键——`{namespace}:{queue}:dlq:stream` + `:dlq:hash`；副本的 `attempt` 与最后一次
投递一致（终态不再加一），原始 payload 原样保留，可检查、可重放。

### DLQ 管理面

实现了 `BrokerDeadLetterCapability` 的 broker（内置 `RedisBroker` 即是）提供检查、重放
与清理方法。client 不直接暴露这些方法：`await client.dead_letters(queue)` 完成
broker 解析与能力探测（broker 不支持该能力时返回 `Err(UnsupportedError)`），成功时返回
`Ok(DeadLetters)`（绑定该队列的 **`DeadLetters` 操作句柄**），检查、重放与按需清理经句柄进行并返回 `Result[..., BinomicError]`；
worker 的周期清理（见「保留策略」）是自动默认，句柄的 `prune` 是同一维护原语
的显式触发口径：

| 句柄方法 | 委托 | 行为 |
|-|-|-|
| `dead_letters.depth()` | `dlq_depth(queue)` | 返回 `Ok(当前记录条数)` |
| `dead_letters.list(limit=50, cursor=None)` | `dlq_list(...)` | 按进入顺序分页，返回 `Ok((记录列表, 下一页游标))`；游标是排他边界，翻页不重不漏 |
| `dead_letters.read(entry_id)` | `dlq_read(...)` | 按条目 id 读取单条完整记录，不存在返回 `Ok(None)` |
| `dead_letters.replay(entry_id)` | `dlq_replay(...)` | 重放（语义见下），返回 `Ok(MessageEntry)` 或 `Err(...)` |
| `dead_letters.prune(retention)` | `dlq_prune(...)` | 删除进入 DLQ 超过 `retention` 秒的记录（`retention` 须为正数），返回 `Ok(删除条数)` |

记录以 `DeadLetterEntry` 返回（继承 `MessageEntry`）：`id`（DLQ stream 条目 id，是
重放与删除的定位符）、`queue`、`message`（原消息，含终态 `attempt`）、`enqueued_at`
（最后一次投递时间戳），外加 `dead_at`（进入 DLQ 的时刻，由条目 id 前缀的毫秒时间戳
派生，不占用存储）。

### 重放语义

`dlq_replay` 把一条 DLQ 记录以**全新消息**重新投递回原队列：

- 新 UUID、`attempt` 重置 `1`——重放获得完整的重试预算，适用于缺陷修复后重跑；
- 原始 payload 原样保留；
- **源记录保留**：重放不删除 DLQ 记录，它保留「这条消息曾被重放过」的痕迹；
- 同一条目可以重复重放，每次都产生一次新的执行——是否重放、重放几次由调用方判断；
- 目标队列已满时返回 `Err(QueueCapacityError)`（与 `submit` 一致）；条目不存在（含已被
  清理）时返回 `Err(DeadLetterEntryNotFoundError)`；入队降级时返回 `Err(BrokerError)`。

### 保留策略（自动清理）

**行为变更**：DLQ 记录不再无限保留。`dlq_retention`（`BinomicConfig` 与
`WorkerPolicy` 字段，默认 `7 * 86400.0` 即 7 天）控制保留时长：worker 每 60 秒
扫描一次，把进入 DLQ 超过保留时长的记录（stream 条目与 hash 记录成对）原子删除；
删除时刻最迟滞后「保留时长 + 一个扫描周期」。

- 设为 `None` 关闭自动清理，恢复「记录永久保留」的旧行为；
- 「进入 DLQ 的时刻」取自 DLQ stream 条目 id 前缀（Redis 服务端毫秒时间戳），
  清理不解析 payload；单次调用至多删除 1000 条，剩余由下个周期继续；
- 自动删除不可逆：尚未重放的记录到期后同样会被删除——需要长期保留的场景请把
  `dlq_retention` 设为 `None` 或更大的值。

死亡原因（执行超时 / 排队超龄 / 次数耗尽）不写入 DLQ 记录：`on_dead` 钩子在
消息进入 DLQ 时已实时告知原因（见下节），检查面展示的是发生了什么（任务、参数、
次数、时间）；该缺口的裁决记录见[技术债务](tech-debt.md)。

## 死信通知钩子（on_dead）

DLQ 不是终点的静默：任务可以用 `@task(..., on_dead=fn)` 声明一个**死信通知钩子**。
消息因上述三条路径进入 DLQ 后，Worker 会在 DLQ 写入完成之后调用一次 `fn`，把消息
上下文交给你：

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

钩子契约：

- 以 `fn(entry, reason, exc)` **位置参数**调用：`entry` 是消费侧包装 `MessageEntry`
  （队列、stream 条目 id、payload、投递时间戳俱全）；`reason` 是 `"timeout"` /
  `"expired"` / `"max_attempts"` 之一；`exc` 为触发异常——执行超时是 `TimeoutError`
  实例，耗尽次数是任务抛出的原始异常，超龄则是 `None`；
- **无返回值**：钩子是对既成事实的通知，不是控制流——返回值被忽略；重放等后续
  处置经上文的 DLQ 管理面进行；
- 同步、异步函数皆可；
- **永不影响投递语义**：钩子抛出的异常会被记录（warning）并忽略，消费循环照常；
  唯有取消（与退出信号）原样向上传播；
- **best-effort 解析**：钩子随任务声明注册，经同一条 `autodiscover` 链路到达
  Worker；消息对应的任务名未注册时钩子被跳过，DLQ 写入不受影响；
- **钩子必须快**：它运行在 `task_timeout` 之外、没有超时预算，阻塞不返回的钩子会占住一个
  并发槽。

类型别名 `OnDeadReason` 与 `OnDeadHook` 从 `binomic.task` 导出，可为钩子函数写注解。

## reclaim：宕机恢复

worker 进程死亡（崩溃或被强制终止）时，其 PEL 里的消息无人 ack。其它消费者每
`reclaim_interval` 跑一次 `XAUTOCLAIM`，把滞留超过 `min_idle_ms`（即 `task_timeout`
的毫秒数，下限 10 秒）的消息重投给自己。与失败重投不同，reclaim 的副本**重新写入时间戳**：
worker 死亡属于「投递丢失」而非「任务失败」，副本获得完整的新时限窗口——否则滞留
时间本身已超龄，回收产生的副本会在投递时立即因超龄进入 DLQ。`attempt` 照常 +1。

`XAUTOCLAIM` 之外，同一次脚本还会做一遍**消费者元数据清扫**：consumer 名带
hostname + Master pid 前缀（同主机与跨主机实例均不撞名），实例扩缩容会在消费组里留下已消失的 consumer；
**PEL 为空**且闲置超过 `gc_idle_ms`（由 policy 派生，下限为十个 `reclaim_interval`）
的会被清除。PEL 非空的 consumer 绝不动——`DELCONSUMER` 会销毁其未 ack 条目，让
那些消息永久滞留。

## 不重试、不进 DLQ 的两类

- 任务名未注册（`TaskNotFoundError`）：重投同样的 payload 不会改变结果，消息被
  `ack` 后丢弃；
- 任务被取消、或 worker 收到退出信号（`SystemExit` / `KeyboardInterrupt`）：异常
  原样上抛，消息**不 ack**，留在 PEL 里等下一次 `reclaim` 交给其它消费者。

payload 的完整性由 broker 层把守：`acquire` / `reclaim` 遇到读不出负载的条目直接
清理（`XACK` + `XDEL`），这类损坏不计入重投。

## Redis 高可用拓扑兼容性

`RedisBroker` 面向**单机直连**的 Redis。以下是对 Sentinel / Cluster 两种高可用
拓扑的兼容性验证结论（2026-10，实测于真实拓扑，验证资产见文末）。

### Sentinel：可用（连接由使用方建立）

数据面语义与单机完全等价：验证时已存在的 8 个 broker 脚本与消费者组语义在
Sentinel 解析出的主节点上全部实测通过（后加入的 `dlq_prune` 与既有脚本同为多 key
形态，未改变结论）。框架不内置 Sentinel 连接；使用方以 `redis-py` 的
`Sentinel` 解析主节点客户端后自行接入：

```python
from redis.asyncio import Redis
from redis.asyncio.sentinel import Sentinel

from binomic.broker import RedisBroker

sentinel = Sentinel([("127.0.0.1", 26380), ("127.0.0.1", 26381), ("127.0.0.1", 26382)])


class SentinelBroker(RedisBroker):
    """把 broker 接到 Sentinel 解析出的主节点上。"""

    def _ensure_client(self) -> Redis:
        if self._client is None:
            self._client = sentinel.master_for("mymaster", decode_responses=True)
        return self._client


broker = SentinelBroker(
    dsn="redis://localhost:6379/0", queues=["default"], namespace="binomic"
)
```

该写法依赖 `_ensure_client` 这一私有接缝（验证套件使用的正是同一接缝）：它
是记录在案的兼容路径，而非受支持的 API——框架升级时可能需要相应调整子类。

### Cluster：不支持

以下三条结构性冲突均在真实 3 主 3 从集群（Redis 7.4）上实测复现：

1. broker 脚本以**无 key 形态**（`keys=[]`）调用、key 名在脚本内由 ARGV 拼接，
   每次调用被路由到任意主节点；访问不在该节点的 key 即失败
   （`Script attempted to access a non local key ...`）。单 key 脚本也仅有
   约 1/3 的概率成功——非确定性行为本身就是不兼容。
2. 多数脚本单次触碰多个 key（stream、hash、DLQ 一对键、context）；这些 key
   没有 hash tag，在 Cluster 上散落于不同 slot。
3. `acquire` 一次读取多个队列的 `XREADGROUP` 被客户端直接拒绝
   （`XREADGROUP - all keys must map to the same key slot`）。

三条均无法在使用方侧绕过——把 key 收拢进 hash tag 属于框架层的 key 布局重
设计。需要 Cluster 时请改用单机或 Sentinel 部署，或等待框架支持。

### 验证资产

`assets/sentinel/` 与 `assets/cluster/` 以 Docker Compose 编排两套拓扑
（host 网络、端口避开默认值，见 `assets/README.md`）；`uv run pytest
test_integration/ha -m ha` 运行验证套件，环境未启动时整体 skip。
验证基线：Redis 7.4.11、redis-py 8.1.0。
