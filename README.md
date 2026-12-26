<div align="center">

# Binomic

基于 anyio 与 Redis Streams 的异步任务框架

[中文] **·** [English](README_en.md)

[![Tests](https://github.com/Ahsen17/binomic/actions/workflows/pytest.yml/badge.svg)](https://github.com/Ahsen17/binomic/actions/workflows/pytest.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.12+-blue.svg)](pyproject.toml)

</div>

---

## 简介

Binomic 是一个自定义异步任务框架：以装饰器声明任务，以 Redis Streams 投递消息，
由多进程 Worker 消费执行，客户端进程内的 Master 监督循环负责监督与故障回收。消息体采用
[msgspec](https://jcristharif.com/msgspec/) JSON 序列化，任务 ID 使用 UUIDv7。

## 特性

- **声明式任务**：`@task()` 装饰器，支持 `direct`（立即）、`cron`（cron 表达式）、
  `interval`（固定间隔）三种模式；`direct` 任务可通过 `result=True` 持久化返回值
- **Redis Streams 消息代理**：基于消费者组与 PEL 的可靠投递，支持通过
  `xautoclaim` 回收失联消费者的消息；客户端与管理面（`Binomic`、`DeadLetters`、
  `Results`）统一返回 `result.Result[..., BinomicError]`（`Ok` / `Err`）
- **失败重试与死信队列**：失败的消息按退避（1.5 秒起、逐次翻倍、封顶 30 秒）在
  `max_attempts`（默认 3）之内重投；超时、超龄与耗尽次数的消息进入死信队列（DLQ），
  可检查、可重放、按保留策略自动清理（默认 7 天），并支持 `on_dead` 死信通知钩子
- **多进程 Worker**：Master 以 multiprocessing 启动多个 Worker 子进程，并携
  presence 心跳持续监督
- **可观测性（可选）**：统一 structlog 日志；安装 `binomic[otel]` 后可产生
  跨进程关联的 traces 与执行耗时、投递滞留、队列深度等 metrics，由
  `BinomicConfig.otel_enabled` 开启，SDK 与导出归调用方，详见
  [可观测性指南](docs/guide/observability.md)
- **类型安全**：全量 mypy strict 与 ruff 检查，任务注册表基于泛型 `TaskSpec[P, T]`
- **Litestar 集成**：内置 `BinomicPlugin`，将 Binomic 客户端注入 Litestar 依赖

## 安装

```bash
# uv
uv add binomic

# pip
pip install binomic
```

要求 Python ≥ 3.12，Redis ≥ 7.x。

## 快速上手

### 1. 声明任务

在应用包内的 `tasks.py` 模块中用装饰器声明任务（Worker 通过
`autodiscover` 自动发现所有 `tasks.py` 模块）：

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


@task("default", mode="cron", cron="*/5 * * * *")  # 每 5 分钟执行
def periodic() -> None: ...


@task("default", mode="interval", interval=30)  # 每 30 秒执行
def poll() -> None: ...
```

第一个位置参数是队列名（需与 `queues` 配置对应），任务以函数名原样注册（区分大小写）；
`cron` 与 `interval` 模式的函数不能带参数。任务还可以用 `on_dead=fn` 声明死信通知
钩子：消息因超时、超龄或耗尽 `max_attempts` 进入 DLQ 后，`fn(entry, reason, exc)`
会被调用一次（无返回值，钩子异常会被记录并忽略），详见
[可靠性指南](docs/guide/reliability.md)。

### 2. 启动并投递

```python
from binomic.client import Binomic, BinomicConfig, BinomicFactory
from binomic.broker import Message

factory = BinomicFactory(
    broker_dsn="redis://localhost:6379/0",
    module_name="myapp",
    config=BinomicConfig(queues=["default"], workers=2, concurrency=5),
)

binomic: Binomic = factory.create()

# 进入上下文后启动 Master（创建 worker 子进程）并提供提交入口；
# 构造时已自动发现 myapp 包内所有 tasks.py 模块并注册任务
async with binomic:
    entry = (await binomic.submit(Message(task="add", args=[1, 2]))).unwrap()
    results = (await binomic.results("default")).unwrap()
    total = (await results.wait(entry.message.id)).unwrap()
```

消息进哪条 Stream 由任务声明里的队列决定（消息上不指定队列）；`enqueued_at` 由客户端进程内的
broker 在 enqueue 时写入时间戳（不是 `Message` 上的字段），无需手工赋值。`submit`
只支持 `direct` 模式并返回 `Result[MessageEntry, BinomicError]`（内部失败降级、队列满等
均封装为 `Err(...)`）：`cron` 与 `interval` 任务在客户端启动时自动注册，
对其调用 `submit` 返回 `Err(ValidationError)`（所有框架异常均派生自 `BinomicError`）。对于声明了 `result=True` 的 `direct` 任务，Worker 会在完成时以 `msgspec.json` 写入 `Outcome`（由 `BinomicConfig.result_ttl` 控制保留时间，默认 600 秒），并通过 `Binomic.results(queue)` 提供的 `Results` 句柄按 `message.id` 进行 `read` / `wait` / `delete` / `clear`。`module_name` 支持传入单个包名或互不重叠的多包名序列；Redis key 前缀与消费者组名（`namespace`）为内部固定常量（`"binomic"`），客户端与 Worker 自动共用同一命名空间，它不是用户面参数。Worker 的调节旋钮同样是 `BinomicConfig` 字段：
`task_timeout` / `read_count` / `poll_interval` / `heartbeat_interval` /
`reclaim_interval`，语义见[可靠性指南](docs/guide/reliability.md)；投递侧容量上限
`capacity`（所有队列未确认总数的统一上限，默认 `None` 不限流）也是它的字段，见同一
指南；可观测性开关
`otel_enabled` 与子进程初始化钩子 `worker_init` 同样是它的字段，见
[可观测性指南](docs/guide/observability.md)。

### 3. Litestar 应用中集成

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

处理器内通过 `binomic` 参数注入 `Binomic` 客户端；`BinomicPlugin` 亦支持可选参数 `module_name`（默认回退使用 `app_name`）以加载多包任务。

## 架构

```mermaid
flowchart TD
    P[生产者<br>Binomic 客户端] -->|submit：direct| B[RedisBroker<br>Redis Streams]
    P -.->|启动时注册：cron / interval| S
    S -->|到期投递| B
    B -->|consumer group / PEL| W1[Worker 0<br>子进程]
    B -->|consumer group / PEL| W2[Worker 1<br>子进程]
    W1 -.->|失败：退避后重投<br>超时 / 超龄 / 耗尽：进 DLQ| B
    M[Master<br>监督循环] -->|判定失联则重启| W1
    M -->|判定失联则重启| W2
    W1 -.->|presence 心跳：IPC| M
    W2 -.->|presence 心跳：IPC| M
```

- **Producer**：`Binomic.submit` 经 `BrokerFactory` 按 broker DSN 协议创建代理并
  `enqueue` 消息；`cron` 与 `interval` 任务不经 `submit`，而在客户端启动时注册为
  周期作业。
- **Scheduler**：`TaskScheduler` 为 `cron` / `interval` 两种周期模式创建对应的
  触发器，到期后走与 `direct` 相同的入队路径。每个 Worker 自己也持有一个
  `TaskScheduler`，承担失败重投的退避延时。
- **Broker**：`RedisBroker` 将消息写入 Redis Streams：每队列 `:stream`（条目只存
  消息 id）+ `:hash`（完整包装），开启遥测时另有 `:context`（trace 上下文，按消息 id
  存放，ack/dead 时清理）；DLQ 是 `:dlq:stream` + `:dlq:hash`。失联消费者的 PEL
  消息由 `reclaim`（`xautoclaim`）回收重投，重投时 `attempt + 1` 并重新写入时间戳；
  失败重投则保留原 `enqueued_at`——`task_timeout` 是投递总时限。
- **Master / Worker**：Master 监督循环运行在客户端进程内，以 multiprocessing 创建
  Worker 子进程并监督其存活。
  心跳走**进程间 IPC**（每个 worker 一个共享 `multiprocessing.Value`，由 Master 创建、
  随子进程构造传入），不经 Redis —— 因此 `is_alive()` 之外还能识别「进程存活但心跳停滞」；
  Master 按 `heartbeat_interval` 的倍数轮询心跳，判定失联即终止并重建同名 worker。
  Worker 在进程内通过 `anyio` 以配置并发执行任务。任务成功后 `ack`；失败则**退避后**
  在 `max_attempts` 之内重投，超时、超龄与耗尽次数的消息进死信队列（DLQ）；任务被取消
  时**不 ack**，消息留给 `reclaim`。

## 路线图

以下是当前已知缺口与迭代规划，按优先级排列，勾选即完成；已落地的能力以
[CHANGELOG.md](CHANGELOG.md) 为准。

- [x] **P0 · 进程监督 OTel 化** —— Master 监督面已接入 `binomic[otel]`：
  `binomic.worker.heartbeat.age` gauge 与 `binomic.worker.restarts` counter
  （带 `binomic.worker.reason` 属性）由客户端进程内的监督循环发射，告警与审计
  两用；正常停机不计入重启
- [x] **P0 · 延时任务模式** —— 已裁决：**移除**。任务模式收敛为 `direct` /
  `cron` / `interval`；需要延后执行时在任务函数内等待，或使用公开的
  `TaskScheduler.delay()` 排程（进程内、非持久，边界见
  [调度文档](docs/guide/scheduling.md)）
- [x] **P0 · 存储有界** —— ack/dead/reclaim 对终态条目做 `XDEL` 清理；radix 树节点在
  整节点删空后即释放，主队列实为滑动窗口、不随历史增长（已实测验证）。DLQ 的保留
  策略已随运维工具链落地（`dlq_retention`，默认 7 天，可关闭）
- [x] **P1 · DLQ 运维工具链** —— 回放、检查与保留策略的标准化管理面：
  `await client.dead_letters(queue)` 返回绑定队列的 `DeadLetters` 操作句柄
  （depth / list / read / replay / prune，自定义 broker 经 `BrokerDeadLetterCapability`
  探测）；重放以全新消息回原队列（新 UUID、`attempt` 重置 1、源记录保留）；
  保留策略 `dlq_retention`（默认 7 天、`None` 关闭）由 worker 周期清理超期记录
  （自动清理为默认机制，句柄的 `prune(retention)` 是同一原语的显式触发口径）。
  **行为变更**：DLQ 由「有意不自动清理」改为默认 7 天自动清理。详见可靠性指南
- [x] **P1 · 配置开放** —— `task_timeout` / `heartbeat_interval` /
  `reclaim_interval` / `read_count` / `poll_interval` 已提升为 `BinomicConfig` 字段，
  进 context 时映射进 `WorkerPolicy`
- [x] **P1 · 死信队列** —— 超时、超龄与超出 `max_attempts` 的消息进入 DLQ
  （`{namespace}:{queue}:dlq:stream` + `:dlq:hash`），可检查、可重放
- [ ] **P2 · 大规模稳定性验证** —— 多实例、Redis 抖动与网络分区下的长稳测试
- [x] **P2 · Redis HA 兼容验证** —— 验证时已存在的 8 个 broker 脚本（6 操作 +
  observe/context）与 consumer group 语义的兼容性验证（后加入的 `dlq_prune` 形态
  相同）：Sentinel 可用（数据面语义与单机等价，
  连接由使用方建立），Cluster 结构性不支持（`keys=[]` 随机路由、单脚本多 key
  跨 slot、多队列 `XREADGROUP` 被客户端拒绝）。验证资产在 `assets/` 与
  `test_integration/ha/`（`pytest -m ha`），结论详见可靠性指南；其后新增的
  `dlq_prune` 脚本同构（单脚本多 key），Cluster 约束不变
- [x] **P2 · 投递侧容量上限** —— `BinomicConfig.capacity` 为所有队列的未确认总数
  （stream 长度）设置统一上限，达到上限的新提交立即拒绝：`direct` 路径抛
  `QueueCapacityError`，调度路径记录日志与拒绝计数后放弃本轮；检查与入队同脚本
  原子完成，retry/reclaim 前后深度不变、不占额度。详见可靠性指南
- [x] **P2 · 投递侧速率上限** —— 裁决不做：投递速率与 `capacity`（存量上限）、
  `concurrency`（执行并发度）两维正交，缺口真实但无场景驱动，控制面不引入
  速率维；决策记录见[技术债务](docs/guide/tech-debt.md)
- [x] **P2 · 多实例** —— consumer 名带 hostname + Master pid 前缀（同主机与跨主机
  实例均不撞名）+ reclaim 顺带清扫空 PEL 的已消失 consumer，支持同一 Redis 库上并存多个
  客户端实例
- [x] **P2 · 可观测性** —— 统一 structlog 日志（提交、执行、重试/DLQ、监督与
  生命周期）；可选 `binomic[otel]` 提供 traces 与 metrics：producer/consumer span
  跨进程关联，执行耗时、投递滞留、阶段计数、队列深度与在途任务等指标，由
  `BinomicConfig.otel_enabled` 开启。SDK 装配与导出归调用方；自定义 broker 不实现
  `BrokerTelemetryCapability` 时自动降级为 root span/无队列 gauge

## 开发

```bash
make install    # 初始化虚拟环境并安装依赖
make check      # lint + 类型检查 + 全部测试
make coverage   # 覆盖率报告（fail_under = 80）
make changelog  # 由 git-cliff 再生成 CHANGELOG.md
```

提交信息遵循 [Conventional Commits](https://www.conventionalcommits.org/zh-hans/)，
详见 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 变更日志

[CHANGELOG.md](CHANGELOG.md) 由 [git-cliff](https://git-cliff.org) 从提交历史生成，
禁止手动编辑。

## 许可证

[MIT](LICENSE)
