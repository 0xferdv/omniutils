<h1 align="center">omniutils</h1>

<p align="center">用于服务基础设施的 Python 工具库</p>

<p align="center">
  <img alt="Python 3.12+" src="https://img.shields.io/badge/python-3.12%2B-blue">
  <img alt="运行时依赖：无" src="https://img.shields.io/badge/runtime%20deps-none-brightgreen">
  <img alt="mypy：严格模式" src="https://img.shields.io/badge/mypy-strict-blue">
  <img alt="平台" src="https://img.shields.io/badge/platform-Windows%20%7C%20Linux%20%7C%20macOS-lightgrey">
  <a href="https://github.com/0xferdv/omniutils"><img alt="GitHub" src="https://img.shields.io/badge/github-0xferdv%2Fomniutils-181717?logo=github"></a>
</p>

<p align="center"><strong>简体中文</strong> · <a href="README.md">English</a></p>

omniutils 提供可复用模块，覆盖枚举、单例、装饰器、缓存、调度、配置、文件写入、
可观测性和客户端连接。核心包仅使用 Python 标准库。HTTP、Redis、RabbitMQ、MySQL、
PostgreSQL 和 SQLite 驱动属于可选扩展。

同步和异步 API 遵循相同的重试、超时、取消、资源限制和关停规则。客户端适配器将
驱动特有的行为封装在统一的错误和指标层之后。

## 功能

- **标准库核心**：枚举、单例、装饰器、性能分析、本地缓存、舱壁隔离、调度器、指标、配置、
  原子文件写入和测试辅助工具。
- **可选客户端**：HTTP、Redis、RabbitMQ、MySQL、PostgreSQL 和 SQLite，均提供同步和
  异步实现。
- **有界资源**：连接池、队列、缓存、等待者和指标序列均有明确上限。
- **生命周期处理**：命名客户端注册表、启动请求合并、可安全取消的清理和有界关停。
- **可观测性**：请求计数器、错误计数器、延迟直方图和 Prometheus 输出。
- **日志安全**：在日志边界对 URL 凭据进行脱敏，并转义控制字符。

## 快速开始

### 环境要求

| 项目 | 要求 |
| :---: | :---: |
| Python | 3.12 或更高版本 |
| 包管理器 | 推荐使用 `uv` |
| 驱动 | 仅安装所需扩展 |

CI 在 Python 3.12、3.13 和 3.14 上运行。

### 安装

```bash
uv add omniutils-core

# Optional integrations
uv add "omniutils-core[http]"
uv add "omniutils-core[redis]"
uv add "omniutils-core[mysql]"
uv add "omniutils-core[postgres]"
uv add "omniutils-core[sqlite]"
uv add "omniutils-core[rabbitmq]"

# All client drivers
uv add "omniutils-core[client]"
```

本地开发时，`uv sync` 会安装开发依赖组。

### 最小示例

此示例仅使用核心包。

```python
from omniutils.enums import BaseStrEnum
from omniutils.singleton import Singleton


class Env(BaseStrEnum):
    DEV = "dev", "Development", "Local development"
    PROD = "prod", "Production", "Production environment"


class Config(Singleton):
    def __init__(self, env: Env = Env.DEV) -> None:
        self.env = env


config = Config(Env.PROD)
assert Config() is config
assert Env.of("prod") is Env.PROD
assert Env.PROD.label == "Production environment"
```

### HTTP 客户端

```bash
uv add "omniutils-core[http]"
```

```python
from omniutils.client import HttpxClient, HttpxMeta

client = HttpxClient.open(
    HttpxMeta(base_url="https://httpbin.org", timeout=5),
    name="api",
)
try:
    response = client.get("/get", params={"q": "omniutils"})
    print(response.json()["args"])
finally:
    HttpxClient.close_named("api")
```

## 使用指南

### 枚举

`BaseStrEnum` 和 `BaseIntEnum` 扩展了 `Enum`，增加标签、描述和查找辅助方法。

```python
from omniutils.enums import BaseIntEnum, BaseStrEnum


class Status(BaseStrEnum):
    ACTIVE = "active", "Active", "Account is active"
    BANNED = "banned", "Banned", "Account is suspended"


class Code(BaseIntEnum):
    OK = 0, "Success"
    FAIL = 1, "Failure"
```

| API | 用途 |
| :---: | :---: |
| `of(value, default=None)` | 按值查找 |
| `of_name(name, default=None)` | 按成员名称查找 |
| `fetch_member(name)` / `from_val(value)` | 返回成员或 `None` |
| `from_name_to_val(name)` | 将成员名称转换为对应值 |
| `is_valid(value)` | 检查值是否属于该枚举 |
| `values()` / `names()` | 返回所有值或名称 |
| `to_maps()` / `to_desc_map()` | 构建值到标签或值到描述的映射 |
| `to_choices(with_label=True)` | 构建表单选项 |
| `label` | 依次使用 `desc`、`phrase`、`name` |

查找辅助方法在值缺失或不可哈希时返回默认值。`__str__` 返回枚举值，
`__format__` 保留底层 `str` 或 `int` 的格式化行为。

### 单例

`SingletonMeta` 提供线程安全的构造过程。`Singleton` 额外支持 pickle 和 copy。

```python
from omniutils.singleton import Singleton, SingletonMeta


class Service(metaclass=SingletonMeta):
    def __init__(self, name: str = "default") -> None:
        self.name = name


first = Service("first")
second = Service("second")
assert first is second

Service.get_instance()
Service.has_instance()
Service.reset_instance()
SingletonMeta.clear_all()
SingletonMeta.shutdown_all()
```

首次构造的结果生效。后续构造参数会被忽略，并记录为警告。
`reset_instance()` 和 `clear_all()` 用于测试和受控的重新配置。

异步初始化时，定义 `__ainit__` 并使用 `aget()`：

```python
class Api(metaclass=SingletonMeta):
    async def __ainit__(self, base_url: str) -> None:
        self.base_url = base_url


async def main() -> None:
    api = await Api.aget("https://example.com")
```

- 并发的 `aget()` 调用共享同一个初始化任务。
- 取消其中一个等待者不会取消共享任务。
- 只有初始化成功后才会发布实例。
- 实例尚不存在时，带有 `__ainit__` 的类不能同步构造。
- 异步初始化绑定到启动它的事件循环。

构造过程由全局可重入锁串行化。如果启动的线程必须构造另一个单例，不要在 `__init__`
中启动该线程并等待其结束。fork 出的子进程会替换继承的锁和未完成的
异步任务，但保留现有实例；关停时会跳过继承的实例，因为它们的套接字和连接池
与父进程共享。

### 装饰器

`omniutils.wraps` 提供同步和异步装饰器。`logger` 参数接受标准
`logging.Logger` 对象，或具有 `debug`、`info`、`warning` 和 `error` 方法的对象。

| 装饰器 | 用途 |
| :---: | :---: |
| `catcher` / `aio_catcher` | 捕获并记录异常，可选择返回兜底值或重新抛出 |
| `runtime` / `aio_runtime` | 记录耗时，包括异常路径 |
| `retry` / `aio_retry` | 使用指数退避和抖动重试 |
| `timeout` / `aio_timeout` | 限制等待时间；异步版本会取消任务 |
| `memoize` / `aio_memoize` | 使用 LRU、TTL 或自定义键缓存结果 |
| `rate_limit` / `aio_rate_limit` | 进程内令牌桶限流 |
| `deprecated` | 发出 `DeprecationWarning`，包含替代方案和移除信息 |
| `is_await_fun` | 检测协程函数、partial 和异步 `__call__` 对象 |
| `with_meta` | 使用指定元类创建类 |

```python
from omniutils.wraps import aio_retry, memoize, rate_limit, retry


@retry(3, delay=0.5, backoff=2, jitter=0.2)
@memoize(ttl=60)
def load_config(path: str) -> dict:
    ...


@aio_retry(3, delay=0.2)
@rate_limit(100, 1.0)
async def fetch(url: str) -> bytes:
    ...
```

重要限制：

- 参数无效或不支持同步/异步组合时，会在应用装饰器时失败。
- 同步 `timeout` 无法停止正在运行的线程。默认情况下，每个装饰器最多允许 32 个并发调用；
  `max_workers=` 可修改此上限，执行器满载时会抛出 `RuntimeError`。
  工作线程继承 `contextvars`。需要取消任务时请使用 `aio_timeout`。
- `memoize` 不会复制缓存值，也不会合并并发的异步调用。修改配置或函数行为后，
  请清空缓存。
- `rate_limit` 仅在进程内生效。跨实例共享配额时请使用 Redis 限流器。
- `wraps.singleton` 已弃用；请使用 `omniutils.singleton`。

### 性能分析

```python
from omniutils.profiler import analyze_profile, profiled, profiling


@profiled(output_dir="profiles", report=True)
def build_source() -> None:
    ...


with profiling(output_dir="profiles", name="review", report=True) as session:
    run_review()

print(session.result.report_text)
print(analyze_profile(session.result.prof_path))
```

性能分析器会为 `pstats` 写入 `.prof` 文件，并生成文本报告。只有在首次访问性能分析
API 时，才会加载 `cProfile`。

`cProfile` 记录启用它的线程。在异步代码中，性能分析期间，同一事件循环线程上运行的
其他任务也会被记录。不支持在同一线程上嵌套调用 `profiling()`；生成器函数应在其消费
循环外包裹，而不是直接装饰。

## 客户端层

客户端类从 `omniutils.client` 导出。导入核心包不会导入第三方驱动。运行时错误继承自
`ClientError`；配置错误还继承自 `ValueError`。

### 注册表

```python
from omniutils.client import HttpxAsyncClient, HttpxClient, HttpxMeta

meta = HttpxMeta(base_url="https://api.example.com", timeout=5)
client = HttpxClient.open(meta, name="api")
assert HttpxClient.lookup("api") is client
HttpxClient.close_named("api")


async def open_api() -> None:
    async_client = await HttpxAsyncClient.open(meta, name="api-async")
    try:
        await async_client.get("/users")
    finally:
        await HttpxAsyncClient.aclose_named("api-async")
```

- 名称和配置相同时返回同一实例。配置冲突时抛出 `ClientConfigError`。
- 并发的异步 `open()` 调用共享同一个启动任务。实例绑定到其事件循环。
- 名称正在关闭时，拒绝注册和查询。并发的关闭调用等待同一个关闭任务。
- 同步健康检查支持每个客户端各自的超时，并复用正在进行的探测。
- 同步关闭操作支持超时。超时后，关闭操作会在后台继续，并保持该名称被占用，
  直到关闭完成。
- `abandon_named()` 和 `abandon_all()` 用于释放关闭操作仍处于卡住状态的名称。
- `use_registry_state()` 可为测试或独立应用组件隔离注册表状态。

### HTTP

```python
response = client.get("/users", params={"page": 1})
response = client.post("/users", json={"name": "example"}, retry=True)

with client.stream("GET", "/export") as response:
    for chunk in response.iter_bytes():
        ...
```

- 幂等方法默认启用重试。POST 和 PATCH 需要显式设置 `retry=True`。
- 非 2xx 和非 3xx 响应会抛出 `ClientResponseError`；5xx 响应会抛出
  `ClientServerError`。设置 `HttpxMeta(raise_for_status=False)` 可禁用此行为。
- 流式错误响应会保留有界的响应体前缀，供诊断使用。
- 无法重放的请求体（例如文件对象和异步迭代器）会禁用自动重试。
- 构造时会验证默认请求头是否符合 HTTP 令牌语法，以及其值是否为 ASCII。
- 日志和异常中的 URL 不包含凭据和查询字符串。

### SQL

```python
from omniutils.client import SqlClient, SqlMeta

sql = SqlClient.open(SqlMeta(driver="sqlite", database="app.db", max_size=4))
try:
    sql.execute("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT)")
    with sql.transaction() as tx:
        tx.execute("INSERT INTO t (v) VALUES (?)", ("a",))
        count = tx.fetch_value("SELECT COUNT(*) FROM t")
    rows = sql.fetch_all("SELECT * FROM t", as_dict=False)
finally:
    SqlClient.close_all()
```

| 驱动 | 占位符 | 异步驱动 |
| :---: | :---: | :---: |
| MySQL | `%s` | aiomysql |
| PostgreSQL | `%s` | psycopg |
| SQLite | `?` | aiosqlite |

- 查询使用参数化方式；库不会拼接 SQL。
- 连接池耗尽时抛出 `ClientPoolExhaustedError`。异步 MySQL 在建立连接时使用
  `connect_timeout`，在等待空闲连接时使用 `pool_timeout`。
- 多连接池使用 SQLite `file:` 内存 URI 时，必须包含 `cache=shared`。
  配置时会拒绝私有内存数据库。
- 异步关闭操作共享同一个关闭任务，并可重试。关闭期间会设置 `closing=True`，
  并拒绝业务操作。
- 回滚失败或中断时，会丢弃该连接并记录一次熔断失败。
- PostgreSQL SQLSTATE `57014`（包括 `statement_timeout`）会映射为
  `ClientTimeoutError`。
- 事务句柄属于当前线程或任务。事务内请使用 `tx.*`。
- 在 Windows 上，psycopg 异步连接要求使用 selector 事件循环。

### Redis

```python
from omniutils.client import RdsClient, RdsMeta

rds = RdsClient.open(RdsMeta(host="127.0.0.1", port=6379, db=0, password=""))
rds.set("key", "value", expire=60)
rds.set_json("object", {"a": 1})
rds.incr("counter")
```

- 读取默认重试。除非设置 `RdsMeta.retry_writes=True` 或传入 `retry=True`，
  否则写入不重试，因为 `INCR` 和 `LPUSH` 等命令不是幂等操作。
- 在应用配置的键前缀之前，会验证键和值。
- `RedisStore` 和 `AsyncRedisStore` 要求 `decode_responses=False`，
  以便缓存值可以包含任意字节。
- 关闭时会拒绝新操作。与关闭操作重叠的在途命令会变为不可重试的
  `ClientStateError`。

### RabbitMQ

```python
from omniutils.client import RmqClient, RmqMeta

rmq = RmqClient.open(RmqMeta(host="127.0.0.1", user="guest", password="guest"))
rmq.declare_queue("jobs", durable=True)
rmq.publish(b"payload", routing_key="jobs")
```

- 由于 pika 不是线程安全的，同步客户端为每个线程保留一个连接和一个通道。
- 发布使用发布确认（publisher confirms）。设置 `mandatory=True` 时，无法路由的消息会按错误处理。
- 异步连接、通道设置、声明、发布确认和消费者注册均受 `connection_timeout` 限制。
- 异步消费者会预生成标签，以便安全取消注册。
- 异步客户端中，同步处理函数在线程池中运行。取消无法停止线程，因此消息确认会等待
  处理函数完成，避免并发重复处理。
- 队列、交换器和路由键名称会拒绝控制字符以及超过 255 个 UTF-8 字节的值。

### 错误与指标

| 错误 | 含义 |
| :---: | :---: |
| `ClientConfigError` | 配置无效或命名客户端配置冲突 |
| `ClientConnectionError` | 连接失败或已断开 |
| `ClientTimeoutError` | 请求、探测或驱动操作超时 |
| `ClientPoolExhaustedError` | 本地连接池或容量耗尽；不会重试 |
| `ClientCircuitOpenError` | 熔断器已打开；调用被拒绝 |
| `ClientResponseError` / `ClientServerError` | HTTP 4xx / 5xx 响应 |
| `ClientStateError` | 客户端已关闭、正在关闭，或跨事件循环/进程复用 |
| `ClientOperationError` | 其他后端错误 |

```python
from omniutils.client import StatsObserver

observer = StatsObserver()
client.set_observer(observer)

try:
    client.get("/users")
except ClientError:
    ...

print(observer.prometheus_lines())
```

`StatsObserver` 记录事件计数、错误和延迟直方图。序列基数由 `max_series` 限制；
超出的序列会计入 `dropped` 和 `series_dropped_total`。取消的调用会与后端失败
分开记录，且不计入延迟百分位数。

### 安全边界

- 记录的驱动错误会对 URL 凭据和查询字符串脱敏，并转义控制字符。
- 配置字段会拒绝控制字符。HTTP 请求头还会拒绝 CR 和 LF。
- SQL 参数和 Redis 键由调用方提供；库不会构建 SQL，也不会在配置的前缀之外重写键。
- fork 出的客户端进程会丢弃继承的连接，而不会发送可能影响父进程的关闭帧。

## 工具箱

### 分层缓存

```python
from omniutils.cache import TieredCache
from omniutils.client.rds import RedisStore
from omniutils.infra import TTLCache

cache = TieredCache(
    local=TTLCache(maxsize=10_000, ttl=60),
    remote=RedisStore(redis_client),
    local_ttl=30,
    remote_ttl=300,
)
value = cache.get_or_load("user:1", lambda key: load_user_bytes(key))
```

- 读取依次检查 L1、L2 和加载器。命中 L2 时会填充 L1。
- 同一键的并发加载只执行一次加载函数。`max_inflight` 限制总加载数，
  `load_timeout` 限制等待时间。
- `invalidate()` 会使代次计数器递增。跨越失效操作的加载结果可能返回给当前调用方，
  但不会写回任一缓存层。
- 远程调用失败时默认降级，并增加计数器。设置 `on_remote_error="raise"` 可改为抛出错误。
- 除非设置 `cache_none=True`，否则不会缓存 `None`。
- 对应的异步实现是 `AsyncTieredCache` 和 `AsyncRedisStore`。

### 舱壁隔离

```python
from omniutils.infra import Bulkhead

bulkhead = Bulkhead(8, max_waiters=16, wait_timeout=0.2)
with bulkhead.acquire():
    call_downstream()
```

`Bulkhead` 限制并发调用数和等待中的调用方。`max_waiters=0` 或 `wait_timeout=0`
会禁用等待。可通过 `stats()` 获取拒绝数、超时数和当前并发数。
`AsyncBulkhead` 为异步代码提供相同行为。

### 分布式限流器

```python
from omniutils.client.rds import RedisDistributedLimiter

limiter = RedisDistributedLimiter(
    redis_client,
    capacity=100,
    refill_rate=10,
    fail_open=True,
)
wait = limiter.try_acquire("tenant:42")
```

`try_acquire()` 在调用可继续时返回 `0`，否则返回需要等待的秒数（正数）。
默认的 `fail_open` 策略允许在 Redis 不可用时继续调用，并记录警告和计数器。
配置错误、命令错误和脚本错误仍会抛出。所有实例必须使用相同的容量、补充速率、
命名空间和同步时钟。

### 调度器

```python
from omniutils.scheduler import Cron, Interval, Scheduler

scheduler = Scheduler(max_workers=4, overlap="queue").start()
scheduler.add("flush", Interval(30), flush_metrics)
scheduler.add("nightly", Cron("0 3 * * *", timezone="Asia/Shanghai"), rebuild_index)
try:
    ...
finally:
    scheduler.stop(timeout=10)
```

- `Interval` 和 `Delay` 使用单调时钟。`Cron` 使用墙钟时间，支持五个字段和
  `zoneinfo` 时区。
- `overlap="queue"` 允许待执行的运行排队，`"skip"` 丢弃重叠的运行，
  `"replace"` 取消上一次运行。要可靠替换正在运行的任务，需要使用 `AsyncScheduler`。
- 一次性任务 `Delay` 在队列已满时会短暂延迟后重试。
- 任务异常会被计数并传给 `on_error`，不会停止调度器。
- `stop()` 拒绝新任务，并在超时范围内等待在途任务。它不会强制终止线程或任务。
- 异步调度计算在工作线程中运行。`add()` 中的第一次计算仍是同步的。

### 指标

```python
from omniutils.metrics import render_observer

text = render_observer(observer)
```

渲染器输出 `omniutils_client_requests_total`、`omniutils_client_errors_total`、
`omniutils_client_duration_seconds` 和 `omniutils_client_series_dropped_total`。
输出按指标和标签排序。无效控制字符、保留标签覆盖和数值重复的直方图桶会被拒绝。

### 消息可靠性

```python
from omniutils.client.rmq import IdempotentHandler, MemorySeenStore, RetryTopology

seen = MemorySeenStore()
handler = IdempotentHandler(
    business_handler,
    key=lambda message: message.headers.get("message-id"),
    store=seen,
    ttl=3600,
)
rmq.consume("jobs", handler)

topology = RetryTopology(rmq, queue="jobs", max_retries=5)
topology.declare()
```

- 投递语义是至少一次，并带有去重窗口，而不是恰好一次。
- 处理函数失败时，会释放自己的去重标记，使重新投递的消息可以再次处理。
- 如果 `add_once()` 本身失败，则不会移除标记，因为写入结果不确定。
- `RedisSeenStore` 使用所有权令牌和原子比较并删除脚本。延迟执行的清理不会删除
  更新的标记。`MemorySeenStore` 在进程内使用相同的所有权规则。
- `RetryTopology` 声明主队列、TTL/DLX 重试队列和死信队列。重新发布时会保留
  消息属性。

### 配置

```python
from dataclasses import dataclass

from omniutils.config import ConfigBase, load_config, mask_secret


@dataclass(frozen=True)
class Settings(ConfigBase):
    host: str = "127.0.0.1"
    port: int = 6379
    password: str = ""


settings = load_config(Settings, env_prefix="APP_", toml_path="config.toml")
print(mask_secret(settings.password))
```

优先级依次为 dataclass 默认值、TOML、环境变量。只绑定 dataclass 的顶层字段。
环境变量使用配置的前缀加上大写的字段名。

除非提供 `env_prefix` 或显式的 `environ` 映射，否则忽略进程环境。
转换和验证错误不会在异常链中保留原始输入，`mask_secret()` 也不会泄露值或其长度。

### 原子文件写入

```python
from omniutils.files import atomic_write_text

atomic_write_text("state.json", payload, fsync=True, create_parents=True)
```

`atomic_write_text()` 在目标目录写入临时文件，然后使用 `os.replace()` 替换目标文件。
默认模式为 `0o600`；Windows 仅支持 POSIX 权限模型的一部分。该函数拒绝 Windows
保留名称、符号链接和重解析点。`fsync=True` 会提高持久性，也会增加开销。
不支持跨文件系统移动。

### HTTP 辅助工具

```python
from omniutils.client.httpx import (
    idempotency_key_header,
    paginate,
    verify_webhook_signature,
)

for user in paginate(fetch_users, max_pages=50):
    ...

headers = idempotency_key_header()
valid = verify_webhook_signature(secret, raw_body, signature)
```

`paginate()` 逐项生成结果；如果游标停止前进或超过页数上限，会抛出 `PaginationError`。
Webhook 验证使用 `hmac.compare_digest`，并要求提供原始请求体。
未提供键时，`idempotency_key_header()` 会生成 UUID4。

### 测试辅助工具

```python
from omniutils.testing import FakeClock, FaultInjector, RetryHarness

clock = FakeClock()
injector = FaultInjector(2, lambda: TimeoutError("temporary"))
```

`FakeClock` 无需真实睡眠即可控制单调时钟和墙钟时间时间。`FaultInjector` 会让固定数量的
调用失败，然后恢复正常。`RetryHarness` 和 `no_sleep_policy()` 会记录退避而不等待。

## 性能

```bash
uv run python benchmarks/client_bench.py --iterations 100000
```

基准测试仅覆盖 CPU 路径：单例访问、缓存命中、限流、观测事件和纯文本转义。
它不需要网络访问。

此前在 Windows 10、Python 3.12.10 上的测量结果：

| 路径 | 优化前 | 优化后 |
| :---: | :---: | :---: |
| 单例访问 | 286.5 ns | 202.1 ns |
| 不带 kwargs 的 `memoize` 命中 | 1073.8 ns | 773.4 ns |
| 纯文本日志转义 | 2218.7 ns | 180.8 ns |

这些数字仅供参考，不作为 CI 门禁。共享开发机会引入噪声。在将结果用于容量规划之前，
请在目标机器上重新运行基准测试。

## 架构

```text
utils  <-  infra  <-  client
             ^
cache / scheduler / metrics / config / files / testing
```

- `utils` 包含纯函数和协议，不导入更高层。
- `infra` 包含进程内基础组件，例如 TTL 缓存、令牌桶、舱壁隔离和分布式限流器协议。
- `client` 组合驱动、连接池、注册表、重试、熔断器和指标。
- 顶层工具仅依赖标准库、`utils` 和 `infra`。Redis 缓存支持由 `client.rds` 提供，
  因此 `cache` 不导入 `client`。

| 路径 | 内容 |
| :---: | :---: |
| `src/omniutils/enums.py` | 字符串和整数枚举基类 |
| `src/omniutils/singleton.py` | 单例元类、基类和 fork 处理 |
| `src/omniutils/wraps/` | 同步和异步装饰器 |
| `src/omniutils/profiler/` | cProfile 会话和报告 |
| `src/omniutils/utils/` | 验证、可调用对象检查和日志安全 |
| `src/omniutils/infra/` | 本地缓存、限流、舱壁隔离和限流器协议 |
| `src/omniutils/cache/` | 分层缓存和加载请求合并 |
| `src/omniutils/scheduler/` | 调度表达式和同步/异步调度器 |
| `src/omniutils/client/registry/` | 命名客户端生命周期管理 |
| `src/omniutils/client/httpx/` | HTTP 客户端和辅助工具 |
| `src/omniutils/client/sql/` | MySQL、PostgreSQL 和 SQLite 客户端 |
| `src/omniutils/client/rds/` | Redis 客户端、缓存、限流器和去重 |
| `src/omniutils/client/rmq/` | RabbitMQ 客户端和重试拓扑 |
| `src/omniutils/config.py` | TOML 和环境变量配置 |
| `src/omniutils/files.py` | 原子文件写入 |
| `src/omniutils/metrics.py` | Prometheus 渲染 |
| `src/omniutils/testing/` | FakeClock、FaultInjector 和 RetryHarness |
| `tests/unit/` | 单元测试和回归测试 |
| `tests/integration/` | 基于 Docker 的端到端测试 |
| `tests/support/` | 测试辅助工具 |
| `benchmarks/` | CPU 微基准测试 |

## 开发

```bash
git clone git@github.com:0xferdv/omniutils.git
cd omniutils
uv sync
```

### 检查

```bash
uv run ruff format --check src tests
uv run ruff check .
uv run mypy
uv run pytest --cov --cov-fail-under=60
```

CI 在 Python 3.12、3.13 和 3.14 上运行这些检查。全局覆盖率阈值为 60%，
`utils`、`infra`、`client`、`profiler`、`singleton`、`wraps`、`cache`、
`scheduler`、`metrics`、`config`、`files` 和 `testing` 还有各自的模块覆盖率阈值。

### Docker 集成测试

```bash
docker compose up -d --wait
OMNIUTILS_VERIFY_DOCKER=1 uv run pytest -q tests/integration/test_docker_integration.py
docker compose down -v
```

在 Windows PowerShell 中，通过以下方式设置环境变量：

```powershell
$env:OMNIUTILS_VERIFY_DOCKER = "1"
```

| 服务 | 主机端口 | 默认凭据 |
| :---: | :---: | :---: |
| HTTP（`go-httpbin`） | `18080` | 无 |
| MySQL | `13306` | `omniutils` / `omniutils` |
| PostgreSQL | `15432` | `omniutils` / `omniutils` |
| Redis | `16379` | 无需认证 |
| RabbitMQ | `15673` | `omniutils` / `omniutils` |

除非设置 `OMNIUTILS_VERIFY_DOCKER=1`，否则跳过集成测试。可通过
`OMNIUTILS_HTTP_URL` 和 `OMNIUTILS_*_HOST` / `OMNIUTILS_*_PORT` 变量覆盖服务地址。

### 贡献

较大的变更请在实现前先创建 issue。PR 应包含相关检查、新行为的回归测试，
以及公共 API 或行为变更对应的文档更新。性能变更应包含机器信息、基线、更新后的
测量数据和回归门禁结果。

### 打包

```bash
uv build
```

`uv_build` 后端会打包 `src/omniutils`，包括 `py.typed`。测试、基准测试和其他仓库文件
不会包含在 wheel 中。
