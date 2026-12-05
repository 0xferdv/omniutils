<h1 align="center">omniutils</h1>

业务服务里总在重复实现同一批基础设施: 枚举与展示文案、单例与关停、重试 / 超时 / 缓存 / 限流、
连接池与命名连接、任务调度、观测与指标导出、配置加载与原子文件、日志安全.
每个项目各写一套, 语义很快分叉, 边界条件则要重新踩一遍.

omniutils 把这些能力收敛为一个**零依赖核心**加一层**按需安装的客户端**. 同步与异步成对提供,
把线程安全、fork、取消、关停、退避、熔断、背压与日志脱敏这些生产细节收在库内,
调用方只需要关注业务.

<p align="center">
  <img alt="Python 3.12+" src="https://img.shields.io/badge/python-3.12%2B-blue">
  <img alt="Runtime dependencies: none" src="https://img.shields.io/badge/runtime%20deps-none-brightgreen">
  <img alt="mypy: strict" src="https://img.shields.io/badge/mypy-strict-blue">
  <img alt="sync and async parity" src="https://img.shields.io/badge/async-sync%20parity-informational">
  <img alt="Platform: Windows | Linux | macOS" src="https://img.shields.io/badge/platform-Windows%20%7C%20Linux%20%7C%20macOS-lightgrey">
  <a href="https://github.com/0xferdv/omniutils"><img alt="GitHub" src="https://img.shields.io/badge/github-0xferdv%2Fomniutils-181717?logo=github"></a>
</p>

## ✨ Features

- **零依赖核心**: `enums` / `singleton` / `wraps` / `profiler` / `infra` / `cache` /
  `scheduler` / `metrics` / `config` / `files` / `testing` 只用标准库;
  `import omniutils` 不会拉起任何第三方驱动; `profiler` 与 `cProfile` 在首次访问对应名字时才加载.
- **同步 / 异步对齐**: 装饰器、连接池、注册表、健康检查、缓存、并发隔离与调度都有对应实现,
  语义保持一致.
- **生产级资源边界**: 连接池、Bulkhead、缓存、任务队列、等待者与指标序列都有上限与背压策略,
  关停不会无限等待.
- **可解释的错误**: 统一 `ClientError` 体系; 配置错误在构造期暴露; 重试保留最后一次原始异常.
- **命名连接注册表**: 按名字管理连接生命周期, 同名同配置幂等复用, 异步初始化单飞.
- **观测与日志安全**: 内置 `StatsObserver`、Prometheus 文本渲染; 驱动错误日志去掉 URL 凭据
  并转义控制字符.
- **消息可靠性**: 去重窗口、幂等包装、TTL/DLX 重试拓扑与死信队列, 明确“至少一次 + 去重”语义.
- **可验证**: 单元测试 + Docker 真实服务端到端 + 可复现的微基准.

## 🚀 Quick Start

### Requirements

| 项 | 要求 |
| --- | --- |
| Python | 3.12+ (CI 在 Ubuntu 上覆盖 3.12 / 3.13 / 3.14) |
| 包管理 | uv (推荐) |
| 驱动 | 按 extra 安装, 核心包无第三方依赖 |

### Install

```bash
uv add omniutils

# 按需安装集成
uv add "omniutils[client]"     # 全部客户端驱动
uv add "omniutils[http]"       # httpx
uv add "omniutils[redis]"      # redis + orjson
uv add "omniutils[mysql]"      # PyMySQL + aiomysql
uv add "omniutils[postgres]"   # psycopg[binary]
uv add "omniutils[sqlite]"     # aiosqlite
uv add "omniutils[rabbitmq]"   # pika + aio-pika
```

本地开发直接 `uv sync`, 会安装 `[dependency-groups]` 里的 `dev` 组.

### What's inside

| 能力 | 入口 | 说明 |
| --- | --- | --- |
| 两级缓存 | `omniutils.cache.TieredCache` | 本地 `TTLCache` + 远程 `CacheStore`, 单飞与降级 |
| 并发隔离 | `omniutils.infra.Bulkhead` / `AsyncBulkhead` | 并发数与等待者上限, 超出快速失败 |
| 分布式限流 | `omniutils.client.rds.RedisDistributedLimiter` | Redis + Lua 令牌桶, 多实例共享配额 |
| 任务调度 | `omniutils.scheduler.Scheduler` / `AsyncScheduler` | Interval / Cron / Delay, 重叠保护与优雅关停 |
| 指标导出 | `omniutils.metrics.render_observer` | 固定 `omniutils_client_*`, 稳定排序 |
| 消息可靠性 | `omniutils.client.rmq.IdempotentHandler` / `RetryTopology` | 去重、幂等、延迟重试与死信 |
| 配置加载 | `omniutils.config.load_config` | TOML + 环境变量, dataclass 绑定与脱敏 |
| 原子文件 | `omniutils.files.atomic_write_text` | 同目录临时文件 + `os.replace` |
| 测试工具 | `omniutils.testing` | FakeClock / FaultInjector / RetryHarness |

### Minimal example

下面的例子只依赖核心包:

```python
from omniutils.enums import BaseStrEnum
from omniutils.singleton import Singleton


class Env(BaseStrEnum):
    DEV = "dev", "开发", "本地开发环境"
    PROD = "prod", "生产", "生产环境"


class Config(Singleton):
    def __init__(self, env: Env = Env.DEV) -> None:
        self.env = env


config = Config(Env.PROD)
assert Config() is config          # 单例: 再次构造返回同一个实例
assert Env.of("prod") is Env.PROD  # 按值查询, 未知值返回 None
assert Env.PROD.label == "生产环境"
```

### Everyday calls

安装 `omniutils[client]` 后, 所有客户端共享同一套命名注册表:

```python
from omniutils.client import HttpxClient, HttpxMeta

client = HttpxClient.open(HttpxMeta(base_url="https://httpbin.org", timeout=5), name="api")
try:
    response = client.get("/get", params={"q": "omniutils"})
    print(response.json()["args"])
finally:
    HttpxClient.close_named("api")
```

### Recommended setups

- **业务配置与文案**: `BaseStrEnum` + `Singleton`, 让配置只解析一次, 文案与值保持一处定义.
- **外部服务调用**: 客户端注册表 + `RetryPolicy` + `StatsObserver`, 把超时、退避、熔断与指标
  统一交给库.
- **性能诊断**: `profiling()` 包住需要观察的段落, 用 `benchmarks/client_bench.py` 守住热路径.

## 📚 Guide

### Enums

`BaseStrEnum` / `BaseIntEnum` 在标准 `Enum` 上补充业务字段与查询工具:

```python
from omniutils.enums import BaseIntEnum, BaseStrEnum


class Status(BaseStrEnum):
    ACTIVE = "active", "激活", "账号正常"
    BANNED = "banned", "封禁", "违规被封"


class Code(BaseIntEnum):
    OK = 0, "成功"
    FAIL = 1, "失败"
```

| API | 作用 |
| --- | --- |
| `of(val, default=None)` / `of_name(name, default=None)` | 按值 / 名称查询, 不存在时返回默认值 |
| `fetch_member(name)` / `from_val(val)` | 查询成员, 不存在时返回 `None` |
| `from_name_to_val(name)` | 名称转枚举值 |
| `is_valid(val)` | 是否为合法枚举值 |
| `values()` / `names()` | 全部值 / 全部名称 |
| `to_maps()` / `to_desc_map()` | 值到描述的映射, 支持排除取值 |
| `to_choices(with_label=True)` | 值 / 名称 / 标签的表单选项 |
| `label` | 依次取 `desc`、`phrase`、`name` |

- 查询方法对不可哈希输入返回 `None` / 默认值, 不抛 `TypeError`.
- `__str__` 返回枚举值, `__format__` 保留底层 `str` / `int` 的格式符语义, 适合日志与模板.
- `enum.Enum` 由标准库保证单例成员, 不要与 `SingletonMeta` 混用.

### Singleton

两种用法:

```python
from omniutils.singleton import Singleton, SingletonMeta


class MyService(metaclass=SingletonMeta):
    def __init__(self, name: str = "default") -> None:
        self.name = name


a = MyService("a")
b = MyService("b")
assert a is b                 # 第二次的 "b" 被忽略, 首次带参构造会记录 WARNING

MyService.get_instance()      # 当前实例, 尚未创建时为 None
MyService.has_instance()      # 是否已创建
MyService.reset_instance()    # 测试用: 丢弃旧实例并重建
SingletonMeta.clear_all()     # 测试用: 清空全部单例槽位
SingletonMeta.shutdown_all()  # 逐个 close(); 正常退出时由 atexit 自动调用
```

需要 pickle / copy / deepcopy 时继承 `Singleton`:

```python
import copy
import pickle


class Config(Singleton):
    def __init__(self, path: str = "config.toml") -> None:
        self.path = path


config = Config()
assert pickle.loads(pickle.dumps(config)) is config
assert copy.deepcopy(config) is config
```

#### Async initialization

`__init__` 仍在调用线程同步执行; 阻塞式 I/O 放进可选的 `__ainit__`:

```python
class Api(metaclass=SingletonMeta):
    async def __ainit__(self, base: str) -> None:
        self.base = base


async def main() -> None:
    api = await Api.aget("https://example.com")  # 并发 aget 也只初始化一次
```

- **单飞**: 并发 `aget` 共享一个初始化 Task; `__init__` 与 `__ainit__` 各只执行一次.
- 某个等待者被取消只影响自己: 共享任务用 `asyncio.shield` 保护, 其余等待者仍会拿到实例.
- 实例在 `__ainit__` 成功返回后才公开; 失败或取消时槽位保持"尚未创建", 可以重试.
- 定义了 `__ainit__` 的类在尚未创建时不能用 `Cls()` 构造, 会抛 `SingletonError`.
- 一个单例只维护一个在途初始化任务, 并绑定发起它的事件循环; 跨循环 `aget` 会抛
  `SingletonError`, 建好后可用 `get_instance()` 取.
- 初始化被 `reset_instance()` / `clear_all()` 作废时, 结果会被丢弃并 `close()`, 等待方拿到
  `SingletonError`.

#### Construction, fork and shutdown

- 首次构造由一把可重入的**全局构造锁**串行化, 避免两个单例互相构造时的锁序反转死锁;
  实例建好后访问走无锁快路径.
- 已知代价: 不要在 `__init__` 里启动一个还要构造单例的线程并 `join` 它, 被等的线程永远进不来.
- `__init__` 抛异常不会写入槽位, 下次可重试; 在 `__init__` 里再次构造自身会抛
  `SingletonError`, 不会栈溢出.
- 子进程会更换继承来的锁、复位 `creating` 与在途异步任务, 但保留已建好的实例.
  继承实例背后的 socket / 连接池由父子共享, `shutdown_all()` 会跳过它们并打一条 `WARNING`.
- `close()` 在锁外调用, 可以执行 I/O; 单个实例 `close()` 失败不影响其余实例.
- 清槽位时按实例身份判断, 不会误删关闭期间由 `reset_instance()` 新建的实例.

### Decorators

同步 / 协程成对提供; `logger` 可传标准库 `logging.Logger`, 或任何提供
`debug` / `info` / `warning` / `error` 的对象; 不传则回落到模块 logger.

| 装饰器 | 作用 |
| --- | --- |
| `catcher` / `aio_catcher` | 捕获并记录异常; `default=` 兜底返回值, `default_factory=` 每次失败新建对象, `reraise=True` 记录后继续抛出 |
| `runtime` / `aio_runtime` | 统计耗时 (单调时钟 `perf_counter`), 异常路径同样记录 |
| `retry` / `aio_retry` | 指数退避重试; 次数用尽**原样抛出最后一次异常** |
| `timeout` / `aio_timeout` | 超时控制; 协程会**真正取消**任务 |
| `memoize` / `aio_memoize` | 结果缓存: LRU / TTL / 自定义 key, 附带 `cache_clear()` 与 `cache_info()` |
| `rate_limit` / `aio_rate_limit` | 进程内令牌桶限流; `block=False` 时抛 `RateLimitError` |
| `deprecated` | 每次调用发出 `DeprecationWarning`, 可带原因 / 替代实现 / 移除版本 |
| `is_await_fun` | 判断对象调用后是否需要 await, 兼容 `partial` 与异步 `__call__` |
| `with_meta` | 以指定元类动态建类 |

```python
from omniutils.wraps import aio_retry, memoize, rate_limit, retry


@retry(3, delay=0.5, backoff=2.0, jitter=0.5)
@memoize(ttl=60)
def load_config(path: str) -> dict:
    ...


@aio_retry(3, delay=0.2)
@rate_limit(100, 1.0)
async def fetch(url: str) -> bytes:
    ...
```

显式边界:

- 参数与协程性质在**装饰期**校验: `aio_*` 包装同步函数、同步装饰器包装协程 / 生成器函数、
  `attempts=0`、`maxsize=0` 等会立刻抛错, 不留到调用期.
- 同步 `timeout` 无法中断线程; 超时后底层调用仍在后台运行, 仅适合兜住会卡死的 I/O.
  每个装饰器默认最多同时运行 32 个调用 (`max_workers=` 可调), 满载时立即抛 `RuntimeError`,
  不排队堆积线程; 工作线程继承调用方的 `contextvars`. 需要真正取消请用 `aio_timeout`.
- `memoize` 不参与热更新, 改配置后需 `cache_clear()` 或 `clear_all_caches()`; 缓存值不做拷贝;
  同一 key 的并发协程调用不会合并 (无 single-flight).
- 带 `ttl` 的缓存每 64 次写入顺带清扫一次过期项, `maxsize=None` 时不会只增不减;
  过期项在清扫前仍占内存, 需要严格上限请设置 `maxsize`.
- `rate_limit` 是**进程内**配额, 空闲后允许突发 `calls` 次; 多实例共享配额需要分布式限流.
- `wraps.singleton` 已废弃 (类装饰器形式会让 `isinstance` / 继承失效), 请使用 `omniutils.singleton`.

### Performance analysis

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

- 产物两类: `.prof` (`pstats` 可读) 与 `.txt` 文本报告; 报告文本同时随 `ProfileResult` 返回.
- `cProfile` 只记录调用 `enable` 的线程; 协程只分析事件循环线程, `await` 期间同线程的其它任务
  也会计入. 这是线程级 hook 的固有限制, 不是任务级分析.
- 同一线程不允许嵌套 `profiling()`; `@profiled` 互调 / 递归时只有最外层产生结果.
- 生成器函数不在支持范围, 装饰期直接报 `TypeError`; 请用 `profiling()` 包住消费循环.
- `import omniutils` 不会加载 `profiler`; 首次访问 `profiled` / `profiling` 等名字时才导入
  `cProfile`, 避免为诊断能力拖慢常规启动.
- 分析属于诊断行为: 被分析代码抛异常时原样抛出; 落盘 / 报告失败只记入 `ProfileResult.errors`.

### Client layer

入口都在 `omniutils.client`; 顶层导入不要求安装第三方驱动, 取到具体类或导入对应子模块时才需要.
所有运行期错误继承 `ClientError`; 配置错误同时是 `ValueError` (`ClientConfigError`).

#### Registry

```python
from omniutils.client import HttpxAsyncClient, HttpxClient, HttpxMeta

meta = HttpxMeta(base_url="https://api.example.com", timeout=5)
client = HttpxClient.open(meta, name="api")   # 登记并启动; 同名同配置幂等复用
same = HttpxClient.lookup("api")              # 或 clt("api")
assert client is same
HttpxClient.close_named("api")                # 或 close_all()


async def open_api() -> None:
    async_client = await HttpxAsyncClient.open(meta, name="api-async")
    try:
        await async_client.get("/users")
    finally:
        await HttpxAsyncClient.aclose_named("api-async")
```

- 同名不同配置直接抛 `ClientConfigError`, 不会静默换配置.
- 异步客户端同一名称的并发 `open` 共享一次初始化 (单飞); 实例绑定首次使用的事件循环,
  跨 loop 复用抛 `ClientStateError`.
- 名称正在关闭时, `init` / `lookup` / `open` 会立刻抛 `ClientStateError`, 不会拿到即将失效的实例;
  关闭失败或取消后名称恢复可用. 并发关闭调用等待同一个关闭任务，不会提前返回。
- 同步启动等待可被关闭唤醒并复查条目身份；探测、关闭与清理回调固定操作发起时的注册表状态，
  运行期替换 `use_registry_state()` 不会让旧状态永久停留在 `closing`.
- 同步 `health_all(timeout=...)` 可给每个客户端设等待上限, 同一名称的在途探测会被复用,
  卡死的客户端不会让健康检查持续制造线程; 异步 `health_all()` 使用固定的 5 秒上限并在超时后
  取消探测任务.
- 同步 `close_named(name, timeout=...)` / `close_all(timeout=...)` 可设等待上限; 超时后
  `close()` 在后台继续, 名称保持"关闭中"直到真正结束.
- 若超时的 `close()` 永久卡死, 可用 `abandon_named(name)` / `abandon_all()` 放弃已超时的名称
  并重新初始化; 正常关闭中的实例不会被放弃, 旧 `close()` 也不会触碰同名新实例.
- 每个名称的实例、关闭中、卡住与在途探测收在同一个状态对象里; 可通过
  `registry_state()` / `use_registry_state(state)` 注入独立状态, 用于测试隔离或多租户场景,
  不同客户端类之间天然互不串名.

#### HTTP

```python
resp = client.get("/users", params={"page": 1})
resp = client.post("/users", json={"name": "x"}, retry=True)  # 显式允许非幂等重试

with client.stream("GET", "/export") as resp:
    for chunk in resp.iter_bytes():
        ...
```

- 默认只重试幂等方法 (GET / HEAD / OPTIONS / TRACE / PUT / DELETE); POST / PATCH 需要 `retry=True`.
- `HttpxMeta.headers` 在配置期校验 HTTP token 语法与 ASCII 值，非法头不会拖到首次请求才报
  原始 `UnicodeEncodeError`. 关闭后新操作被拒绝，在途操作遇到关闭竞态时抛不可重试的
  `ClientStateError`，不会重复调用驱动或污染熔断计数.
- 非 2xx / 3xx 默认抛 `ClientResponseError` (5xx 为 `ClientServerError`), 可用
  `HttpxMeta(raise_for_status=False)` 关闭; 日志与异常里的 URL 去掉查询串和凭据.
- 熔断器状态可在 `client.breaker` 上观测; 重试耗尽只计一次逻辑失败.

#### SQL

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

- 支持 `mysql` / `postgres` / `sqlite`; 占位符分别为 `%s` / `%s` / `?`, 参数化执行, 不做 SQL 拼接.
- 连接池有上限与 `pool_timeout`; 池满抛 `ClientPoolExhaustedError` (属于 `ClientTimeoutError`).
  异步 MySQL 池未饱和时的建连等待使用 `connect_timeout`, 池饱和排队才使用 `pool_timeout`.
  关闭池会立即唤醒等待者并抛 `ClientStateError`, 不需要等满 `pool_timeout`.
- SQLite `file:` 内存 URI 必须显式带 `cache=shared`; 私有内存库会让多连接看到不同数据库,
  因此构造期直接拒绝. 普通 `:memory:` 仍只允许单连接池.
- 异步 `aclose()` 单飞且可重试; 关闭完成前 `closed=False` / `closing=True`, 业务调用被拒绝,
  调用方取消不会取消后台关闭. 其它并发 `aclose()` 等待同一个关闭任务.
- 事务回滚失败或回滚被 `KeyboardInterrupt` / `SystemExit` 打断时, 连接必被丢弃并计入熔断失败;
  已结束事务的继承上下文会被清除, 子任务不会永久卡在“事务仍活动”状态.
- PostgreSQL SQLSTATE `57014` (`statement_timeout` 等服务端取消) 映射为 `ClientTimeoutError`.
- 事务句柄不是线程 / 任务安全的: 事务进行中调用 `client.execute()` 会抛 `ClientStateError`,
  请统一走 `tx.*`; 异步版本用 `async with sql.transaction() as tx`.
- 默认在借出空闲连接前探活 (`SqlMeta.probe_on_checkout=True`), 把服务端已断开的连接挡在业务之前.
  延迟敏感且能接受首次操作失败暴露断连的场景可设为 `False`, 省去每次借出的网络往返.
- 异步 MySQL 的 `read_timeout` / `write_timeout` 取决于 aiomysql 版本: 0.2 支持, 0.3 起移除;
  库按驱动签名自动过滤, 驱动不支持时退回驱动默认超时.
- Windows 上 psycopg 异步连接要求 `SelectorEventLoop`; 默认 `ProactorEventLoop` 会抛
  `InterfaceError`. 请用 `asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)` 或
  `asyncio.Runner(loop_factory=asyncio.SelectorEventLoop)`.

#### Redis / RabbitMQ

```python
from omniutils.client import RdsClient, RdsMeta, RmqClient, RmqMeta

rds = RdsClient.open(RdsMeta(host="127.0.0.1", port=6379, db=0, password=""))
rds.set("k", "v", expire=60)
rds.set_json("obj", {"a": 1})
rds.incr("counter")                       # 写命令默认不重试; retry=True 可显式开启

rmq = RmqClient.open(RmqMeta(host="127.0.0.1", user="guest", password="guest"))
rmq.declare_queue("jobs", durable=True)
rmq.publish(b"payload", routing_key="jobs")
```

- Redis 写命令默认不自动重试 (避免 INCR / LPUSH 重复执行); `RdsMeta.retry_writes=True` 或单次
  `retry=True` 才会重试; 读命令默认重试.
- Redis 关闭后拒绝新操作；在途命令遇到关闭竞态时映射为不可重试的 `ClientStateError`,
  不重复调用驱动，也不计为后端熔断失败.
- 同步 RabbitMQ 按线程各持一条连接与 channel (pika 不是线程安全的); 发布使用 confirm 模式,
  无法路由时 `mandatory=True` 会报错而不是静默丢消息.
- 同步 `close()` 尽量把连接交回拥有线程处理: 拥有者存活时只投递 `add_callback_threadsafe`,
  拥有者已退出时才直接关闭. 最稳妥的用法仍是"谁打开谁关闭".
- 异步 RabbitMQ 使用 aio-pika robust 连接, 断线重连与消费者恢复由驱动负责;
  注册消费者时若 channel 被反复替换, 最多尝试 5 次后抛 `ClientStateError`.
- 异步 RMQ 的建连、建 channel、声明、发布确认与消费者注册都受 `connection_timeout`
  约束；`mandatory=True` 的 Basic.Return 会报 `ClientOperationError` 且不重试.
- 异步同步 handler 在线程池执行，不阻塞事件循环；取消不能终止线程，因此消息确认会延迟到
  线程收尾，避免旧线程仍执行时重投造成并发重复. handler 取消会先有界 `nack(requeue=True)`.
- 显式 AMQP queue / exchange / routing key 会校验控制字符与 255 UTF-8 字节上限，
  消费日志对外部名称做转义；非法名称在 I/O 前抛 `ClientConfigError`.

#### Errors and observability

```python
from omniutils.client import ClientError, ClientResponseError, StatsObserver

observer = StatsObserver()
client.set_observer(observer)

try:
    client.get("/users")
except ClientResponseError as err:
    ...
except ClientError:
    ...
print(observer.prometheus_lines())
```

| 错误 | 场景 |
| --- | --- |
| `ClientConfigError` | 配置非法或同名连接换配置 |
| `ClientConnectionError` | 建连失败或连接断开 |
| `ClientTimeoutError` | 请求 / 探测超时 |
| `ClientPoolExhaustedError` | 本地连接池或配额耗尽, 不重试 |
| `ClientCircuitOpenError` | 熔断器打开, 快速失败 |
| `ClientResponseError` / `ClientServerError` | HTTP 4xx / 5xx 响应 |
| `ClientStateError` | 客户端已关闭、正在关闭或跨 loop / 进程复用 |
| `ClientOperationError` | 其它后端错误 |

- 按 `ClientError` 捕获即可覆盖连接、超时、熔断与后端错误.
- `StatsObserver` 聚合事件计数、错误与延迟直方图, `prometheus_lines()` 直接输出 Prometheus 文本.
  观测回调抛异常只记日志, 不影响业务调用.
- 标签基数默认有上限 (`StatsObserver(max_series=10_000)`); 触顶后新序列会被丢弃,
  计入快照的 `dropped` 与 Prometheus 的 `{prefix}_series_dropped_total`, 长进程不会被
  按请求动态命名的客户端或 operation 拖到无界增长.
- 协程被取消记为 `outcome="cancelled"` (错误名 `CancelledError`), 与后端失败区分;
  延迟直方图只采样 `success` / `failure`, 取消与熔断快速失败不参与分位数.

#### Safety

- 驱动错误文本写入日志前会去掉 URL 凭据 / 查询串, 并转义 CR/LF/ESC 等控制字符,
  外部服务无法伪造额外日志行或终端控制序列.
- 配置字段在构造期拒绝控制字符; HTTP 头同样拒绝 CR/LF, 防止头注入.
- 客户端的 SQL 与 Redis `key` 均由调用方提供, 库内不做 SQL 拼接或 key 改写 (前缀除外).
- 客户端在 fork 出的子进程里丢弃继承的连接, 不向 broker 发送关闭帧影响父进程.

## 🧰 Toolbox

以下工具默认只依赖标准库; 需要 Redis / RabbitMQ 的适配器复用现有 `client` extra.

### Tiered cache

本地 `TTLCache` + 远程 `CacheStore` 两级缓存, 同一 key 的并发加载只执行一次:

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
blob = cache.get_or_load("user:1", lambda key: load_user_bytes(key))
```

- 读路径 L1 -> L2 -> loader; 二级命中会回填一级.
- `invalidate()` 会推进失效代数: 跨越失效的远程读或 loader 结果仍可返回给当前调用方,
  但不会重新写回缓存. 代数是实例级全局计数, 任一 key 失效都会保守跳过其它 key 的并发回填.
- 同一 key 单飞, 不同 key 的在途加载受 `max_inflight` 限制; 等待受 `load_timeout` 约束.
- 远程失败默认 `on_remote_error="fallback"` 并计数, 可切换为 `raise`.
- `RedisStore` / `AsyncRedisStore` 的 TTL 必须是有限正数, 并向上取整到整数秒.
- 缓存适配器要求客户端使用 `decode_responses=False`: 缓存值是任意字节, 开启响应解码时
  redis-py 无法返回非 UTF-8 内容; 构造适配器时会直接报错. 适配器仍兼容 `str` 响应.
- loader 返回 `None` 默认不缓存; `cache_none=True` 显式开启负缓存.
- leader 被 `KeyboardInterrupt` / `SystemExit` / `CancelledError` 中断时, 等待者收到普通
  `RuntimeError`, 不会把控制流中断共享给无关线程.
- 异步版本为 `AsyncTieredCache` + `AsyncRedisStore`; 实例绑定单个事件循环.
- `local_ttl` 只做逻辑过期, 内存上限仍由传入 `TTLCache` 的 `maxsize` / 自身 TTL 控制.

### Bulkhead

限制单个下游的并发与等待者, 下游变慢时快速失败而不是无限排队:

```python
from omniutils.infra import Bulkhead

bulkhead = Bulkhead(8, max_waiters=16, wait_timeout=0.2)
with bulkhead.acquire():
    call_downstream()
```

- `max_waiters=0` 或 `wait_timeout=0` 表示不排队, 拿不到名额立即抛 `BulkheadFullError`.
- 拒绝、等待超时与当前并发分别计数, 可通过 `stats()` 读取.
- 释放名额使用广播唤醒, 超时或取消的等待者会把唤醒机会转发给其它等待者,
  不会让空闲名额长期无人接手.
- 异步版本 `AsyncBulkhead` 语义相同, 取消等待不会占用名额.

### Distributed limiter

多实例共享配额的 Redis + Lua 令牌桶:

```python
from omniutils.client.rds import RedisDistributedLimiter

limiter = RedisDistributedLimiter(
    redis_client,
    capacity=100,
    refill_rate=10,
    fail_open=True,
)
wait = limiter.try_acquire("tenant:42")
if wait > 0:
    ...
```

- `try_acquire()` 返回 0 表示放行, 大于 0 表示建议等待秒数.
- 默认 `fail_open`: Redis 连接、超时或熔断打开时放行, 但计数并写 WARNING;
  可改为 `fail_closed`. 配置、状态、命令与脚本错误不会被当成后端故障, 会原样抛出.
- 桶状态键带 TTL, 实例长期空闲后自动回收; 多实例需保证容量、速率与命名空间一致.
- 时间由客户端传入毫秒时间戳, 实例时钟应保持同步; 时钟回拨不会重复补充令牌.
- 异步版本 `AsyncRedisDistributedLimiter`.

### Scheduler

进程内周期 / 延时任务, 支持重叠保护、失败隔离与优雅关停:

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

- `Interval` / `Cron` / `Delay` 三种 schedule; Cron 为 5 字段并支持 `zoneinfo` 时区.
  显式 IANA 时区依赖系统 tzdata; 缺少该数据的环境需要安装 `tzdata`.
- `overlap` 默认 `queue`; 也可选 `skip` 或 `replace` (`replace` 仅异步实现可靠支持).
  `replace` 取消的排队项会立即移出队列并释放容量, 不会挤掉新一轮.
- 同步调度器不能 await: 协程任务与协程 `on_error` 在注册期拒绝, 请改用 `AsyncScheduler`;
  任务运行期若返回可等待对象, 会被计为失败而不是静默丢弃.
- 永不触发 (`next_after` 返回 `inf`) 或不再前进的表达式会被拒绝或移除并计数,
  不会让调度线程空转.
- 一次性 `Delay` 投递遇到队列满时会在短暂延迟后重试, 不会永久丢失.
- 任务异常只记录与计数, 不终止调度循环; `on_error` 可注入告警.
  异步调度器允许同步或协程回调, 协程回调会被 `await`, 不会产生“协程未等待”警告.
- `stop()` 停止投递并等待在途任务, 超时后标记 `stuck`, 不强行杀线程.
- 可选 `TaskGuard` 提供跨实例互斥; Redis 实现
  `omniutils.client.rds.guard.RedisTaskGuard` 使用 `SET NX EX` 租约,
  属于 best-effort, 不承担任务分片, 也不做 token 级 compare-and-delete.
- 异步版本为 `AsyncScheduler`, 任务在事件循环中执行；运行期与墙钟回拨的
  `next_after` 计算移到工作线程, 自定义表达式阻塞不会卡住事件循环.
  `add()` 注册期的首次计算仍是同步调用, 自定义实现应保持快速.

### Metrics

把 `StatsObserver` 快照渲染为 Prometheus 文本:

```python
from omniutils.metrics import render_observer

text = render_observer(observer)
```

- 指标名固定为 `omniutils_client_requests_total` / `_errors_total` /
  `_duration_seconds` / `_series_dropped_total`.
- 输出按指标名与标签稳定排序, 标签值按 Prometheus 规则转义; `\r` 等没有合法转义
  的控制字符会被拒绝, 避免生成抓取端无法解析的文本.
- 直方图边界按数值判断重复; `0.1` 与 `0.10` 这类等价边界会抛 `ValueError`, 不输出重复时间序列.
- `extra_labels=` 可追加 `service` / `zone` 等标签, 会应用到包括
  `_series_dropped_total` 在内的所有序列; 不允许覆盖内置或保留标签
  (`client` / `operation` / `outcome` / `error` / `le`, 以及 `__*`).
- `StatsObserver.prometheus_lines()` 保留原有 `events_total` 输出, 已有接线可平滑迁移.

### Message reliability

在现有 RMQ 客户端上补齐去重、幂等与延迟重试:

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
# 业务处理失败时:
topology.publish_retry(message)
```

- 语义是“至少一次 + 去重窗口”, 不是 exactly-once; 去重标记先于业务处理写入.
  业务 handler 抛出异常时会撤销本次标记, 让重投可以再次执行; 撤销失败只记日志,
  不覆盖原始异常. `add_once` 自身失败时结果不确定, 不会撤销标记.
- `key` 返回 `None` 时不参与去重; 重复消息默认 ack, 也可配置为抛 `DuplicateMessageError`.
- 多实例使用 `RedisSeenStore` / `AsyncRedisSeenStore`, 底层是 `SET NX EX`.
  Redis 撤销使用所有权 token + Lua 原子比较删除, 迟到清理不会删除新一代标记；
  显式跨线程/任务撤销时可传 `token=`. 无法判断归属时跳过删除并记录原因.
  自定义 `SeenStore` 必须实现 `add_once` 与只撤销本次登记的 `discard`.
- `RetryTopology` 声明主队列、TTL/DLX 重试队列与死信队列; 重试次数写自定义头,
  超限后自动进死信并返回 `False`; 重投会保留 `content_type`、`message_id`、
  `correlation_id` 与 `reply_to`.

### Config

TOML + 环境变量按优先级合并到 dataclass, 默认值 < TOML < 环境变量:

```python
from dataclasses import dataclass

from omniutils.config import ConfigBase, load_config, mask_secret

@dataclass(frozen=True)
class Settings(ConfigBase):
    host: str = "127.0.0.1"
    port: int = 6379
    password: str = ""

settings = load_config(Settings, env_prefix="APP_", toml_path="config.toml")
logger.info("redis password=%s", mask_secret(settings.password))
```

- 只绑定 dataclass 顶层字段; 未知键、类型不匹配或缺少必填字段在加载期报 `ConfigError`.
- 环境变量名为 `前缀 + 字段名大写`; 支持 `str` / `int` / `float` / `bool` 转换.
- 未传 `env_prefix` 且未显式传入 `environ` 时完全忽略进程环境, 避免 `PATH` / `USERNAME`
  等系统变量静默覆盖同名字段; 测试可显式传入 `environ` 映射.
- `mask_secret()` 不暴露原值或长度, 错误消息也不会拼接原始密钥.
- dataclass 校验失败只报告异常类型, 不保留任意 `__post_init__` 消息或原始异常链,
  避免自定义校验器把字段值拼进异常后泄露; 环境变量转换失败同样不保留原始输入.

### Atomic files

同目录临时文件 + `os.replace`, 读者只看到旧文件或新文件:

```python
from omniutils.files import atomic_write_text

atomic_write_text("state.json", payload, fsync=True, create_parents=True)
```

- 默认 `mode=0o600`; Windows 上权限仅部分生效.
- 拒绝 Windows 保留名、符号链接与 reparse point; 目标已存在为目录时报错.
- `fsync=True` 会同步文件内容 (POSIX 还会同步父目录), 成本更高.
- 只保证同文件系统内原子替换, 不支持跨磁盘移动.

### HTTP helpers

与具体 HTTP 库解耦的分页、Webhook 验签与幂等键:

```python
from omniutils.client.httpx import idempotency_key_header, paginate, verify_webhook_signature

for user in paginate(fetch_users, max_pages=50):
    ...

headers = idempotency_key_header()
ok = verify_webhook_signature(secret, raw_body, signature)
```

- `paginate()` 逐项迭代, 游标不前进或超过 `max_pages` 时抛 `PaginationError`, 不静默截断.
- `verify_webhook_signature()` 使用 `hmac.compare_digest`; 签名支持裸十六进制或
  `sha256=...` 前缀, 必须使用原始请求体.
- `idempotency_key_header()` 未传值时生成 UUID4, 拒绝空串与控制字符.

### Testing toolkit

测试用可控时钟、故障注入与重试助手, 不需要真实等待或第三方库:

```python
from omniutils.testing import FakeClock, FaultInjector, RetryHarness

clock = FakeClock()
injector = FaultInjector(2, lambda: TimeoutError("temporary"))
```

- `FakeClock.sleep()` 只推进时钟, 可分别推进单调时钟与墙钟.
- `FaultInjector` 保证并发下恰好前 N 次失败, 之后恢复成功.
- `RetryHarness` / `no_sleep_policy()` 丢弃等待并记录每次退避, 用于测试重试分支.

## ⚡ Performance

```bash
uv run python benchmarks/client_bench.py --iterations 100000
```

基准覆盖单例访问、`memoize` 命中、限流与观测事件等纯 CPU 热路径, 不依赖网络.
本机 (Win10 + Python 3.12.10) 优化前后:

| 热路径 | 优化前 | 优化后 |
| --- | --- | --- |
| 单例无参访问 | 286.5 ns | 202.1 ns |
| `memoize` 无关键字命中 | 1073.8 ns | 773.4 ns |
| 干净文本日志转义 | 2218.7 ns | 180.8 ns |

共享开发机噪声较大, 这些数字只用于趋势对比, 不作为 CI 硬门禁.

关键取舍:

- 单例首次构造串行化, 稳态访问走无锁快路径; 无参访问跳过告警检查.
- `memoize` 无关键字时复用空元组作为缓存键的一部分, 无 TTL 时跳过每次命中的时钟读取.
- 日志转义用 `str.isprintable()` 做 C 层快速检查, 只有含控制字符的文本才逐字符重建.

## 🏗️ Architecture

```text
utils  <-  infra  <-  client
             ^
cache / scheduler / metrics / config / files / testing
```

- `utils` 只放纯函数与协议, 不依赖任何其它层.
- `infra` 放与协议无关的进程内设施: `TTLCache`、`TokenBucket`、`Bulkhead` 与
  `DistributedLimiter` 协议.
- `client` 组合驱动、连接池、注册表、重试/熔断与观测; Redis / RabbitMQ / HTTP 适配器
  留在对应子包, 例如 `client.rds.cache`、`client.rmq.reliability`、`client.httpx.extras`.
- 顶层工具只依赖标准库与 `utils` / `infra`; `cache` 不导入 `client`, 需要 Redis 时由
  `client.rds` 提供适配器, 避免反向依赖.
- 新增模块不得让 `utils` / `infra` 反向依赖 `client`; 依赖方向由导入结构与测试共同约束.

| 约束 | 做法 |
| --- | --- |
| 核心零依赖 | 顶层工具只用标准库; 驱动只在对应 extra 与客户端子包中延迟导入 |
| 同步/异步对称 | 每个有 I/O 或等待语义的工具都提供同步与异步实现 |
| 资源有界 | 连接池、Bulkhead、缓存、任务队列、等待者与指标序列都有上限与背压 |
| 错误可解释 | 统一异常层级; 配置错误在构造期暴露; 重试保留最后一次原始异常 |
| 可观测 | 命中、拒绝、丢弃、超时与错误都有计数; `StatsObserver` / `metrics` 可直接导出 |
| 可测试 | 假时钟、故障注入与内存存储不依赖真实服务; 并发测试用 Event/Barrier |

## 📦 Project Layout

```text
src/omniutils/
  __init__.py          顶层公开入口与 profiler 惰性导出
  enums.py             枚举基类
  singleton.py         单例元类、基类与 fork 安全状态
  metrics.py           Prometheus 文本渲染
  config.py            TOML + 环境变量配置加载
  files.py             原子文件写入
  wraps/               同步 / 异步装饰器
    observe.py         异常捕获、耗时与废弃提示
    cache.py           memoize / clear_all_caches
    resilience.py      重试、超时与限流
    _shared.py         共享类型、哨兵与格式化
  profiler/            cProfile 封装与报告 (首次使用时加载)
    options.py         选项校验与不可变结果
    session.py         采样会话与产物落盘
    report.py          报告生成与 .prof 读取
    decorators.py      装饰器入口
  utils/               纯函数工具
    callables.py       协程 / 生成器判定
    log_safety.py      日志转义与 URL 脱敏
    protocols.py       `LoggerLike` 等公共协议
    validation.py      参数校验
  infra/               运行时基础设施
    cache.py           TTL / LRU 缓存
    rate_limit.py      令牌桶与限流错误
    bulkhead.py        同步 / 异步并发隔离
    limiter.py         分布式限流协议
  cache/               两级缓存与单飞
    store.py           CacheStore 协议、统计与本地条目
    tiered.py          同步实现
    aio.py             异步实现
  scheduler/           周期 / 延时任务调度
    schedule.py        Interval / Cron / Delay
    scheduler.py       同步调度器
    aio.py             异步调度器
    guard.py           TaskGuard 协议与内存实现
  testing/             测试支持
    clock.py           FakeClock
    faults.py          FaultInjector / RetryHarness
  client/
    errors.py          错误体系
    meta.py            配置基类与字段校验
    registry/          命名注册表 (协议 / 每名称状态 / 同步 / 异步)
    resilience.py      重试与熔断
    retry_runner.py    单次尝试与多次重试的统一入口
    observe.py         观测事件与指标聚合
    httpx/             HTTP: helpers / meta / shared / client / aio / extras
    sql/               MySQL / PostgreSQL / SQLite: meta / 池 / 后端 / 两端客户端
    rds/               Redis: 驱动适配 / 配置 / 两端客户端 / cache / limit / reliability / guard
    rmq/               RabbitMQ: 驱动适配 / 消息与配置 / 两端客户端 / reliability
tests/
  conftest.py          docker marker 的默认跳过
  unit/                单元与回归测试
  integration/         基于 docker compose 的端到端验证
  support/             SQL 池等白盒测试辅助
benchmarks/            热路径微基准
docker-compose.yml     端到端依赖服务
```

`scripts/` 与 `docs/` 是本地工作目录, 已在 `.gitignore` 中忽略, 不进入仓库分发.

## 🛠️ Development

### Clone

```bash
git clone git@github.com:0xferdv/omniutils.git
cd omniutils
```

### Local checks

```bash
uv sync                        # 安装 dev 组
uv run ruff check .            # 静态检查
uv run mypy                    # 类型检查 (strict)
uv run pytest --cov --cov-fail-under=60  # 单元测试 + 全局覆盖率门槛
uv run pre-commit install      # 安装提交前钩子
```

提交前请确保 `ruff check` / `mypy` / `pytest` 全部通过. CI 会执行同样的门禁, 并在
Python 3.12 / 3.13 / 3.14 上运行测试; 全局覆盖率门槛为 60%, 并按 `utils` / `infra` /
`client` / `profiler` / `singleton` / `wraps` 分别设置模块门槛.
`cache` / `scheduler` / `metrics` / `config` / `files` / `testing` 另设 80% 模块门槛,
新增模块仍应保持不低于所在分层现有门槛的覆盖率.

### Docker end-to-end

`docker-compose.yml` 会启动 HTTP / MySQL / PostgreSQL / Redis / RabbitMQ, 用真实服务覆盖
各客户端的同步与异步流程 (CRUD / 事务 / 发布消费 / 注册表 / 健康检查 / 观测):

```bash
docker compose up -d --wait
# Windows: $env:OMNIUTILS_VERIFY_DOCKER = "1"
OMNIUTILS_VERIFY_DOCKER=1 uv run pytest -q tests/integration/test_docker_integration.py
docker compose down -v
```

| 服务 | 宿主机端口 | 默认凭据 |
| --- | --- | --- |
| HTTP (go-httpbin) | `18080` | 无 |
| MySQL | `13306` | `omniutils` / `omniutils` |
| PostgreSQL | `15432` | `omniutils` / `omniutils` |
| Redis | `16379` | 无认证 |
| RabbitMQ | `15673` | `omniutils` / `omniutils` |

端口与服务地址可用 `OMNIUTILS_HTTP_URL` 与 `OMNIUTILS_*_HOST/PORT` 覆盖.
普通 `pytest` 会跳过这些用例, 日常开发不依赖 Docker.

### Contributing

欢迎在 [GitHub 仓库](https://github.com/0xferdv/omniutils) 提交 issue 与 PR.
提交前请跑通 Local checks; 新行为需要能复现问题的回归测试,
公共 API 或行为变化需要同步更新 README 与测试.

### Packaging

```bash
uv build       # 在 dist/ 生成 sdist 与 wheel
```

构建后端为 `uv_build`, 只打包 `src/omniutils` 下的代码与 `py.typed`; README、测试与其它仓库文件
不进入 wheel.
