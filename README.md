<h1 align="center">omniutils</h1>

<p align="center">Python utilities for service infrastructure</p>

<p align="center">
  <img alt="Python 3.12+" src="https://img.shields.io/badge/python-3.12%2B-blue">
  <img alt="Runtime dependencies: none" src="https://img.shields.io/badge/runtime%20deps-none-brightgreen">
  <img alt="mypy: strict" src="https://img.shields.io/badge/mypy-strict-blue">
  <img alt="Platform" src="https://img.shields.io/badge/platform-Windows%20%7C%20Linux%20%7C%20macOS-lightgrey">
  <a href="https://github.com/0xferdv/omniutils"><img alt="GitHub" src="https://img.shields.io/badge/github-0xferdv%2Fomniutils-181717?logo=github"></a>
</p>

<p align="center"><strong>English</strong> · <a href="README.zh.md">简体中文</a></p>

omniutils provides reusable modules for enums, singletons, decorators, caching, scheduling,
configuration, file writes, observability, and client connections. The core package uses only
the Python standard library. HTTP, Redis, RabbitMQ, MySQL, PostgreSQL, and SQLite drivers are
optional extras.

Synchronous and asynchronous APIs share the same rules for retries, timeouts, cancellation,
resource limits, and shutdown. Client adapters keep driver-specific behavior behind a common
error and metrics layer.

## Features

- **Standard-library core**: enums, singletons, decorators, profiling, local cache, bulkhead,
  scheduler, metrics, configuration, atomic file writes, and testing helpers.
- **Optional clients**: HTTP, Redis, RabbitMQ, MySQL, PostgreSQL, and SQLite with sync and async
  implementations.
- **Bounded resources**: pools, queues, caches, waiters, and metric series have explicit limits.
- **Lifecycle handling**: named client registries, single-flight startup, cancellation-safe
  cleanup, and bounded shutdown.
- **Observability**: request counters, error counts, latency histograms, and Prometheus output.
- **Log safety**: URL credential redaction and control-character escaping at logging boundaries.

## Quick Start

### Requirements

| Item | Requirement |
| :---: | :---: |
| Python | 3.12 or newer |
| Package manager | `uv` recommended |
| Drivers | Install only the extras you use |

CI runs on Python 3.12, 3.13, and 3.14.

### Install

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

For local development, `uv sync` installs the development dependency group.

### Minimal example

This example uses only the core package.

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

### HTTP client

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

## Guide

### Enums

`BaseStrEnum` and `BaseIntEnum` extend `Enum` with labels, descriptions, and lookup helpers.

```python
from omniutils.enums import BaseIntEnum, BaseStrEnum


class Status(BaseStrEnum):
    ACTIVE = "active", "Active", "Account is active"
    BANNED = "banned", "Banned", "Account is suspended"


class Code(BaseIntEnum):
    OK = 0, "Success"
    FAIL = 1, "Failure"
```

| API | Purpose |
| :---: | :---: |
| `of(value, default=None)` | Look up by value |
| `of_name(name, default=None)` | Look up by member name |
| `fetch_member(name)` / `from_val(value)` | Return a member or `None` |
| `from_name_to_val(name)` | Convert a member name to its value |
| `is_valid(value)` | Check whether a value belongs to the enum |
| `values()` / `names()` | Return all values or names |
| `to_maps()` / `to_desc_map()` | Build value-to-label or value-to-description mappings |
| `to_choices(with_label=True)` | Build form choices |
| `label` | Use `desc`, then `phrase`, then `name` |

Lookup helpers return the default for missing or unhashable values. `__str__` returns the enum
value, while `__format__` preserves the underlying `str` or `int` formatting behavior.

### Singleton

`SingletonMeta` provides thread-safe construction. `Singleton` adds pickle and copy support.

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

The first construction wins. Later constructor arguments are ignored and recorded as a warning.
`reset_instance()` and `clear_all()` are intended for tests and controlled reconfiguration.

For async initialization, define `__ainit__` and use `aget()`:

```python
class Api(metaclass=SingletonMeta):
    async def __ainit__(self, base_url: str) -> None:
        self.base_url = base_url


async def main() -> None:
    api = await Api.aget("https://example.com")
```

- Concurrent `aget()` calls share one initialization task.
- Cancelling one waiter does not cancel the shared task.
- The instance is published only after initialization succeeds.
- A class with `__ainit__` cannot be constructed synchronously before an instance exists.
- Async initialization is bound to the event loop that started it.

Construction is serialized by a reentrant global lock. Do not start and join a thread from
`__init__` if that thread must construct another singleton. Forked children replace inherited
locks and pending async tasks, but keep existing instances; shutdown skips inherited instances
because their sockets and pools are shared with the parent.

### Decorators

Sync and async decorators are available from `omniutils.wraps`. The `logger` argument accepts a
standard `logging.Logger` or an object with `debug`, `info`, `warning`, and `error` methods.

| Decorator | Purpose |
| :---: | :---: |
| `catcher` / `aio_catcher` | Catch and log exceptions, with optional fallback values or re-raise |
| `runtime` / `aio_runtime` | Record elapsed time, including exception paths |
| `retry` / `aio_retry` | Retry with exponential backoff and jitter |
| `timeout` / `aio_timeout` | Bound waiting time; the async version cancels the task |
| `memoize` / `aio_memoize` | Cache results with LRU, TTL, or custom keys |
| `rate_limit` / `aio_rate_limit` | Process-local token-bucket limiting |
| `deprecated` | Emit `DeprecationWarning` with replacement and removal information |
| `is_await_fun` | Detect coroutine functions, partials, and async `__call__` objects |
| `with_meta` | Create a class with a specified metaclass |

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

Important limits:

- Invalid arguments and unsupported sync/async combinations fail when the decorator is applied.
- Synchronous `timeout` cannot stop a running thread. Each decorator allows at most 32 concurrent
  calls by default; `max_workers=` changes the limit, and a full executor raises `RuntimeError`.
  Worker threads inherit `contextvars`. Use `aio_timeout` when cancellation is required.
- `memoize` does not copy cached values or coalesce concurrent async calls. Clear the cache after
  changing configuration or function behavior.
- `rate_limit` is process-local. Use the Redis limiter for a shared quota across instances.
- `wraps.singleton` is deprecated; use `omniutils.singleton`.

### Profiling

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

The profiler writes a `.prof` file for `pstats` and a text report. It loads `cProfile` only when
profiling APIs are first accessed.

`cProfile` records the thread that enables it. In async code, other tasks running on the same
event-loop thread are included while profiling is active. Nested `profiling()` calls on one
thread are not supported, and generator functions must be wrapped around their consumption
loop instead of decorated directly.

## Client Layer

Client classes are exported from `omniutils.client`. Importing the core package does not import
third-party drivers. Runtime errors inherit from `ClientError`; configuration errors also inherit
from `ValueError`.

### Registry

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

- The same name and configuration returns the same instance. A conflicting configuration raises
  `ClientConfigError`.
- Concurrent async `open()` calls share one startup task. Instances are bound to their event loop.
- Registration and lookup are rejected while a name is closing. Concurrent close calls wait for
  the same close task.
- Sync health checks support a per-client timeout and reuse an in-flight probe.
- Sync close operations support a timeout. A timed-out close continues in the background and
  keeps the name blocked until it finishes.
- `abandon_named()` and `abandon_all()` release names whose close operations remain stuck.
- `use_registry_state()` isolates registry state for tests or separate application components.

### HTTP

```python
response = client.get("/users", params={"page": 1})
response = client.post("/users", json={"name": "example"}, retry=True)

with client.stream("GET", "/export") as response:
    for chunk in response.iter_bytes():
        ...
```

- Retries are enabled by default for idempotent methods. POST and PATCH require `retry=True`.
- Non-2xx and non-3xx responses raise `ClientResponseError`; 5xx responses raise
  `ClientServerError`. Set `HttpxMeta(raise_for_status=False)` to disable this behavior.
- Streaming error responses retain a bounded body prefix for diagnostics.
- Request bodies that cannot be replayed, such as file objects and async iterators, disable
  automatic retries.
- Default headers are validated for HTTP token syntax and ASCII values during construction.
- URLs in logs and exceptions exclude credentials and query strings.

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

| Driver | Placeholder | Async driver |
| :---: | :---: | :---: |
| MySQL | `%s` | aiomysql |
| PostgreSQL | `%s` | psycopg |
| SQLite | `?` | aiosqlite |

- Queries are parameterized; the library does not concatenate SQL.
- Mapping results (`as_dict=True`, the default) reject duplicate column names with
  `ClientOperationError` and must be aliased (`SELECT a.id AS a_id, b.id AS b_id`); tuple
  results keep positional semantics and accept them.
- Pool exhaustion raises `ClientPoolExhaustedError`. Async MySQL uses `connect_timeout` while
  establishing a connection and `pool_timeout` while waiting for a free slot.
- SQLite `file:` memory URIs must include `cache=shared` for multi-connection pools. Private
  in-memory databases are rejected during configuration.
- Async close operations are single-flight and retryable. During close, `closing=True` and
  business operations are rejected.
- A failed or interrupted rollback discards the connection and records a circuit failure.
- PostgreSQL SQLSTATE `57014`, including `statement_timeout`, maps to `ClientTimeoutError`.
- Transaction handles belong to the current thread or task. Use `tx.*` inside a transaction.
- On Windows, psycopg async connections require a selector event loop.

### Redis

```python
from omniutils.client import RdsClient, RdsMeta

rds = RdsClient.open(RdsMeta(host="127.0.0.1", port=6379, db=0, password=""))
rds.set("key", "value", expire=60)
rds.set_json("object", {"a": 1})
rds.incr("counter")
```

- Reads retry by default. Writes do not retry unless `RdsMeta.retry_writes=True` or
  `retry=True` is passed, because commands such as `INCR` and `LPUSH` are not idempotent.
- Keys and values are validated before the configured key prefix is applied.
- `RedisStore` and `AsyncRedisStore` require `decode_responses=False` so cached values can contain
  arbitrary bytes.
- Closing rejects new operations. An in-flight command that overlaps close becomes a
  non-retryable `ClientStateError`.

### RabbitMQ

```python
from omniutils.client import RmqClient, RmqMeta

rmq = RmqClient.open(RmqMeta(host="127.0.0.1", user="guest", password="guest"))
rmq.declare_queue("jobs", durable=True)
rmq.publish(b"payload", routing_key="jobs")
```

- The sync client keeps one connection and channel per thread because pika is not thread-safe.
  A connection belongs to the thread that created it: release it with `with rmq.connection():`
  or `close_current()` before the thread exits. Connections left by exited threads are swept
  when the next connection is registered or by `close()`; there is no background reaper thread.
- Publishing uses publisher confirms. With `mandatory=True`, an unroutable message is an error.
- Async connect, channel setup, declarations, publish confirms, and consumer registration are
  bounded by `connection_timeout`.
- Async consumers pre-generate their tags so registration can be cancelled safely.
- In the async client, synchronous handlers run in a worker pool. Cancellation cannot stop the
  thread, so message settlement waits for the handler to finish and avoids concurrent duplicate
  processing.
- Queue, exchange, and routing-key names reject control characters and values longer than 255
  UTF-8 bytes.

### Errors and metrics

| Error | Meaning |
| :---: | :---: |
| `ClientConfigError` | Invalid configuration or conflicting named-client configuration |
| `ClientConnectionError` | Connection failed or was lost |
| `ClientTimeoutError` | Request, probe, or driver operation timed out |
| `ClientPoolExhaustedError` | Local pool or capacity exhausted; not retried |
| `ClientCircuitOpenError` | Circuit is open; call rejected |
| `ClientResponseError` / `ClientServerError` | HTTP 4xx / 5xx response |
| `ClientStateError` | Client closed, closing, or reused across a loop or process |
| `ClientOperationError` | Other backend error |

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

`StatsObserver` records event counts, errors, and latency histograms. Series cardinality is
bounded by `max_series`; excess series are counted in `dropped` and
`series_dropped_total`. Cancelled calls are recorded separately from backend failures and do
not contribute to latency percentiles.

### Safety boundaries

- Logged driver errors redact URL credentials and query strings and escape control characters.
- Configuration fields reject control characters. HTTP headers also reject CR and LF.
- SQL parameters and Redis keys are supplied by the caller; the library does not build SQL or
  rewrite keys beyond the configured prefix.
- Forked client processes discard inherited connections instead of sending close frames that
  could affect the parent.

## Toolbox

### Tiered cache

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

- Reads check L1, then L2, then the loader. L2 hits populate L1.
- Concurrent loads for one key share a single flight. `max_inflight` bounds registered loads and
  `load_timeout` bounds waiting; a load that overruns the wait budget is abandoned (slot released,
  result not cached) but is not interrupted.
- `invalidate()` is per key: it flushes that key in both tiers and prevents reads started before
  the flush from being written back. Other keys are unaffected. Reads concurrent with a flush may
  still return the pre-flush value.
- Remote failures fall back by default and increment a counter. Set `on_remote_error="raise"` to
  propagate them.
- `None` is not cached unless `cache_none=True`.
- Async equivalents are `AsyncTieredCache` and `AsyncRedisStore`.

### Bulkhead

```python
from omniutils.infra import Bulkhead

bulkhead = Bulkhead(8, max_waiters=16, wait_timeout=0.2)
with bulkhead.acquire():
    call_downstream()
```

`Bulkhead` limits concurrent calls and waiting callers. `max_waiters=0` or `wait_timeout=0`
disables waiting. Rejections, timeouts, and current concurrency are available through `stats()`.
`AsyncBulkhead` provides the same behavior for async code.

### Distributed limiter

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

`try_acquire()` returns `0` when the call may proceed or a positive number of seconds to wait.
The default `fail_open` policy allows calls when Redis is unavailable and records a warning and
counter. Configuration, command, and script errors are still raised. All instances must use the
same capacity, refill rate, namespace, and synchronized clock.

### Scheduler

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

- `Interval` and `Delay` use a monotonic clock. `Cron` uses wall-clock time and supports five
  fields plus `zoneinfo` time zones.
- `overlap="queue"` allows pending runs, `"skip"` drops overlapping runs, and `"replace"` cancels
  the previous run. Reliable replacement of running work requires `AsyncScheduler`.
- A one-shot `Delay` is retried after a short delay if the queue is full.
- Task exceptions are counted and passed to `on_error` without stopping the scheduler.
- `stop()` rejects new work and waits for in-flight work up to the timeout. It does not force-kill
  threads or tasks.
- Async schedule calculations run in a worker thread. The first calculation in `add()` remains
  synchronous.

### Metrics

```python
from omniutils.metrics import render_observer

text = render_observer(observer)
```

The renderer emits `omniutils_client_requests_total`, `omniutils_client_errors_total`,
`omniutils_client_duration_seconds`, and `omniutils_client_series_dropped_total`. Output is
sorted by metric and labels. Invalid control characters, reserved label overrides, and
numerically duplicate histogram buckets are rejected.

### Message reliability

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

- Delivery is at least once with a deduplication window, not exactly once.
- A failed handler releases its own deduplication marker so a redelivery can run again.
- If `add_once()` itself fails, the marker is not removed because the write result is uncertain.
- `RedisSeenStore` uses an ownership token and an atomic compare-and-delete script. A late cleanup
  cannot delete a newer marker. `MemorySeenStore` uses the same ownership rule in process.
- `RetryTopology` declares the main queue, TTL/DLX retry queues, and a dead-letter queue. It
  preserves message properties when republishing.

### Configuration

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

Precedence is dataclass defaults, then TOML, then environment variables. Only top-level dataclass
fields are bound. Environment variables use the uppercase field name with the configured prefix.

The process environment is ignored unless `env_prefix` or an explicit `environ` mapping is
provided. Conversion and validation errors do not retain raw input in the exception chain, and
`mask_secret()` does not reveal the value or its length.

### Atomic file writes

```python
from omniutils.files import atomic_write_text

atomic_write_text("state.json", payload, fsync=True, create_parents=True)
```

`atomic_write_text()` writes a temporary file in the target directory and replaces the target
with `os.replace()`. The default mode is `0o600`; Windows supports only part of the POSIX
permission model. The function rejects Windows reserved names, symlinks, and reparse points.
`fsync=True` increases durability and cost. Cross-filesystem moves are not supported.

### HTTP helpers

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

`paginate()` yields items and raises `PaginationError` if the cursor stops advancing or the page
limit is exceeded. Webhook verification uses `hmac.compare_digest` and requires the raw request
body. `idempotency_key_header()` generates a UUID4 when no key is supplied.

### Testing helpers

```python
from omniutils.testing import FakeClock, FaultInjector, RetryHarness

clock = FakeClock()
injector = FaultInjector(2, lambda: TimeoutError("temporary"))
```

`FakeClock` controls monotonic and wall-clock time without real sleeps. `FaultInjector` fails a
fixed number of calls before recovering. `RetryHarness` and `no_sleep_policy()` record backoff
without waiting.

## Performance

```bash
uv run python benchmarks/client_bench.py --iterations 100000
```

The benchmark covers CPU-only paths: singleton access, cache hits, rate limiting, observer
events, and clean-text escaping. It does not require network access.

Earlier measurements on Windows 10 with Python 3.12.10:

| Path | Before | After |
| :---: | :---: | :---: |
| Singleton access | 286.5 ns | 202.1 ns |
| `memoize` hit without kwargs | 1073.8 ns | 773.4 ns |
| Clean-text log escaping | 2218.7 ns | 180.8 ns |

These numbers are indicative, not a CI gate. Shared development machines introduce noise. Re-run
the benchmark on the target machine before using the results for capacity planning.

## Architecture

```text
utils  <-  infra  <-  client
             ^
cache / scheduler / metrics / config / files / testing
```

- `utils` contains pure functions and protocols and does not import higher layers.
- `infra` contains process-local primitives such as TTL cache, token bucket, bulkhead, and the
  distributed-limiter protocol.
- `client` combines drivers, pools, registries, retries, circuit breakers, and metrics.
- Top-level tools depend only on the standard library, `utils`, and `infra`. Redis cache support
  is supplied by `client.rds`, so `cache` does not import `client`.

| Path | Contents |
| :---: | :---: |
| `src/omniutils/enums.py` | String and integer enum bases |
| `src/omniutils/singleton.py` | Singleton metaclass, base class, and fork handling |
| `src/omniutils/wraps/` | Sync and async decorators |
| `src/omniutils/profiler/` | cProfile sessions and reports |
| `src/omniutils/utils/` | Validation, callable inspection, and log safety |
| `src/omniutils/infra/` | Local cache, rate limiting, bulkhead, and limiter protocol |
| `src/omniutils/cache/` | Tiered cache and single-flight loading |
| `src/omniutils/scheduler/` | Schedule expressions and sync/async schedulers |
| `src/omniutils/client/registry/` | Named client lifecycle management |
| `src/omniutils/client/httpx/` | HTTP client and helpers |
| `src/omniutils/client/sql/` | MySQL, PostgreSQL, and SQLite clients |
| `src/omniutils/client/rds/` | Redis client, cache, limiter, and deduplication |
| `src/omniutils/client/rmq/` | RabbitMQ client and retry topology |
| `src/omniutils/config.py` | TOML and environment configuration |
| `src/omniutils/files.py` | Atomic file writes |
| `src/omniutils/metrics.py` | Prometheus rendering |
| `src/omniutils/testing/` | FakeClock, FaultInjector, and RetryHarness |
| `tests/unit/` | Unit and regression tests |
| `tests/integration/` | Docker-based end-to-end tests |
| `tests/support/` | Test helpers |
| `benchmarks/` | CPU microbenchmarks |

## Development

```bash
git clone git@github.com:0xferdv/omniutils.git
cd omniutils
uv sync
```

### Checks

```bash
uv run ruff format --check src tests
uv run ruff check .
uv run mypy
uv run pytest --cov --cov-fail-under=60
```

CI runs the checks on Python 3.12, 3.13, and 3.14. The global coverage threshold is 60%, with
additional per-module thresholds for `utils`, `infra`, `client`, `profiler`, `singleton`, `wraps`,
`cache`, `scheduler`, `metrics`, `config`, `files`, and `testing`.

### Docker integration tests

```bash
docker compose up -d --wait
OMNIUTILS_VERIFY_DOCKER=1 uv run pytest -q tests/integration/test_docker_integration.py
docker compose down -v
```

On Windows PowerShell, set the environment variable with:

```powershell
$env:OMNIUTILS_VERIFY_DOCKER = "1"
```

| Service | Host port | Default credentials |
| :---: | :---: | :---: |
| HTTP (`go-httpbin`) | `18080` | None |
| MySQL | `13306` | `omniutils` / `omniutils` |
| PostgreSQL | `15432` | `omniutils` / `omniutils` |
| Redis | `16379` | No authentication |
| RabbitMQ | `15673` | `omniutils` / `omniutils` |

Integration tests are skipped unless `OMNIUTILS_VERIFY_DOCKER=1` is set. Service addresses can be
overridden with `OMNIUTILS_HTTP_URL` and the `OMNIUTILS_*_HOST` / `OMNIUTILS_*_PORT` variables.

### Contributing

Open an issue for larger changes before implementing them. Pull requests should include the
relevant checks, a regression test for new behavior, and documentation updates for public API or
behavior changes. Performance changes should include the machine, baseline, updated measurements,
and the regression-gate result.

### Packaging

```bash
uv build
```

The `uv_build` backend packages `src/omniutils`, including `py.typed`. Tests, benchmarks, and
other repository files are not included in the wheel.
