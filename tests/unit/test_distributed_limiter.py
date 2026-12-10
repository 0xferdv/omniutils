"""分布式限流器的 Lua 参数、故障策略与并发配额测试.

不连接真实 Redis：用假 eval 捕获脚本参数并模拟原子令牌桶；
真实 Lua 由 Docker 集成测试覆盖.
"""

from __future__ import annotations

import asyncio
import math
import threading
from typing import Any

import pytest

from omniutils.client.errors import (
    ClientConfigError,
    ClientConnectionError,
    ClientOperationError,
    ClientPoolExhaustedError,
    ClientStateError,
)
from omniutils.client.rds.aio import RdsAsyncClient
from omniutils.client.rds.client import RdsClient
from omniutils.client.rds.limit import (
    _RATE_LIMIT_SCRIPT,
    AsyncRedisDistributedLimiter,
    DistributedLimitStats,
    RedisDistributedLimiter,
)
from omniutils.client.rds.meta import RdsMeta
from omniutils.infra.limiter import DistributedLimiter


class _RecordingLogger:
    """记录 WARNING，验证故障降级可观测."""

    def __init__(self) -> None:
        self.warnings: list[str] = []

    def warning(self, message: str, *args: Any) -> None:
        self.warnings.append(message % args if args else message)


class _ScriptedSyncEval:
    """返回固定脚本结果或固定异常的同步假客户端."""

    def __init__(self, result: int = 0, error: Exception | None = None) -> None:
        self.result = result
        self.error = error
        self.calls: list[tuple[str, int, tuple[Any, ...]]] = []
        self.retries: list[bool | None] = []

    def eval(self, script: str, numkeys: int, *args: Any, retry: bool | None = None) -> Any:
        """记录参数后返回预设结果或抛出预设异常."""
        self.calls.append((script, numkeys, args))
        self.retries.append(retry)
        if self.error is not None:
            raise self.error
        return self.result


class _BucketSyncEval:
    """确定性的原子令牌桶，用于验证并发总放行量.

    时间由 limiter 传入；测试固定时钟后不再补充令牌，
    所有并发线程共享同一份状态并由锁串行化.
    """

    def __init__(self) -> None:
        self._state: dict[str, tuple[float, int]] = {}
        self._lock = threading.Lock()

    def eval(self, script: str, numkeys: int, *args: Any, retry: bool | None = None) -> Any:
        """按传入参数执行与 Lua 等价的令牌桶计算."""
        key = str(args[0])
        capacity = float(args[1])
        rate = float(args[2])
        now = int(args[3])
        cost = int(args[4])
        with self._lock:
            tokens, ts = self._state.get(key, (capacity, now))
            if now > ts:
                tokens = min(capacity, tokens + (now - ts) * rate / 1000.0)
                ts = now
            if tokens >= cost:
                tokens -= cost
                wait_ms = 0
            else:
                wait_ms = max(1, math.ceil((cost - tokens) * 1000.0 / rate))
            self._state[key] = (tokens, ts)
            return wait_ms


class _ScriptedAsyncEval:
    """返回固定脚本结果或固定异常的异步假客户端."""

    def __init__(self, result: int = 0, error: Exception | None = None) -> None:
        self.result = result
        self.error = error
        self.calls: list[tuple[str, int, tuple[Any, ...]]] = []
        self.retries: list[bool | None] = []

    async def aeval(self, script: str, numkeys: int, *args: Any, retry: bool | None = None) -> Any:
        """记录参数后返回预设结果或抛出预设异常."""
        self.calls.append((script, numkeys, args))
        self.retries.append(retry)
        if self.error is not None:
            raise self.error
        return self.result


class _BucketAsyncEval:
    """异步假客户端；单事件循环内无需额外锁."""

    def __init__(self) -> None:
        self._state: dict[str, tuple[float, int]] = {}

    async def aeval(self, script: str, numkeys: int, *args: Any, retry: bool | None = None) -> Any:
        """按传入参数执行与 Lua 等价的令牌桶计算."""
        key = str(args[0])
        capacity = float(args[1])
        rate = float(args[2])
        now = int(args[3])
        cost = int(args[4])
        tokens, ts = self._state.get(key, (capacity, now))
        if now > ts:
            tokens = min(capacity, tokens + (now - ts) * rate / 1000.0)
            ts = now
        if tokens >= cost:
            tokens -= cost
            wait_ms = 0
        else:
            wait_ms = max(1, math.ceil((cost - tokens) * 1000.0 / rate))
        self._state[key] = (tokens, ts)
        return wait_ms


def _limiter(
    client: Any,
    *,
    capacity: int = 10,
    refill_rate: float = 2.0,
    **kwargs: Any,
) -> RedisDistributedLimiter:
    """构造带假时钟的同步限流器，减少重复样板."""
    kwargs.setdefault("clock", lambda: 1000.0)
    return RedisDistributedLimiter(client, capacity=capacity, refill_rate=refill_rate, **kwargs)


def _async_limiter(
    client: Any,
    *,
    capacity: int = 10,
    refill_rate: float = 2.0,
    **kwargs: Any,
) -> AsyncRedisDistributedLimiter:
    """构造带假时钟的异步限流器."""
    kwargs.setdefault("clock", lambda: 1000.0)
    return AsyncRedisDistributedLimiter(client, capacity=capacity, refill_rate=refill_rate, **kwargs)


def test_protocol_is_importable() -> None:
    """协议可独立导入，Redis 实现结构上满足它."""
    limiter: DistributedLimiter = _limiter(_ScriptedSyncEval())
    assert limiter.try_acquire("k") == 0.0


def test_rate_limit_script_recovers_from_missing_timestamp() -> None:
    """只剩 tokens 没有 ts 的脏数据必须按新桶自愈, 不能比较 number 与 nil."""
    assert "if tokens == nil or ts == nil then" in _RATE_LIMIT_SCRIPT


def test_sync_limiter_passes_lua_arguments() -> None:
    """脚本收到容量、速率、毫秒时间戳、消耗量与 TTL."""
    client = _ScriptedSyncEval(result=0)
    limiter = _limiter(client, capacity=10, refill_rate=2.0, namespace="quota", key_ttl_margin=30.0)

    assert limiter.try_acquire("tenant:a", cost=2) == 0.0

    script, numkeys, args = client.calls[0]
    assert "HGET" in script
    assert "PEXPIRE" in script
    assert numkeys == 1
    assert args == ("quota:tenant:a", 10, 2.0, 1_000_000, 2, 35_000)
    assert limiter.stats() == DistributedLimitStats(
        allowed=1,
        denied=0,
        errors=0,
        fail_open=0,
        fail_closed=0,
    )


def test_sync_limiter_returns_wait_seconds() -> None:
    """脚本返回毫秒时换算成秒并计入 denied."""
    limiter = _limiter(_ScriptedSyncEval(result=1500))

    assert limiter.try_acquire("k") == 1.5
    stats = limiter.stats()
    assert stats.allowed == 0
    assert stats.denied == 1


def test_sync_limiter_fail_open_counts_and_warns() -> None:
    """默认故障放行：返回 0，计数 errors/fail_open 并写 WARNING."""
    logger = _RecordingLogger()
    limiter = _limiter(_ScriptedSyncEval(error=ClientConnectionError("down")), logger=logger)

    assert limiter.try_acquire("k") == 0.0

    stats = limiter.stats()
    assert stats.errors == 1
    assert stats.fail_open == 1
    assert stats.fail_closed == 0
    assert stats.allowed == 0
    assert len(logger.warnings) == 1
    assert "fail_open=True" in logger.warnings[0]


def test_sync_limiter_fail_closed_denies() -> None:
    """fail_closed 时故障返回正等待值并单独计数."""
    logger = _RecordingLogger()
    limiter = _limiter(
        _ScriptedSyncEval(error=ClientConnectionError("down")),
        fail_open=False,
        logger=logger,
    )

    wait = limiter.try_acquire("k")

    assert wait > 0
    stats = limiter.stats()
    assert stats.errors == 1
    assert stats.fail_closed == 1
    assert stats.fail_open == 0
    assert "fail_open=False" in logger.warnings[0]


def test_sync_limiter_disables_retry_for_non_idempotent_script() -> None:
    """Lua 扣减不是幂等的：连接错误时重试会重复扣令牌，必须禁用写重试."""
    client = _ScriptedSyncEval()
    limiter = _limiter(client)

    limiter.try_acquire("k")

    assert client.retries == [False]


def test_sync_limiter_treats_pool_exhaustion_as_local_pressure() -> None:
    """本地连接池耗尽不是后端故障：单独记录告警，不伪装成 Redis 不可用."""
    logger = _RecordingLogger()
    limiter = _limiter(_ScriptedSyncEval(error=ClientPoolExhaustedError("pool")), logger=logger)

    assert limiter.try_acquire("k") == 0.0

    assert "local pool exhausted" in logger.warnings[0]
    assert "backend failure" not in logger.warnings[0]


def test_sync_limiter_does_not_fail_open_on_non_backend_errors() -> None:
    """状态与命令错误属于调用方/实现缺陷，不能被当作后端故障静默放行."""
    for error in (ClientOperationError("script failed"), ClientStateError("closed")):
        logger = _RecordingLogger()
        limiter = _limiter(_ScriptedSyncEval(error=error), logger=logger)

        with pytest.raises(type(error)):
            limiter.try_acquire("tenant-secret")

        stats = limiter.stats()
        assert stats.errors == 0
        assert stats.fail_open == 0
        assert logger.warnings == [] or all("tenant-secret" not in line for line in logger.warnings)


def test_sync_limiter_logs_key_digest_instead_of_raw_key() -> None:
    """故障日志只记录键摘要，避免业务标识进入日志."""
    logger = _RecordingLogger()
    limiter = _limiter(_ScriptedSyncEval(error=ClientConnectionError("down")), logger=logger)

    assert limiter.try_acquire("user:alice@example.com") == 0.0

    assert "key_digest=" in logger.warnings[0]
    assert "alice@example.com" not in logger.warnings[0]


async def test_async_limiter_disables_retry_and_handles_pool_exhaustion() -> None:
    """异步脚本同样禁用重试；本地池耗尽单独归类."""
    client = _ScriptedAsyncEval()
    limiter = _async_limiter(client)
    assert await limiter.try_acquire("k") == 0.0
    assert client.retries == [False]

    logger = _RecordingLogger()
    exhausted = _async_limiter(_ScriptedAsyncEval(error=ClientPoolExhaustedError("pool")), logger=logger)
    assert await exhausted.try_acquire("k") == 0.0
    assert "local pool exhausted" in logger.warnings[0]


async def test_async_limiter_does_not_fail_open_on_non_backend_errors() -> None:
    """异步实现同样只对后端可用性错误降级."""
    limiter = _async_limiter(_ScriptedAsyncEval(error=ClientOperationError("script failed")))

    with pytest.raises(ClientOperationError):
        await limiter.try_acquire("k")

    assert limiter.stats().errors == 0


def test_sync_concurrent_grants_do_not_exceed_capacity() -> None:
    """并发 50 次、容量 10、冻结时钟时恰好放行 10 次."""
    limiter = _limiter(_BucketSyncEval(), capacity=10, refill_rate=1.0)
    barrier = threading.Barrier(50)
    results: list[float] = []
    results_lock = threading.Lock()

    def worker() -> None:
        barrier.wait()
        wait = limiter.try_acquire("shared")
        with results_lock:
            results.append(wait)

    threads = [threading.Thread(target=worker) for _ in range(50)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)
        assert not thread.is_alive()

    assert results.count(0.0) == 10
    stats = limiter.stats()
    assert stats.allowed == 10
    assert stats.denied == 40


def test_sync_limiter_validates_parameters() -> None:
    """容量、速率、消耗量、键与时钟在本地校验."""
    with pytest.raises(ClientConfigError):
        RedisDistributedLimiter(_ScriptedSyncEval(), capacity=0, refill_rate=1.0)
    with pytest.raises(ClientConfigError):
        RedisDistributedLimiter(_ScriptedSyncEval(), capacity=1, refill_rate=0.0)
    with pytest.raises(ClientConfigError):
        _limiter(_ScriptedSyncEval()).try_acquire("k", cost=0)
    with pytest.raises(ClientConfigError):
        _limiter(_ScriptedSyncEval(), capacity=1).try_acquire("k", cost=2)
    with pytest.raises(ClientConfigError):
        _limiter(_ScriptedSyncEval()).try_acquire("")
    with pytest.raises(ClientConfigError):
        _limiter(_ScriptedSyncEval()).try_acquire("k\n")
    with pytest.raises(ClientConfigError):
        RedisDistributedLimiter(_ScriptedSyncEval(), capacity=1, refill_rate=1.0, namespace="")
    with pytest.raises(ClientConfigError):
        RedisDistributedLimiter(_ScriptedSyncEval(), capacity=1, refill_rate=1.0, clock=cast_clock())
    bad_flag: Any = 1
    with pytest.raises(ClientConfigError):
        RedisDistributedLimiter(_ScriptedSyncEval(), capacity=1, refill_rate=1.0, fail_open=bad_flag)


def cast_clock() -> Any:
    """返回不可调用的假时钟，用于验证构造期校验."""
    return 1


def test_key_ttl_upper_bound_is_enforced() -> None:
    """补满时间超过 30 天时拒绝构造，避免键长期占用内存."""
    with pytest.raises(ClientConfigError, match="exceeds the limit"):
        RedisDistributedLimiter(
            _ScriptedSyncEval(),
            capacity=1,
            refill_rate=1e-7,
            key_ttl_margin=0.0,
        )


async def test_async_limiter_passes_lua_arguments() -> None:
    """异步实现传入与同步实现一致的脚本参数."""
    client = _ScriptedAsyncEval(result=0)
    limiter = _async_limiter(client, capacity=10, refill_rate=2.0, namespace="quota", key_ttl_margin=30.0)

    assert await limiter.try_acquire("tenant:a", cost=2) == 0.0

    script, numkeys, args = client.calls[0]
    assert "PEXPIRE" in script
    assert numkeys == 1
    assert args == ("quota:tenant:a", 10, 2.0, 1_000_000, 2, 35_000)


async def test_async_limiter_returns_wait_seconds() -> None:
    """异步脚本返回毫秒时换算成秒并计入 denied."""
    limiter = _async_limiter(_ScriptedAsyncEval(result=2500))

    assert await limiter.try_acquire("k") == 2.5
    assert limiter.stats().denied == 1


async def test_async_limiter_fail_open_and_closed() -> None:
    """异步故障策略与同步版本一致."""
    open_logger = _RecordingLogger()
    open_limiter = _async_limiter(
        _ScriptedAsyncEval(error=ClientConnectionError("down")),
        logger=open_logger,
    )
    assert await open_limiter.try_acquire("k") == 0.0
    assert open_limiter.stats().fail_open == 1

    closed_logger = _RecordingLogger()
    closed_limiter = _async_limiter(
        _ScriptedAsyncEval(error=ClientConnectionError("down")),
        fail_open=False,
        logger=closed_logger,
    )
    assert await closed_limiter.try_acquire("k") > 0
    assert closed_limiter.stats().fail_closed == 1


async def test_async_concurrent_grants_do_not_exceed_capacity() -> None:
    """并发 50 个任务、容量 10、冻结时钟时恰好放行 10 次."""
    limiter = _async_limiter(_BucketAsyncEval(), capacity=10, refill_rate=1.0)

    results = await asyncio.gather(*(limiter.try_acquire("shared") for _ in range(50)))

    assert results.count(0.0) == 10
    stats = limiter.stats()
    assert stats.allowed == 10
    assert stats.denied == 40


async def test_async_limiter_validates_parameters() -> None:
    """异步实现的本地校验与同步版本一致."""
    with pytest.raises(ClientConfigError):
        AsyncRedisDistributedLimiter(_ScriptedAsyncEval(), capacity=0, refill_rate=1.0)
    with pytest.raises(ClientConfigError):
        await _async_limiter(_ScriptedAsyncEval()).try_acquire("k", cost=0)


class _FakeRedisDriver:
    """只实现 `eval` 的同步 redis 驱动替身."""

    def __init__(self, result: Any = 0) -> None:
        self.result = result
        self.calls: list[tuple[str, int, tuple[Any, ...]]] = []

    def eval(self, script: str, numkeys: int, *args: Any) -> Any:
        """记录脚本调用并返回预设结果."""
        self.calls.append((script, numkeys, args))
        return self.result


class _FakeAsyncRedisDriver:
    """只实现异步 `eval` 的 redis 驱动替身."""

    def __init__(self, result: Any = 0) -> None:
        self.result = result
        self.calls: list[tuple[str, int, tuple[Any, ...]]] = []

    async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
        """记录脚本调用并返回预设结果."""
        self.calls.append((script, numkeys, args))
        return self.result


def _rds_meta() -> RdsMeta:
    """构造带统一前缀的 Redis 配置."""
    return RdsMeta(host="localhost", port=6379, db=0, password="", key_prefix="app:")


def test_rds_eval_prefixes_only_keys() -> None:
    """前 numkeys 个参数加前缀，其余脚本参数保持原样."""
    driver = _FakeRedisDriver(result=7)
    client = RdsClient(_rds_meta(), client=driver)

    assert client.eval("return ARGV[1]", 2, "k1", b"k2", "v1") == 7

    script, numkeys, args = driver.calls[0]
    assert script == "return ARGV[1]"
    assert numkeys == 2
    assert args == ("app:k1", b"app:k2", "v1")


def test_rds_eval_validates_arguments() -> None:
    """空脚本、非法 numkeys、参数不足或非标量在本地拒绝."""
    client = RdsClient(_rds_meta(), client=_FakeRedisDriver())

    with pytest.raises(ClientConfigError):
        client.eval("", 0)
    with pytest.raises(ClientConfigError):
        client.eval("return 1", -1)
    with pytest.raises(ClientConfigError):
        client.eval("return 1", 2, "only-key")
    with pytest.raises(ClientConfigError):
        client.eval("return 1", 0, {"bad": "value"})
    # 非字符串键在加前缀之前校验，不能被 `key_prefix` 转成字符串后绕过.
    with pytest.raises(ClientConfigError):
        client.eval("return 1", 1, {"bad": "key"})


async def test_async_rds_aeval_prefixes_only_keys() -> None:
    """异步 aeval 的前缀语义与同步 eval 一致."""
    driver = _FakeAsyncRedisDriver(result=9)
    client = RdsAsyncClient(_rds_meta(), client=driver)

    assert await client.aeval("return ARGV[1]", 1, "k", "v") == 9

    script, numkeys, args = driver.calls[0]
    assert script == "return ARGV[1]"
    assert numkeys == 1
    assert args == ("app:k", "v")


async def test_async_rds_aeval_validates_arguments() -> None:
    """异步 aeval 的本地校验与同步版本一致."""
    client = RdsAsyncClient(_rds_meta(), client=_FakeAsyncRedisDriver())

    with pytest.raises(ClientConfigError):
        await client.aeval("", 0)
    with pytest.raises(ClientConfigError):
        await client.aeval("return 1", 2, "only-key")
    with pytest.raises(ClientConfigError):
        await client.aeval("return 1", 1, {"bad": "key"})
