"""fork 后线程原语重建的回归测试.

POSIX fork 出的子进程只保留调用 fork 的线程；父进程其它线程在 fork 瞬间
持有的锁不会随进程复制而释放，子进程继续使用会永久阻塞. 这里直接调用
`_reset_after_fork()` 复现子进程重置路径：平台不支持 fork 时也能验证语义.
"""

from __future__ import annotations

from omniutils.client.resilience import CircuitBreaker, CircuitConfig, CircuitState
from omniutils.infra._fork import _reset_after_fork
from omniutils.infra.bulkhead import Bulkhead
from omniutils.infra.cache import TTLCache
from omniutils.infra.rate_limit import TokenBucket


def test_ttlcache_resets_lock_and_keeps_entries() -> None:
    """一级缓存/通用缓存重建锁，条目数据在子进程中保留."""
    cache = TTLCache(8, None)
    cache.set("k", "v")
    old_lock = cache._lock
    old_lock.acquire()  # 模拟 fork 瞬间父进程线程正持有锁
    try:
        _reset_after_fork()
        assert cache._lock is not old_lock
    finally:
        old_lock.release()
    assert cache.get("k") == (True, "v")


def test_token_bucket_resets_lock() -> None:
    """令牌桶重建锁，已消耗的令牌状态保留."""
    bucket = TokenBucket(1, 1.0)
    assert bucket.acquire() == 0.0
    old_lock = bucket._lock
    old_lock.acquire()
    try:
        _reset_after_fork()
        assert bucket._lock is not old_lock
    finally:
        old_lock.release()
    # 桶已空，新锁下仍按状态返回等待时间而不是再次取到令牌.
    assert bucket.acquire() > 0.0


def test_bulkhead_resets_condition_and_releases_inherited_slots() -> None:
    """并发隔离重建条件变量，并归还父进程持有的名额."""
    bulkhead = Bulkhead(1)
    bulkhead._acquire_slot()
    old_condition = bulkhead._condition
    old_condition.acquire()
    try:
        _reset_after_fork()
        assert bulkhead._condition is not old_condition
    finally:
        old_condition.release()
    assert bulkhead.stats().active == 0
    with bulkhead.acquire():
        pass


def test_circuit_breaker_resets_lock_and_probe_slots() -> None:
    """熔断器重建锁，父进程在途的半开探测名额被释放."""
    breaker = CircuitBreaker(CircuitConfig(recovery_timeout=30.0))
    breaker._clock = lambda: 1000.0
    breaker._state = CircuitState.OPEN
    breaker._opened_at = 0.0
    breaker.before_call()  # 冷却已过 → 进入半开并占用唯一探测名额
    assert breaker.snapshot()["half_open_calls"] == 1
    old_lock = breaker._lock
    old_lock.acquire()
    try:
        _reset_after_fork()
        assert breaker._lock is not old_lock
    finally:
        old_lock.release()
    assert breaker.snapshot()["half_open_calls"] == 0
    # 名额已释放，子进程可以继续探测而不是永久卡在半开.
    breaker.before_call()
