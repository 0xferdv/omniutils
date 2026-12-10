"""infra 层缓存与令牌桶的回归测试."""

from __future__ import annotations

from typing import Any, cast

import pytest

from omniutils.infra import CacheInfo, TokenBucket, TTLCache


def test_ttlcache_evicts_least_recently_used() -> None:
    """超过容量时淘汰最久未使用的条目."""
    cache: TTLCache = TTLCache(maxsize=2, ttl=None)
    cache.set("a", 1)
    cache.set("b", 2)
    assert cache.get("a") == (True, 1)
    cache.set("c", 3)
    assert cache.get("b") == (False, None)
    assert cache.get("a") == (True, 1)


def test_ttlcache_expires_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    """超过 TTL 的条目在读取时失效."""
    now = [100.0]
    monkeypatch.setattr("omniutils.infra.cache.time.monotonic", lambda: now[0])
    cache: TTLCache = TTLCache(maxsize=None, ttl=5)
    cache.set("k", 1)
    now[0] += 6
    assert cache.get("k") == (False, None)


def test_ttlcache_info_counts_hits_and_misses() -> None:
    """cache_info 统计命中、未命中与当前条目数."""
    cache: TTLCache = TTLCache(maxsize=4, ttl=None)
    cache.set("k", 1)
    assert cache.get("k") == (True, 1)
    assert cache.get("missing") == (False, None)
    assert cache.info() == CacheInfo(hits=1, misses=1, curr_size=1, maxsize=4)
    cache.clear()
    assert cache.info().curr_size == 0


def test_ttlcache_delete_removes_entry_without_touching_stats() -> None:
    """delete 只移除条目，不把显式失效计入未命中."""
    cache: TTLCache = TTLCache(maxsize=4, ttl=None)
    cache.set("k", 1)
    assert cache.delete("k") is True
    assert cache.delete("k") is False
    assert cache.get("k") == (False, None)
    assert cache.info() == CacheInfo(hits=0, misses=1, curr_size=0, maxsize=4)


def test_token_bucket_allows_burst_then_reports_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    """容量用完后返回等待时间，补充后恢复放行."""
    now = [0.0]
    monkeypatch.setattr("omniutils.infra.rate_limit.time.monotonic", lambda: now[0])
    bucket = TokenBucket(2, 1.0)
    assert bucket.acquire() == 0.0
    assert bucket.acquire() == 0.0
    assert bucket.acquire() == pytest.approx(0.5)
    now[0] += 0.5
    assert bucket.acquire() == 0.0


def test_ttlcache_sweep_removes_expired_entries_incrementally(monkeypatch: pytest.MonkeyPatch) -> None:
    """过期清扫只处理过期条目，不触碰未过期部分，过期顺序表与数据表保持同步."""
    now = [0.0]
    monkeypatch.setattr("omniutils.infra.cache.time.monotonic", lambda: now[0])
    cache: TTLCache = TTLCache(maxsize=None, ttl=10)
    for index in range(100):
        cache.set(index, index)
    now[0] = 5.0
    for index in range(100, 200):
        cache.set(index, index)
    now[0] = 12.0
    for index in range(200, 300):
        cache.set(index, index)
    assert all(index not in cache._data for index in range(100))
    assert all(index in cache._data for index in range(100, 300))
    assert len(cache._expiry) == len(cache._data)


def test_ttlcache_overwrite_replaces_expiry_record(monkeypatch: pytest.MonkeyPatch) -> None:
    """同一 key 覆盖写入后按新过期时刻存活，旧记录不会误删新条目."""
    now = [0.0]
    monkeypatch.setattr("omniutils.infra.cache.time.monotonic", lambda: now[0])
    cache: TTLCache = TTLCache(maxsize=None, ttl=10)
    cache.set("k", 1)
    now[0] = 6.0
    cache.set("k", 2)
    now[0] = 11.0
    for index in range(64):
        cache.set(("f", index), index)
    assert cache.get("k") == (True, 2)
    assert len(cache._expiry) == len(cache._data)


def test_ttlcache_expiry_table_tracks_delete_eviction_and_clear(monkeypatch: pytest.MonkeyPatch) -> None:
    """delete、LRU 淘汰与 clear 同步清理过期顺序表，不残留记录."""
    now = [0.0]
    monkeypatch.setattr("omniutils.infra.cache.time.monotonic", lambda: now[0])
    cache: TTLCache = TTLCache(maxsize=2, ttl=10)
    cache.set("a", 1)
    cache.set("b", 2)
    assert cache.delete("a") is True
    assert "a" not in cache._expiry
    cache.set("c", 3)
    cache.set("d", 4)
    assert "b" not in cache._expiry
    assert len(cache._expiry) == len(cache._data) == 2
    now[0] = 11.0
    assert cache.get("c") == (False, None)
    assert "c" not in cache._expiry
    cache.clear()
    assert cache._expiry == {}
    assert cache._data == {}


def test_ttlcache_rejects_invalid_bounds() -> None:
    """容量与 TTL 的非法取值在构造期拒绝."""
    with pytest.raises(ValueError):
        TTLCache(maxsize=0, ttl=None)
    with pytest.raises(ValueError):
        TTLCache(maxsize=None, ttl=0)
    with pytest.raises(ValueError):
        TTLCache(maxsize=None, ttl=float("nan"))
    with pytest.raises(ValueError):
        TTLCache(maxsize=None, ttl=float("inf"))
    with pytest.raises(ValueError):
        TTLCache(maxsize=True, ttl=None)
    with pytest.raises(ValueError):
        TTLCache(maxsize=cast("Any", 1.5), ttl=None)


def test_token_bucket_rejects_invalid_bounds() -> None:
    """桶容量与周期必须为正，且禁止 bool / 非有限值."""
    with pytest.raises(ValueError):
        TokenBucket(calls=0, period=1.0)
    with pytest.raises(ValueError):
        TokenBucket(calls=1, period=0)
    with pytest.raises(ValueError):
        TokenBucket(calls=1, period=float("nan"))
    with pytest.raises(ValueError):
        TokenBucket(calls=1, period=float("inf"))
    with pytest.raises(ValueError):
        TokenBucket(calls=True, period=1.0)
    with pytest.raises(ValueError):
        TokenBucket(calls=cast("Any", 1.5), period=1.0)
