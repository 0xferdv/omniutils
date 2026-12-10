"""两级缓存的同步/异步回归测试：单飞、降级、负缓存、TTL 与失效."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any, cast

import pytest

from omniutils.cache import AsyncTieredCache, CacheStats, TieredCache
from omniutils.cache.aio import _AsyncFlight, _AsyncKeyLockTable
from omniutils.cache.store import _REMOTE_NONE
from omniutils.cache.tiered import _Flight, _KeyLock, _KeyLockTable
from omniutils.infra.cache import TTLCache


class MemoryStore:
    """测试用同步远程存储，可注入读/写/删失败."""

    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.reads: list[list[str]] = []
        self.writes: list[tuple[dict[str, bytes], float]] = []
        self.deletes: list[list[str]] = []
        self.fail_get: Exception | None = None
        self.fail_set: Exception | None = None
        self.fail_delete: Exception | None = None

    def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
        self.reads.append(list(keys))
        if self.fail_get is not None:
            raise self.fail_get
        return [self.data.get(key) for key in keys]

    def set(self, values: Mapping[str, bytes], *, ttl: float) -> None:
        if self.fail_set is not None:
            raise self.fail_set
        self.writes.append((dict(values), ttl))
        self.data.update(values)

    def delete(self, keys: Sequence[str]) -> None:
        if self.fail_delete is not None:
            raise self.fail_delete
        self.deletes.append(list(keys))
        for key in keys:
            self.data.pop(key, None)


class BlockingSyncStore(MemoryStore):
    """远程读先取旧值再阻塞，用于复现跨 invalidate 的回填."""

    def __init__(self) -> None:
        super().__init__()
        self.entered = threading.Event()
        self.release = threading.Event()

    def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
        result = super().get_many(keys)
        self.entered.set()
        assert self.release.wait(2.0)
        return result


class BlockingSetStore(MemoryStore):
    """指定 key 的远程写阻塞，用于验证不同 key 的回填互不阻塞."""

    def __init__(self) -> None:
        super().__init__()
        self.blocked_key: str | None = None
        self.set_entered = threading.Event()
        self.set_release = threading.Event()

    def set(self, values: Mapping[str, bytes], *, ttl: float) -> None:
        key = next(iter(values))
        if key == self.blocked_key:
            self.set_entered.set()
            assert self.set_release.wait(2.0)
        super().set(values, ttl=ttl)


class AsyncMemoryStore:
    """测试用异步远程存储，可注入读/写/删失败."""

    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.reads: list[list[str]] = []
        self.writes: list[tuple[dict[str, bytes], float]] = []
        self.deletes: list[list[str]] = []
        self.fail_get: Exception | None = None
        self.fail_set: Exception | None = None
        self.fail_delete: Exception | None = None

    async def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
        self.reads.append(list(keys))
        if self.fail_get is not None:
            raise self.fail_get
        return [self.data.get(key) for key in keys]

    async def set(self, values: Mapping[str, bytes], *, ttl: float) -> None:
        if self.fail_set is not None:
            raise self.fail_set
        self.writes.append((dict(values), ttl))
        self.data.update(values)

    async def delete(self, keys: Sequence[str]) -> None:
        if self.fail_delete is not None:
            raise self.fail_delete
        self.deletes.append(list(keys))
        for key in keys:
            self.data.pop(key, None)


class BlockingAsyncStore(AsyncMemoryStore):
    """异步远程读先取旧值再阻塞，用于复现跨 invalidate 的回填."""

    def __init__(self) -> None:
        super().__init__()
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
        result = await super().get_many(keys)
        self.entered.set()
        await self.release.wait()
        return result


class BlockingSetAsyncStore(AsyncMemoryStore):
    """指定 key 的异步远程写阻塞，用于验证不同 key 的回填互不阻塞."""

    def __init__(self) -> None:
        super().__init__()
        self.blocked_key: str | None = None
        self.set_entered = asyncio.Event()
        self.set_release = asyncio.Event()

    async def set(self, values: Mapping[str, bytes], *, ttl: float) -> None:
        key = next(iter(values))
        if key == self.blocked_key:
            self.set_entered.set()
            await self.set_release.wait()
        await super().set(values, ttl=ttl)


class BlockingDeleteStore(MemoryStore):
    """远程删除阻塞，用于复现“失效窗口内开始的远程读”."""

    def __init__(self) -> None:
        super().__init__()
        self.delete_entered = threading.Event()
        self.delete_release = threading.Event()

    def delete(self, keys: Sequence[str]) -> None:
        self.delete_entered.set()
        assert self.delete_release.wait(2.0)
        super().delete(keys)


class BlockingDeleteAsyncStore(AsyncMemoryStore):
    """异步远程删除阻塞，用于复现异步路径的失效窗口."""

    def __init__(self) -> None:
        super().__init__()
        self.delete_entered = asyncio.Event()
        self.delete_release = asyncio.Event()

    async def delete(self, keys: Sequence[str]) -> None:
        self.delete_entered.set()
        await self.delete_release.wait()
        await super().delete(keys)


def _wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
    """有界等待同步条件成立；超时直接失败，不把它当成功."""
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("condition was not met before timeout")
        time.sleep(0.001)


async def _await_until(predicate: Callable[[], bool], limit: float = 2.0) -> None:
    """有界等待异步条件成立；只让出事件循环，不依赖固定 sleep 时长."""

    async def _poll() -> None:
        while not predicate():  # noqa: ASYNC110 - 测试轮询内部计数，没有可等待的事件
            await asyncio.sleep(0)

    async with asyncio.timeout(limit):
        await _poll()


def test_stats_accounting_for_tiers() -> None:
    """一级、二级与 loader 的命中分别计数，且写回一级."""
    store = MemoryStore()
    store.data["remote"] = b"from-remote"
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
    )

    def loader(key: str) -> bytes:
        assert key == "local"
        return b"from-loader"

    assert cache.get_or_load("remote", loader) == b"from-remote"
    assert cache.get_or_load("remote", loader) == b"from-remote"
    assert cache.get_or_load("local", loader) == b"from-loader"
    stats = cache.stats()
    assert isinstance(stats, CacheStats)
    assert stats.hits == 2
    assert stats.local_hits == 1
    assert stats.remote_hits == 1
    assert stats.misses == 1
    assert stats.loads == 1
    assert stats.in_flight == 0


def test_loader_result_written_to_both_tiers_with_remote_ttl() -> None:
    """loader 结果按 remote_ttl 写入二级，并写回一级."""
    store = MemoryStore()
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=20.0,
    )

    assert cache.get_or_load("k", lambda key: b"value") == b"value"
    assert store.writes == [({"k": b"value"}, 20.0)]
    assert cache.get_or_load("k", lambda key: b"other") == b"value"
    assert cache.stats().local_hits == 1


def test_singleflight_runs_loader_once() -> None:
    """同一 key 的并发调用只执行一次 loader，其余调用等待共享结果."""
    cache = TieredCache(local=TTLCache(32, None), local_ttl=60.0, remote_ttl=60.0)
    workers = 8
    started = threading.Event()
    release = threading.Event()
    barrier = threading.Barrier(workers)
    calls = 0
    calls_lock = threading.Lock()
    results: list[bytes | None] = []
    errors: list[BaseException] = []

    def loader(key: str) -> bytes:
        nonlocal calls
        assert key == "k"
        with calls_lock:
            calls += 1
        started.set()
        assert release.wait(2.0)
        return b"value"

    def worker() -> None:
        try:
            barrier.wait(timeout=2.0)
            results.append(cache.get_or_load("k", loader))
        except BaseException as err:  # noqa: BLE001 - 测试需要记录线程内异常
            errors.append(err)

    threads = [threading.Thread(target=worker) for _ in range(workers)]
    for thread in threads:
        thread.start()
    assert started.wait(2.0)
    _wait_until(lambda: cache.stats().singleflight_waits == workers - 1)
    release.set()
    for thread in threads:
        thread.join(timeout=2.0)
    assert all(not thread.is_alive() for thread in threads)
    assert errors == []
    assert calls == 1
    assert results == [b"value"] * workers
    stats = cache.stats()
    assert stats.loads == 1
    assert stats.singleflight_waits == workers - 1
    assert stats.misses == workers
    assert stats.rejected == 0


def test_concurrent_cold_misses_coalesce_remote_read() -> None:
    """本地冷启动时并发调用只打一次远端读，等待者共享同一份结果."""
    store = BlockingSyncStore()
    store.data["k"] = b"remote"
    cache = TieredCache(local=TTLCache(8, None), remote=store, local_ttl=60.0, remote_ttl=60.0)
    results: list[bytes | None] = []
    errors: list[BaseException] = []

    def read() -> None:
        try:
            results.append(cache.get_or_load("k", lambda key: b"loader"))
        except BaseException as err:  # noqa: BLE001 - 测试需要记录线程内异常
            errors.append(err)

    first = threading.Thread(target=read)
    first.start()
    assert store.entered.wait(2.0)
    second = threading.Thread(target=read)
    second.start()
    _wait_until(lambda: cache.stats().singleflight_waits == 1)
    # 第二个调用加入了在途读，不应再触发一次远程读.
    assert len(store.reads) == 1
    store.release.set()
    first.join(timeout=2.0)
    second.join(timeout=2.0)
    assert not first.is_alive()
    assert not second.is_alive()
    assert errors == []
    assert results == [b"remote", b"remote"]
    stats = cache.stats()
    assert stats.loads == 0
    assert stats.remote_hits == 1


def test_waiter_timeout_does_not_stop_leader() -> None:
    """等待者超时只影响自己，leader 仍继续加载并返回结果."""
    cache = TieredCache(
        local=TTLCache(16, None),
        local_ttl=60.0,
        remote_ttl=60.0,
        load_timeout=0.05,
    )
    started = threading.Event()
    release = threading.Event()
    leader_results: list[bytes | None] = []

    def loader(key: str) -> bytes:
        started.set()
        assert release.wait(2.0)
        return b"value"

    def other(key: str) -> bytes | None:
        raise AssertionError("waiter must not run loader")

    def run_leader() -> None:
        leader_results.append(cache.get_or_load("k", loader))

    thread = threading.Thread(target=run_leader)
    thread.start()
    assert started.wait(2.0)
    with pytest.raises(TimeoutError):
        cache.get_or_load("k", other)
    assert not release.is_set()
    release.set()
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert leader_results == [b"value"]
    stats = cache.stats()
    assert stats.rejected == 1
    assert stats.loads == 1
    assert stats.misses == 2


def test_max_inflight_reclaims_hung_loader_slot() -> None:
    """挂死 loader 运行超过 load_timeout 后，等待名额的调用放弃它并继续加载."""
    cache = TieredCache(
        local=TTLCache(16, None),
        local_ttl=60.0,
        remote_ttl=60.0,
        max_inflight=1,
        load_timeout=0.05,
    )
    started = threading.Event()
    release = threading.Event()
    results: list[bytes | None] = []

    def loader_a(key: str) -> bytes:
        started.set()
        assert release.wait(2.0)
        return b"a"

    def loader_b(key: str) -> bytes:
        return b"b"

    thread = threading.Thread(target=lambda: results.append(cache.get_or_load("a", loader_a)))
    thread.start()
    assert started.wait(2.0)
    # 等待名额满额超时（0.05s）后放弃运行超过该时长的 a，b 正常加载；不再永久失败.
    assert cache.get_or_load("b", loader_b) == b"b"
    assert not release.is_set()
    release.set()
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert results == [b"a"]
    stats = cache.stats()
    assert stats.abandoned_loads == 1
    assert stats.rejected == 0
    assert stats.loads == 2


def test_abandoned_loader_result_is_not_cached() -> None:
    """被放弃的加载仍把结果返回给 leader，但迟到结果不写入任何缓存层."""
    store = MemoryStore()
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=60.0,
        max_inflight=1,
        load_timeout=0.05,
    )
    started = threading.Event()
    release = threading.Event()
    results: list[bytes | None] = []

    def loader_a(key: str) -> bytes:
        started.set()
        assert release.wait(2.0)
        return b"late"

    thread = threading.Thread(target=lambda: results.append(cache.get_or_load("a", loader_a)))
    thread.start()
    assert started.wait(2.0)
    assert cache.get_or_load("b", lambda key: b"b") == b"b"
    release.set()
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    # leader 仍拿到自己的结果，但它已被放弃，两级缓存都不得写入.
    assert results == [b"late"]
    assert "a" not in store.data
    calls: list[str] = []

    def loader_fresh(key: str) -> bytes:
        calls.append(key)
        return b"fresh"

    assert cache.get_or_load("a", loader_fresh) == b"fresh"
    assert calls == ["a"]


def test_abandon_skips_flights_registered_after_wait_started() -> None:
    """名额超时只放弃等待开始前登记的加载，等待期间新登记的加载不受影响."""
    cache = TieredCache(
        local=TTLCache(16, None),
        local_ttl=60.0,
        remote_ttl=60.0,
        max_inflight=2,
        load_timeout=0.05,
    )
    now = time.monotonic()
    old = _Flight(created_at=now - 1.0)
    fresh = _Flight(created_at=now + 0.1)
    cache._inflight["old"] = old
    cache._inflight["fresh"] = fresh
    with cache._condition:
        assert cache._abandon_hung_locked(now) is True
    assert old.abandoned is True
    assert fresh.abandoned is False
    assert "fresh" in cache._inflight
    assert cache.stats().abandoned_loads == 1


def test_remote_fallback_returns_loader_result_and_counts() -> None:
    """fallback 模式把远程读失败当作未命中，继续 loader 并计数."""
    store = MemoryStore()
    store.fail_get = RuntimeError("remote down")
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
    )
    assert cache.get_or_load("k", lambda key: b"value") == b"value"
    stats = cache.stats()
    assert stats.remote_errors == 1
    assert stats.fallbacks == 1
    assert stats.loads == 1
    assert stats.hits == 0
    assert store.writes == [({"k": b"value"}, 30.0)]
    assert cache.get_or_load("k", lambda key: b"other") == b"value"
    assert cache.stats().local_hits == 1


def test_remote_raise_preserves_original_exception() -> None:
    """raise 模式在远程读失败时保留原始异常且不调用 loader."""
    error = RuntimeError("remote down")
    store = MemoryStore()
    store.fail_get = error
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
        on_remote_error="raise",
    )
    calls = 0

    def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        return b"value"

    with pytest.raises(RuntimeError, match="remote down") as info:
        cache.get_or_load("k", loader)
    assert info.value is error
    assert calls == 0
    stats = cache.stats()
    assert stats.remote_errors == 1
    assert stats.fallbacks == 0
    assert stats.loads == 0


def test_remote_write_raise_happens_after_local_write() -> None:
    """raise 模式的二级写失败会抛出，但一级已经写入并可继续命中."""
    error = RuntimeError("write down")
    store = MemoryStore()
    store.fail_set = error
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
        on_remote_error="raise",
    )
    calls = 0

    def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        return b"value"

    with pytest.raises(RuntimeError, match="write down") as info:
        cache.get_or_load("k", loader)
    assert info.value is error
    assert cache.get_or_load("k", loader) == b"value"
    assert calls == 1
    assert cache.stats().local_hits == 1


def test_cache_none_is_not_cached_by_default() -> None:
    """默认不缓存 loader 返回的 None，每次调用都会重新加载."""
    store = MemoryStore()
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
    )
    calls = 0

    def loader(key: str) -> None:
        nonlocal calls
        calls += 1

    assert cache.get_or_load("k", loader) is None
    assert cache.get_or_load("k", loader) is None
    assert calls == 2
    assert store.writes == []
    stats = cache.stats()
    assert stats.local_hits == 0
    assert stats.loads == 2


def test_cache_none_uses_sentinels_in_both_tiers() -> None:
    """开启 cache_none 后，本地与远程都能区分未命中与缓存的 None."""
    store = MemoryStore()
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
        cache_none=True,
    )
    calls = 0

    def loader(key: str) -> None:
        nonlocal calls
        calls += 1

    assert cache.get_or_load("k", loader) is None
    assert cache.get_or_load("k", loader) is None
    assert calls == 1
    assert cache.stats().local_hits == 1
    assert store.writes == [({"k": _REMOTE_NONE}, 30.0)]

    other = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
        cache_none=True,
    )

    def fail(key: str) -> bytes | None:
        raise AssertionError("remote sentinel should hit")

    assert other.get_or_load("k", fail) is None
    assert other.stats().remote_hits == 1


def test_remote_none_sentinel_is_ignored_without_cache_none() -> None:
    """未开启 cache_none 时，远程哨兵按未命中处理，不返回内部字节."""
    store = MemoryStore()
    store.data["k"] = _REMOTE_NONE
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
    )
    assert cache.get_or_load("k", lambda key: b"fresh") == b"fresh"


def test_local_ttl_controls_logical_expiry(monkeypatch: pytest.MonkeyPatch) -> None:
    """一级条目在 local_ttl 到期后逻辑失效，即使 TTLCache 自身不过期."""
    now = [100.0]
    monkeypatch.setattr("omniutils.cache.tiered.time.monotonic", lambda: now[0])
    cache = TieredCache(local=TTLCache(16, None), local_ttl=10.0, remote_ttl=60.0)
    calls = 0

    def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        return f"value-{calls}".encode()

    assert cache.get_or_load("k", loader) == b"value-1"
    now[0] += 9.0
    assert cache.get_or_load("k", loader) == b"value-1"
    assert calls == 1
    now[0] += 1.5
    assert cache.get_or_load("k", loader) == b"value-2"
    assert calls == 2


def test_shorter_ttlcache_ttl_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    """TTLCache 自身 TTL 更短时，以更短者为准."""
    now = [100.0]
    monkeypatch.setattr("omniutils.cache.tiered.time.monotonic", lambda: now[0])
    cache = TieredCache(local=TTLCache(16, 5.0), local_ttl=60.0, remote_ttl=60.0)
    calls = 0

    def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        return f"value-{calls}".encode()

    assert cache.get_or_load("k", loader) == b"value-1"
    now[0] += 6.0
    assert cache.get_or_load("k", loader) == b"value-2"
    assert calls == 2


def test_invalidate_clears_local_and_remote() -> None:
    """invalidate 同时使一级与二级失效，下一次调用重新加载."""
    store = MemoryStore()
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
    )
    calls = 0

    def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        return f"value-{calls}".encode()

    assert cache.get_or_load("k", loader) == b"value-1"
    assert store.data == {"k": b"value-1"}
    cache.invalidate("k")
    assert store.deletes == [["k"]]
    assert store.data == {}
    assert cache.get_or_load("k", loader) == b"value-2"
    assert calls == 2


def test_invalidate_removes_local_entry_physically() -> None:
    """invalidate 删除本地条目而不是留下逻辑过期占位，ttl=None 时不会残留."""
    local = TTLCache(16, None)
    cache = TieredCache(local=local, local_ttl=60.0, remote_ttl=60.0)
    assert cache.get_or_load("k", lambda key: b"value") == b"value"
    assert local.info().curr_size == 1
    cache.invalidate("k")
    assert local.info().curr_size == 0


def test_logically_expired_entry_is_removed(monkeypatch: pytest.MonkeyPatch) -> None:
    """逻辑过期条目在访问时物理删除，避免 ttl=None 的一级缓存无界残留."""
    now = [100.0]
    monkeypatch.setattr("omniutils.cache.tiered.time.monotonic", lambda: now[0])
    local = TTLCache(16, None)
    cache = TieredCache(local=local, local_ttl=10.0, remote_ttl=60.0)
    assert cache.get_or_load("k", lambda key: b"value") == b"value"
    assert local.info().curr_size == 1
    now[0] += 11.0

    def boom(key: str) -> bytes:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        cache.get_or_load("k", boom)
    # loader 失败后条目没有被重写，过期旧值必须已物理删除.
    assert local.info().curr_size == 0


def test_invalidate_fallback_counts_remote_error() -> None:
    """fallback 模式下二级删除失败只计数，不向上抛."""
    store = MemoryStore()
    store.fail_delete = RuntimeError("delete down")
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
    )
    cache.invalidate("k")
    stats = cache.stats()
    assert stats.remote_errors == 1
    assert stats.fallbacks == 1


def test_invalidate_raise_propagates_after_local_delete() -> None:
    """raise 模式下二级删除失败原样抛出；本地条目已删除."""
    error = RuntimeError("delete down")
    store = MemoryStore()
    store.fail_delete = error
    cache = TieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
        on_remote_error="raise",
    )
    with pytest.raises(RuntimeError, match="delete down") as info:
        cache.invalidate("k")
    assert info.value is error


def test_slow_remote_set_does_not_block_other_keys() -> None:
    """远程写只占用该 key 的锁，其他 key 的加载不被慢写阻塞."""
    store = BlockingSetStore()
    store.blocked_key = "a"
    cache = TieredCache(local=TTLCache(16, None), remote=store, local_ttl=60.0, remote_ttl=30.0)
    leader = threading.Thread(target=lambda: cache.get_or_load("a", lambda key: b"a"))
    leader.start()
    assert store.set_entered.wait(2.0)
    done = threading.Event()
    results: list[bytes | None] = []

    def load_b() -> None:
        results.append(cache.get_or_load("b", lambda key: b"b"))
        done.set()

    worker = threading.Thread(target=load_b)
    worker.start()
    blocked = not done.wait(1.0)
    store.set_release.set()
    worker.join(timeout=2.0)
    leader.join(timeout=2.0)
    assert not worker.is_alive()
    assert not leader.is_alive()
    assert not blocked, "远程写 a 阻塞了 b 的加载"
    assert results == [b"b"]


def test_slow_remote_delete_does_not_block_other_keys() -> None:
    """invalidate 的远程删除只占用被删 key 的锁，不阻塞其他 key 的回填."""
    store = BlockingDeleteStore()
    cache = TieredCache(local=TTLCache(16, None), remote=store, local_ttl=60.0, remote_ttl=30.0)
    invalidator = threading.Thread(target=lambda: cache.invalidate("a"))
    invalidator.start()
    assert store.delete_entered.wait(2.0)
    done = threading.Event()
    results: list[bytes | None] = []

    def load_b() -> None:
        results.append(cache.get_or_load("b", lambda key: b"b"))
        done.set()

    worker = threading.Thread(target=load_b)
    worker.start()
    blocked = not done.wait(1.0)
    store.delete_release.set()
    worker.join(timeout=2.0)
    invalidator.join(timeout=2.0)
    assert not worker.is_alive()
    assert not invalidator.is_alive()
    assert not blocked, "invalidate(a) 的远程删除阻塞了 b 的加载"
    assert results == [b"b"]


def test_invalidate_does_not_discard_other_key_backfill() -> None:
    """失效 key a 不得丢弃 key b 已完成的回填（失效按 key 生效）."""
    store = BlockingSetStore()
    store.blocked_key = "b"
    cache = TieredCache(local=TTLCache(16, None), remote=store, local_ttl=60.0, remote_ttl=60.0)
    calls: list[str] = []

    def loader_b(key: str) -> bytes:
        calls.append(key)
        return b"b"

    results: list[bytes | None] = []
    thread = threading.Thread(target=lambda: results.append(cache.get_or_load("b", loader_b)))
    thread.start()
    assert store.set_entered.wait(2.0)
    # b 的远程写被阻塞时失效 a：只作废 a 的 flight，b 的回填必须保留.
    cache.invalidate("a")
    assert not store.set_release.is_set()
    store.set_release.set()
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert results == [b"b"]
    assert cache.get_or_load("b", lambda key: b"other") == b"b"
    assert calls == ["b"]
    assert store.data["b"] == b"b"
    assert cache.stats().local_hits == 1


def test_invalidate_discards_remote_read_backfill() -> None:
    """远程读跨越失效后不得把旧值写回一级缓存."""
    store = BlockingSyncStore()
    store.data["k"] = b"old"
    cache = TieredCache(local=TTLCache(8, None), remote=store, local_ttl=60, remote_ttl=60)
    results: list[bytes | None] = []
    errors: list[BaseException] = []

    def read() -> None:
        try:
            results.append(cache.get_or_load("k", lambda key: b"loader"))
        except BaseException as err:  # noqa: BLE001 - 测试需要记录线程内异常
            errors.append(err)

    thread = threading.Thread(target=read)
    thread.start()
    assert store.entered.wait(2.0)
    cache.invalidate("k")
    store.release.set()
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert errors == []
    assert results == [b"old"]
    assert cache.get_or_load("k", lambda key: b"new") == b"new"


def test_invalidate_discards_inflight_loader_backfill() -> None:
    """失效开始时已在执行的 loader 不得重新写入一级或二级缓存."""
    store = MemoryStore()
    cache = TieredCache(local=TTLCache(8, None), remote=store, local_ttl=60, remote_ttl=60)
    started = threading.Event()
    release = threading.Event()
    results: list[bytes | None] = []

    def loader(key: str) -> bytes:
        started.set()
        assert release.wait(2.0)
        return b"old"

    thread = threading.Thread(target=lambda: results.append(cache.get_or_load("k", loader)))
    thread.start()
    assert started.wait(2.0)
    cache.invalidate("k")
    release.set()
    thread.join(timeout=2.0)
    assert not thread.is_alive()
    assert results == [b"old"]
    assert store.data == {}
    assert store.writes == []
    assert cache.get_or_load("k", lambda key: b"new") == b"new"
    assert store.data == {"k": b"new"}


def test_invalidate_window_does_not_resurrect_remote_value() -> None:
    """失效窗口内开始的远程读不得把删除前的旧值回填一级缓存."""
    store = BlockingDeleteStore()
    store.data["k"] = b"old"
    cache = TieredCache(local=TTLCache(8, None), remote=store, local_ttl=60, remote_ttl=60)
    invalidating = threading.Thread(target=cache.invalidate, args=("k",))
    invalidating.start()
    assert store.delete_entered.wait(2.0)
    # 窗口内：代数已推进、远端尚未删除，本次读到旧值是允许的并发语义.
    assert cache.get_or_load("k", lambda key: b"loader") == b"old"
    store.delete_release.set()
    invalidating.join(timeout=2.0)
    assert not invalidating.is_alive()
    # 失效完成后，旧值不能被一级缓存复活.
    assert cache.get_or_load("k", lambda key: b"fresh") == b"fresh"


def test_get_or_load_after_invalidate_does_not_join_stale_flight() -> None:
    """失效之后开始的调用不能加入失效前创建的 flight，必须重新加载."""
    store = MemoryStore()
    cache = TieredCache(local=TTLCache(8, None), remote=store, local_ttl=60, remote_ttl=60)
    started = threading.Event()
    release = threading.Event()
    old_results: list[bytes | None] = []
    new_results: list[bytes | None] = []

    def old_loader(key: str) -> bytes:
        started.set()
        assert release.wait(2.0)
        return b"old"

    def new_loader(key: str) -> bytes:
        return b"fresh"

    first = threading.Thread(target=lambda: old_results.append(cache.get_or_load("k", old_loader)))
    first.start()
    assert started.wait(2.0)
    cache.invalidate("k")
    second = threading.Thread(target=lambda: new_results.append(cache.get_or_load("k", new_loader)))
    second.start()
    _wait_until(lambda: cache.stats().singleflight_waits >= 1)
    release.set()
    first.join(timeout=2.0)
    second.join(timeout=2.0)
    assert not first.is_alive()
    assert not second.is_alive()
    assert old_results == [b"old"]
    assert new_results == [b"fresh"]


def test_remote_fallback_log_does_not_expose_credentials(caplog: pytest.LogCaptureFixture) -> None:
    """降级日志只记录异常类型，不输出可能含凭据的远程异常文本."""
    sensitive_text = "redis://user:s3cret@cache.internal/0"

    class BadStore(MemoryStore):
        def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
            raise RuntimeError(f"connect failed: {sensitive_text}")

    cache = TieredCache(
        local=TTLCache(8, None),
        remote=BadStore(),
        local_ttl=60,
        remote_ttl=60,
    )
    with caplog.at_level(logging.WARNING, logger="omniutils.cache.tiered"):
        assert cache.get_or_load("k", lambda key: b"fallback") == b"fallback"
    assert "RuntimeError" in caplog.text
    assert "s3cret" not in caplog.text


def test_constructor_rejects_invalid_arguments() -> None:
    """构造期拒绝非法数值、策略与类型."""
    local = TTLCache(4, None)
    with pytest.raises(ValueError):
        TieredCache(local=local, local_ttl=0.0, remote_ttl=1.0)
    with pytest.raises(ValueError):
        TieredCache(local=local, local_ttl=1.0, remote_ttl=-1.0)
    with pytest.raises(ValueError):
        TieredCache(local=local, local_ttl=1.0, remote_ttl=1.0, max_inflight=0)
    with pytest.raises(ValueError):
        TieredCache(local=local, local_ttl=1.0, remote_ttl=1.0, load_timeout=0.0)
    with pytest.raises(ValueError):
        TieredCache(
            local=local,
            local_ttl=1.0,
            remote_ttl=1.0,
            on_remote_error=cast("Any", "ignore"),
        )
    with pytest.raises(TypeError):
        TieredCache(local=local, local_ttl=1.0, remote_ttl=1.0, cache_none=cast("Any", 1))
    with pytest.raises(TypeError):
        TieredCache(local=cast("Any", "bad"), local_ttl=1.0, remote_ttl=1.0)


def test_leader_control_flow_interrupt_is_not_shared_with_waiters() -> None:
    """leader 抛出的 KeyboardInterrupt 不能作为同一对象传给等待者."""
    cache = TieredCache(local=TTLCache(16, None), local_ttl=60.0, remote_ttl=60.0)
    started = threading.Event()
    release = threading.Event()
    leader_errors: list[BaseException] = []
    waiter_errors: list[BaseException] = []

    def loader(key: str) -> bytes:
        started.set()
        assert release.wait(2.0)
        raise KeyboardInterrupt

    def run_leader() -> None:
        try:
            cache.get_or_load("k", loader)
        except BaseException as err:  # noqa: BLE001 - 测试需要记录线程内控制流异常
            leader_errors.append(err)

    def run_waiter() -> None:
        try:
            cache.get_or_load("k", loader)
        except BaseException as err:  # noqa: BLE001 - 测试需要记录等待者异常
            waiter_errors.append(err)

    leader = threading.Thread(target=run_leader)
    leader.start()
    assert started.wait(2.0)
    waiter = threading.Thread(target=run_waiter)
    waiter.start()
    _wait_until(lambda: cache.stats().singleflight_waits == 1)
    release.set()
    leader.join(timeout=2.0)
    waiter.join(timeout=2.0)
    assert not leader.is_alive()
    assert not waiter.is_alive()

    assert len(leader_errors) == 1
    assert isinstance(leader_errors[0], KeyboardInterrupt)
    assert len(waiter_errors) == 1
    assert isinstance(waiter_errors[0], RuntimeError)
    assert "aborted" in str(waiter_errors[0])
    # 中断后登记已清理，新的调用可以重新加载.
    assert cache.get_or_load("k", lambda key: b"fresh") == b"fresh"


async def test_async_singleflight_runs_loader_once() -> None:
    """异步版本同一 key 的并发调用只执行一次 loader."""
    cache = AsyncTieredCache(local=TTLCache(32, None), local_ttl=60.0, remote_ttl=60.0)
    workers = 8
    started = asyncio.Event()
    release = asyncio.Event()
    barrier = asyncio.Barrier(workers)
    calls = 0

    async def loader(key: str) -> bytes:
        nonlocal calls
        assert key == "k"
        calls += 1
        started.set()
        await release.wait()
        return b"value"

    async def worker() -> bytes | None:
        await barrier.wait()
        return await cache.get_or_load("k", loader)

    tasks = [asyncio.create_task(worker()) for _ in range(workers)]
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await _await_until(lambda: cache.stats().singleflight_waits == workers - 1)
    release.set()
    results = await asyncio.gather(*tasks)
    assert results == [b"value"] * workers
    assert calls == 1
    stats = cache.stats()
    assert stats.loads == 1
    assert stats.singleflight_waits == workers - 1
    assert stats.misses == workers


async def test_async_concurrent_cold_misses_coalesce_remote_read() -> None:
    """异步本地冷启动时并发调用只打一次远端读，等待者共享结果."""
    store = BlockingAsyncStore()
    store.data["k"] = b"remote"
    cache = AsyncTieredCache(local=TTLCache(8, None), remote=store, local_ttl=60.0, remote_ttl=60.0)

    async def loader(key: str) -> bytes:
        raise AssertionError("loader must not run when the remote tier hits")

    first = asyncio.create_task(cache.get_or_load("k", loader))
    await asyncio.wait_for(store.entered.wait(), timeout=2.0)
    second = asyncio.create_task(cache.get_or_load("k", loader))
    await _await_until(lambda: cache.stats().singleflight_waits == 1)
    # 第二个调用加入了在途读，不应再触发一次远程读.
    assert len(store.reads) == 1
    store.release.set()
    assert await first == b"remote"
    assert await second == b"remote"
    stats = cache.stats()
    assert stats.loads == 0
    assert stats.remote_hits == 1


async def test_async_waiter_timeout_does_not_cancel_loader() -> None:
    """异步等待者超时不会取消共享加载任务."""
    cache = AsyncTieredCache(
        local=TTLCache(16, None),
        local_ttl=60.0,
        remote_ttl=60.0,
        load_timeout=0.05,
    )
    started = asyncio.Event()
    release = asyncio.Event()

    async def loader(key: str) -> bytes:
        started.set()
        await release.wait()
        return b"value"

    async def other(key: str) -> bytes | None:
        await asyncio.sleep(0)
        raise AssertionError("waiter must not run loader")

    leader = asyncio.create_task(cache.get_or_load("k", loader))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    with pytest.raises(TimeoutError):
        await cache.get_or_load("k", other)
    assert not leader.done()
    release.set()
    assert await leader == b"value"
    stats = cache.stats()
    assert stats.rejected == 1
    assert stats.loads == 1
    assert stats.misses == 2


async def test_async_waiter_cancellation_does_not_cancel_loader() -> None:
    """取消一个等待者不会取消共享加载，也不会影响 leader."""
    cache = AsyncTieredCache(local=TTLCache(16, None), local_ttl=60.0, remote_ttl=60.0)
    started = asyncio.Event()
    release = asyncio.Event()

    async def loader(key: str) -> bytes:
        started.set()
        await release.wait()
        return b"value"

    async def other(key: str) -> bytes | None:
        await asyncio.sleep(0)
        raise AssertionError("waiter must not run loader")

    leader = asyncio.create_task(cache.get_or_load("k", loader))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    waiter = asyncio.create_task(cache.get_or_load("k", other))
    await _await_until(lambda: cache.stats().singleflight_waits == 1)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    release.set()
    assert await leader == b"value"
    assert cache.stats().loads == 1


async def test_async_leader_cancellation_keeps_shared_load() -> None:
    """取消发起者不会取消共享加载，已加入的等待者仍能拿到结果."""
    cache = AsyncTieredCache(local=TTLCache(16, None), local_ttl=60.0, remote_ttl=60.0)
    started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()
        return b"value"

    async def other(key: str) -> bytes | None:
        await asyncio.sleep(0)
        raise AssertionError("waiter must not start another load")

    leader = asyncio.create_task(cache.get_or_load("k", loader))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    waiter = asyncio.create_task(cache.get_or_load("k", other))
    await _await_until(lambda: cache.stats().singleflight_waits == 1)
    leader.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leader
    release.set()
    assert await waiter == b"value"
    assert calls == 1
    assert cache.stats().loads == 1


async def test_async_cancelled_shared_load_is_not_broadcast_to_waiters() -> None:
    """共享 loader 自身被取消时, 等待者收到普通错误而不是 CancelledError."""
    cache = AsyncTieredCache(local=TTLCache(16, None), local_ttl=60.0, remote_ttl=60.0)
    started = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        started.set()
        await release.wait()
        raise asyncio.CancelledError

    leader = asyncio.create_task(cache.get_or_load("k", loader))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    waiter = asyncio.create_task(cache.get_or_load("k", loader))
    await _await_until(lambda: cache.stats().singleflight_waits == 1)
    release.set()

    # leader 保留原始中断，等待者不能被连带标记为取消.
    with pytest.raises(asyncio.CancelledError):
        await leader
    with pytest.raises(RuntimeError, match="aborted"):
        await waiter
    assert not waiter.cancelled()
    assert calls == 1

    # 中断后登记已清理，新的调用可以重新加载.
    async def fresh(key: str) -> bytes:
        return b"fresh"

    assert await cache.get_or_load("k", fresh) == b"fresh"


async def test_async_max_inflight_reclaims_hung_loader_slot() -> None:
    """异步挂死 loader 运行超过 load_timeout 后，等待名额的调用放弃它并继续."""
    cache = AsyncTieredCache(
        local=TTLCache(16, None),
        local_ttl=60.0,
        remote_ttl=60.0,
        max_inflight=1,
        load_timeout=0.05,
    )
    started = asyncio.Event()
    release = asyncio.Event()

    async def loader_a(key: str) -> bytes:
        started.set()
        await release.wait()
        return b"a"

    async def loader_b(key: str) -> bytes:
        await asyncio.sleep(0)
        return b"b"

    leader = asyncio.create_task(cache.get_or_load("a", loader_a))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    assert await cache.get_or_load("b", loader_b) == b"b"
    assert not leader.done()
    release.set()
    assert await leader == b"a"
    stats = cache.stats()
    assert stats.abandoned_loads == 1
    assert stats.rejected == 0
    assert stats.loads == 2


async def test_async_remote_fallback_returns_loader_result() -> None:
    """异步 fallback 模式把远程读失败当作未命中并继续加载."""
    store = AsyncMemoryStore()
    store.fail_get = RuntimeError("remote down")
    cache = AsyncTieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
    )

    async def loader(key: str) -> bytes:
        await asyncio.sleep(0)
        return b"value"

    assert await cache.get_or_load("k", loader) == b"value"
    stats = cache.stats()
    assert stats.remote_errors == 1
    assert stats.fallbacks == 1
    assert stats.loads == 1
    assert store.writes == [({"k": b"value"}, 30.0)]
    assert await cache.get_or_load("k", loader) == b"value"
    assert cache.stats().local_hits == 1


async def test_async_remote_raise_preserves_original_exception() -> None:
    """异步 raise 模式在远程读失败时保留原始异常."""
    error = RuntimeError("remote down")
    store = AsyncMemoryStore()
    store.fail_get = error
    cache = AsyncTieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
        on_remote_error="raise",
    )
    calls = 0

    async def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        return b"value"

    with pytest.raises(RuntimeError, match="remote down") as info:
        await cache.get_or_load("k", loader)
    assert info.value is error
    assert calls == 0
    assert cache.stats().remote_errors == 1


async def test_async_cache_none_round_trip() -> None:
    """异步负缓存同样使用哨兵区分未命中与缓存的 None."""
    store = AsyncMemoryStore()
    cache = AsyncTieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
        cache_none=True,
    )
    calls = 0

    async def loader(key: str) -> None:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)

    assert await cache.get_or_load("k", loader) is None
    assert await cache.get_or_load("k", loader) is None
    assert calls == 1
    assert store.writes == [({"k": _REMOTE_NONE}, 30.0)]

    other = AsyncTieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
        cache_none=True,
    )

    async def fail(key: str) -> bytes | None:
        await asyncio.sleep(0)
        raise AssertionError("remote sentinel should hit")

    assert await other.get_or_load("k", fail) is None
    assert other.stats().remote_hits == 1


async def test_async_invalidate_clears_both_tiers() -> None:
    """异步 invalidate 同时清理一级与二级."""
    store = AsyncMemoryStore()
    cache = AsyncTieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=30.0,
    )
    calls = 0

    async def loader(key: str) -> bytes:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        return f"value-{calls}".encode()

    assert await cache.get_or_load("k", loader) == b"value-1"
    await cache.invalidate("k")
    assert store.deletes == [["k"]]
    assert store.data == {}
    assert await cache.get_or_load("k", loader) == b"value-2"
    assert calls == 2


async def test_async_invalidate_removes_local_entry_physically() -> None:
    """异步 invalidate 删除本地条目而不是留下逻辑过期占位."""
    local = TTLCache(16, None)
    cache = AsyncTieredCache(local=local, local_ttl=60.0, remote_ttl=60.0)

    async def loader(key: str) -> bytes:
        return b"value"

    assert await cache.get_or_load("k", loader) == b"value"
    assert local.info().curr_size == 1
    await cache.invalidate("k")
    assert local.info().curr_size == 0


async def test_async_logically_expired_entry_is_removed() -> None:
    """异步逻辑过期条目在访问时物理删除，避免 ttl=None 的一级缓存无界残留."""
    local = TTLCache(16, None)
    cache = AsyncTieredCache(local=local, local_ttl=0.01, remote_ttl=60.0)

    async def value(key: str) -> bytes:
        return b"value"

    assert await cache.get_or_load("k", value) == b"value"
    assert local.info().curr_size == 1
    await asyncio.sleep(0.02)

    async def boom(key: str) -> bytes:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await cache.get_or_load("k", boom)
    # loader 失败后条目没有被重写，过期旧值必须已物理删除.
    assert local.info().curr_size == 0


async def test_async_invalidate_discards_remote_read_backfill() -> None:
    """异步远程读跨越失效后不得把旧值写回一级缓存."""
    store = BlockingAsyncStore()
    store.data["k"] = b"old"
    cache = AsyncTieredCache(local=TTLCache(8, None), remote=store, local_ttl=60, remote_ttl=60)

    async def loader(key: str) -> bytes:
        return b"loader"

    task = asyncio.create_task(cache.get_or_load("k", loader))
    await asyncio.wait_for(store.entered.wait(), timeout=2.0)
    await cache.invalidate("k")
    store.release.set()
    assert await task == b"old"
    assert await cache.get_or_load("k", lambda key: asyncio.sleep(0, result=b"new")) == b"new"


async def test_async_invalidate_discards_inflight_loader_backfill() -> None:
    """异步 loader 跨越失效后不得重新写入一级或二级缓存."""
    store = AsyncMemoryStore()
    cache = AsyncTieredCache(local=TTLCache(8, None), remote=store, local_ttl=60, remote_ttl=60)
    started = asyncio.Event()
    release = asyncio.Event()

    async def loader(key: str) -> bytes:
        started.set()
        await release.wait()
        return b"old"

    task = asyncio.create_task(cache.get_or_load("k", loader))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await cache.invalidate("k")
    release.set()
    assert await task == b"old"
    assert store.data == {}
    assert store.writes == []
    assert await cache.get_or_load("k", lambda key: asyncio.sleep(0, result=b"new")) == b"new"
    assert store.data == {"k": b"new"}


async def test_async_invalidate_window_does_not_resurrect_remote_value() -> None:
    """异步失效窗口内开始的远程读不得把旧值回填一级缓存."""
    store = BlockingDeleteAsyncStore()
    store.data["k"] = b"old"
    cache = AsyncTieredCache(local=TTLCache(8, None), remote=store, local_ttl=60, remote_ttl=60)

    async def loader(key: str) -> bytes:
        return b"loader"

    async def fresh(key: str) -> bytes:
        return b"fresh"

    invalidating = asyncio.create_task(cache.invalidate("k"))
    await asyncio.wait_for(store.delete_entered.wait(), timeout=2.0)
    assert await cache.get_or_load("k", loader) == b"old"
    store.delete_release.set()
    await invalidating
    assert await cache.get_or_load("k", fresh) == b"fresh"


async def test_async_get_or_load_after_invalidate_does_not_join_stale_flight() -> None:
    """异步失效之后开始的调用不能加入失效前创建的共享加载任务."""
    store = AsyncMemoryStore()
    cache = AsyncTieredCache(local=TTLCache(8, None), remote=store, local_ttl=60, remote_ttl=60)
    started = asyncio.Event()
    release = asyncio.Event()

    async def old_loader(key: str) -> bytes:
        started.set()
        await release.wait()
        return b"old"

    async def new_loader(key: str) -> bytes:
        return b"fresh"

    first = asyncio.create_task(cache.get_or_load("k", old_loader))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await cache.invalidate("k")
    second = asyncio.create_task(cache.get_or_load("k", new_loader))
    await _await_until(lambda: cache.stats().singleflight_waits >= 1)
    release.set()
    assert await first == b"old"
    assert await second == b"fresh"


async def test_async_remote_fallback_log_does_not_expose_credentials(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """异步降级日志同样不能输出远程异常中的凭据."""
    sensitive_text = "redis://user:s3cret@cache.internal/0"

    class BadStore(AsyncMemoryStore):
        async def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
            raise RuntimeError(f"connect failed: {sensitive_text}")

    cache = AsyncTieredCache(
        local=TTLCache(8, None),
        remote=BadStore(),
        local_ttl=60,
        remote_ttl=60,
    )

    async def loader(key: str) -> bytes:
        return b"fallback"

    with caplog.at_level(logging.WARNING, logger="omniutils.cache.aio"):
        assert await cache.get_or_load("k", loader) == b"fallback"
    assert "RuntimeError" in caplog.text
    assert "s3cret" not in caplog.text


async def test_async_slow_remote_set_does_not_block_other_keys() -> None:
    """异步远程写只占用该 key 的锁，其他 key 的加载不被慢写阻塞."""
    store = BlockingSetAsyncStore()
    store.blocked_key = "a"
    cache = AsyncTieredCache(local=TTLCache(16, None), remote=store, local_ttl=60.0, remote_ttl=30.0)

    async def loader(key: str) -> bytes:
        return key.encode()

    leader = asyncio.create_task(cache.get_or_load("a", loader))
    await asyncio.wait_for(store.set_entered.wait(), timeout=2.0)
    worker = asyncio.create_task(cache.get_or_load("b", loader))
    done, _ = await asyncio.wait({worker}, timeout=1.0)
    store.set_release.set()
    assert await worker == b"b"
    assert await leader == b"a"
    assert done, "远程写 a 阻塞了 b 的加载"


async def test_async_slow_remote_delete_does_not_block_other_keys() -> None:
    """异步 invalidate 的远程删除只占用被删 key 的锁，不阻塞其他 key 的回填."""
    store = BlockingDeleteAsyncStore()
    cache = AsyncTieredCache(local=TTLCache(16, None), remote=store, local_ttl=60.0, remote_ttl=30.0)

    async def loader(key: str) -> bytes:
        return key.encode()

    invalidator = asyncio.create_task(cache.invalidate("a"))
    await asyncio.wait_for(store.delete_entered.wait(), timeout=2.0)
    worker = asyncio.create_task(cache.get_or_load("b", loader))
    done, _ = await asyncio.wait({worker}, timeout=1.0)
    store.delete_release.set()
    assert await worker == b"b"
    await invalidator
    assert done, "invalidate(a) 的远程删除阻塞了 b 的加载"


async def test_async_invalidate_does_not_discard_other_key_backfill() -> None:
    """异步失效 key a 不得丢弃 key b 已完成的回填（失效按 key 生效）."""
    store = BlockingSetAsyncStore()
    store.blocked_key = "b"
    cache = AsyncTieredCache(local=TTLCache(16, None), remote=store, local_ttl=60.0, remote_ttl=60.0)
    calls: list[str] = []

    async def loader_b(key: str) -> bytes:
        calls.append(key)
        return b"b"

    leader = asyncio.create_task(cache.get_or_load("b", loader_b))
    await asyncio.wait_for(store.set_entered.wait(), timeout=2.0)
    # b 的远程写被阻塞时失效 a：只作废 a 的 flight，b 的回填必须保留.
    await cache.invalidate("a")
    assert not store.set_release.is_set()
    store.set_release.set()
    assert await leader == b"b"
    assert await cache.get_or_load("b", loader_b) == b"b"
    assert calls == ["b"]
    assert store.data["b"] == b"b"
    assert cache.stats().local_hits == 1


async def test_async_abandoned_loader_result_is_not_cached() -> None:
    """异步被放弃的加载仍把结果返回给任务，但迟到结果不写入任何缓存层."""
    store = AsyncMemoryStore()
    cache = AsyncTieredCache(
        local=TTLCache(16, None),
        remote=store,
        local_ttl=60.0,
        remote_ttl=60.0,
        max_inflight=1,
        load_timeout=0.05,
    )
    started = asyncio.Event()
    release = asyncio.Event()

    async def loader_a(key: str) -> bytes:
        started.set()
        await release.wait()
        return b"late"

    leader = asyncio.create_task(cache.get_or_load("a", loader_a))
    await asyncio.wait_for(started.wait(), timeout=2.0)
    assert await cache.get_or_load("b", lambda key: asyncio.sleep(0, result=b"b")) == b"b"
    release.set()
    assert await leader == b"late"
    assert "a" not in store.data
    calls: list[str] = []

    async def loader_fresh(key: str) -> bytes:
        calls.append(key)
        return b"fresh"

    assert await cache.get_or_load("a", loader_fresh) == b"fresh"
    assert calls == ["a"]
    assert cache.stats().abandoned_loads == 1


async def test_async_abandon_skips_flights_registered_after_wait_started() -> None:
    """异步名额超时只放弃等待开始前登记的加载，等待期间新登记的加载不受影响."""
    cache = AsyncTieredCache(
        local=TTLCache(16, None),
        local_ttl=60.0,
        remote_ttl=60.0,
        max_inflight=2,
        load_timeout=0.05,
    )
    now = time.monotonic()
    old = _AsyncFlight(created_at=now - 1.0)
    fresh = _AsyncFlight(created_at=now + 0.1)
    cache._inflight["old"] = old
    cache._inflight["fresh"] = fresh
    async with cache._condition:
        assert cache._abandon_hung_locked(now) is True
    assert old.abandoned is True
    assert fresh.abandoned is False
    assert "fresh" in cache._inflight
    assert cache.stats().abandoned_loads == 1


async def test_async_key_lock_table_releases_locks_when_cancelled_while_waiting() -> None:
    """等待第二个 key 时取消：已拿到的锁必须释放，引用计数回滚，锁表不残留."""
    table = _AsyncKeyLockTable()
    holder_started = asyncio.Event()
    release_holder = asyncio.Event()

    async def hold_b() -> None:
        async with table.held(("b",)):
            holder_started.set()
            await release_holder.wait()

    async def grab_ab() -> None:
        async with table.held(("a", "b")):
            pass

    holder = asyncio.create_task(hold_b())
    await asyncio.wait_for(holder_started.wait(), timeout=2.0)
    waiter = asyncio.create_task(grab_ab())
    # 让 waiter 先拿到 a，再阻塞在 b 上.
    await asyncio.sleep(0.05)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    # a 必须在取消的 finally 中释放；若未释放，这里会挂到超时.
    async def grab_a() -> None:
        async with table.held(("a",)):
            pass

    await asyncio.wait_for(grab_a(), timeout=2.0)
    release_holder.set()
    await asyncio.wait_for(holder, timeout=2.0)
    # 所有持有者退出后，a 与 b 的锁表项都必须被回收.
    assert table._entries == {}


def test_sync_key_lock_table_rolls_back_refs_when_acquisition_is_interrupted() -> None:
    """阻塞拿锁时被 KeyboardInterrupt 打断：引用计数回滚，锁表项不残留."""
    table = _KeyLockTable()
    entry = _KeyLock()

    class InterruptingLock:
        def acquire(self) -> None:
            raise KeyboardInterrupt

        def release(self) -> None:  # pragma: no cover - 锁从未被拿到，不应释放
            raise AssertionError("lock was never acquired")

    entry.lock = cast("Any", InterruptingLock())
    table._entries["k"] = entry
    with pytest.raises(KeyboardInterrupt):
        table.held(("k",)).__enter__()
    assert table._entries == {}
