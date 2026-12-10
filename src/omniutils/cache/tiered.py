#!/usr/bin/python3

# @Author : 0xfe
# @File   : tiered.py
# @Time   : 2026/12/05

"""同步两级缓存：本地 `TTLCache` + 可插拔远程存储 + 单飞加载.

读路径固定为一级、二级、loader；同一 key 的并发缺失只执行一次共享读路径：
leader 先读二级，再执行 loader，等待者共享结果，避免本地过期瞬间并发打远端.
依赖方向：本模块依赖 `omniutils.infra.cache`（`TTLCache`）与同包的 `store`，
不依赖 `client`，因此远程存储可以是任意实现 `CacheStore` 的对象.
关键取舍：单飞注册表由一把条件变量保护，loader 与远程 I/O 都在锁外执行；
等待者不持有锁，只等待每个在途加载自己的事件，并受 `load_timeout` 约束.
失效按 key 生效：`invalidate()` 只作废同一 key 的并发回填，不影响其它 key.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from threading import Condition, Event, Lock
from typing import Literal

from omniutils.cache.store import (
    _CACHED_NONE,
    _REMOTE_NONE,
    CacheStats,
    CacheStore,
    _CachedNone,
    _LocalEntry,
    _require_positive_int,
    _require_positive_seconds,
)
from omniutils.infra.cache import TTLCache

logger = logging.getLogger(__name__)

type _Loader = Callable[[str], bytes | None]

# 失效风暴下最多重试几次“等完旧 flight 再按新代数重读”，超过按加载超时处理.
_MAX_STALE_FLIGHT_RETRIES = 8


@dataclass
class _Flight:
    """一个 key 的在途加载共享状态.

    设计逻辑：leader 执行 loader 后先写入结果或错误，再设置 `event`；
    等待者只在事件上阻塞，不参与注册表锁，也不会取消 leader 的加载.
    `value`、`error` 与 `aborted` 只在 `event` 设置后读取，事件提供必要的可见性顺序.
    `error` 只保存 `Exception`：`KeyboardInterrupt`、`SystemExit` 和
    `CancelledError` 属于控制流中断，不能共享给等待者，否则会打断无关线程.
    `accept_backfill` 由 `invalidate()` 的失效窗口作废：窗口开始前已存在的 flight
    被显式清除，窗口内新建的 flight 在创建时就带不可回填标记；失效之后完成的
    远程读与 loader 结果因此不会写入缓存；已在等待的调用者仍会拿到完成值，
    但该值可能早于失效.
    `created_at` 用于识别长时间未返回的挂死加载；`abandoned` 标记它已被名额
    等待者放弃，后续结果同样不再回填缓存.
    """

    event: Event = field(default_factory=Event)
    value: bytes | None = None
    error: Exception | None = None
    aborted: bool = False
    created_at: float = field(default_factory=time.monotonic)
    accept_backfill: bool = True
    abandoned: bool = False


class _KeyLock:
    """单个 key 的互斥锁与引用计数."""

    __slots__ = ("lock", "refs")

    def __init__(self) -> None:
        self.lock = Lock()
        self.refs = 0


class _KeyLockTable:
    """按 key 分配的互斥锁表，供回填与失效按 key 串行化.

    设计逻辑：远程写/删除只需要与同一个 key 的其它写操作互斥；
    一把全局写锁会让慢 key 的远程 I/O 阻塞所有 key.
    锁表本身由一把短锁保护，不在持锁时执行 I/O；
    引用计数保证锁在最后一个使用者释放前不会被移出表，避免 ABA 式换锁.
    """

    __slots__ = ("_entries", "_guard")

    def __init__(self) -> None:
        self._guard = Lock()
        self._entries: dict[str, _KeyLock] = {}

    @contextmanager
    def held(self, keys: tuple[str, ...]) -> Iterator[None]:
        """按 key 字典序依次加锁，退出时逆序释放.

        Args:
            keys (tuple[str, ...]): 需要加锁的 key 集合，重复项自动去重.

        Yields:
            None: 持锁期间的控制权.

        设计逻辑：所有调用方都按同一全序加锁，多 key 的 invalidate 与
        单 key 的回填不会形成环路等待；不同 key 之间完全并行.
        """
        acquired: list[tuple[str, Lock]] = []
        try:
            acquired.extend((key, self._acquire(key)) for key in sorted(set(keys)))
            yield
        finally:
            for key, lock in reversed(acquired):
                self._release(key, lock)

    def _acquire(self, key: str) -> Lock:
        with self._guard:
            entry = self._entries.get(key)
            if entry is None:
                entry = _KeyLock()
                self._entries[key] = entry
            entry.refs += 1
        lock = entry.lock
        try:
            lock.acquire()
        except BaseException:
            # 拿到锁之前被中断（例如阻塞等待时的 KeyboardInterrupt）：
            # 回滚引用计数，避免锁表项永久残留.
            with self._guard:
                entry.refs -= 1
                if entry.refs <= 0 and self._entries.get(key) is entry:
                    del self._entries[key]
            raise
        return lock

    def _release(self, key: str, lock: Lock) -> None:
        lock.release()
        with self._guard:
            entry = self._entries.get(key)
            if entry is not None and entry.lock is lock:
                entry.refs -= 1
                if entry.refs <= 0:
                    del self._entries[key]


class TieredCache:
    """同步两级缓存.

    一级是调用方传入的 `TTLCache`，二级是可选 `CacheStore`.
    读路径：一级命中直接返回；否则读二级；仍未命中才调用 loader.
    设计逻辑：二级命中会写回一级，后续读走本地；
    loader 结果按配置写入两级，single-flight 保证同一 key 只加载一次.
    所有阻塞等待都受 `load_timeout` 约束，超时只影响等待者，不影响共享加载者.

    Args:
        local (TTLCache): 一级缓存实例，调用方负责其容量与自身 TTL.
        remote (CacheStore | None): 二级缓存；`None` 表示只使用本地缓存.
        local_ttl (float): 一级条目的逻辑存活秒数，必须为正数.
            实际寿命取它与 `TTLCache` 自身 TTL 的较短者.
        remote_ttl (float): 写入二级缓存的默认过期秒数，必须为正数.
        max_inflight (int, optional): 不同 key 同时在途的登记上限，默认 128.
            等待名额超过 `load_timeout` 时，放弃本次等待开始前已登记的最老加载.
        load_timeout (float, optional): 等待共享结果或加载名额的最长秒数，默认 5.0.
            只约束等待，不约束已经开始执行的 loader.
        on_remote_error (Literal["fallback", "raise"], optional):
            远程失败策略，默认 `fallback`；`fallback` 继续 loader 并计数，
            `raise` 保留原始异常.
        cache_none (bool, optional): 是否缓存 loader 返回的 `None`，默认 `False`.
            开启后一级用哨兵区分未命中与缓存 `None`，二级写入保留哨兵字节.

    Raises:
        TypeError: `local` 不是 `TTLCache`，`cache_none` 不是布尔值，
            或数值参数类型错误.
        ValueError: 数值参数越界或 `on_remote_error` 非法.

    Note:
        一级缓存的容量与自身 TTL 由调用方控制；`local_ttl` 负责逻辑过期，
        读取到逻辑过期条目时会顺手删除该条目，但从未再次访问的条目不会被主动清理。
        需要严格回收内存时，请给 `local` 设置 `maxsize` 或更短的自身 TTL，
        并且不要与其它原始值共享同一个 `TTLCache`.
        `max_inflight` 是活跃登记上限，不是线程或任务总数上限：被放弃的挂死加载
        不会被中断（同步无法安全终止线程），它会继续在调用方线程中运行，
        因此实际并发可能短暂超出该上限.

    设计逻辑：参数在构造期校验并固定，运行期不再修改；
    因此热路径不必为配置变化加同步，统计与单飞结构也只创建一次.
    """

    def __init__(
        self,
        *,
        local: TTLCache,
        remote: CacheStore | None = None,
        local_ttl: float,
        remote_ttl: float,
        max_inflight: int = 128,
        load_timeout: float = 5.0,
        on_remote_error: Literal["fallback", "raise"] = "fallback",
        cache_none: bool = False,
    ) -> None:
        """初始化同步两级缓存.

        Args:
            local (TTLCache): 一级缓存实例.
            remote (CacheStore | None, optional): 二级缓存，默认 `None`.
            local_ttl (float): 一级逻辑存活秒数.
            remote_ttl (float): 二级默认过期秒数.
            max_inflight (int, optional): 不同 key 在途加载上限，默认 128.
            load_timeout (float, optional): 等待超时秒数，默认 5.0；
                名额等待超时后放弃本次等待开始前已登记的挂死加载.
            on_remote_error (Literal["fallback", "raise"], optional):
                远程失败策略，默认 `fallback`.
            cache_none (bool, optional): 是否缓存 `None`，默认 `False`.

        Raises:
            TypeError: `local` 不是 `TTLCache`，`cache_none` 不是布尔值，
                或数值参数类型错误.
            ValueError: 任一数值越界或策略值非法.
        """
        if not isinstance(local, TTLCache):
            raise TypeError(f"local must be a TTLCache; got {type(local).__name__}")
        if not isinstance(cache_none, bool):
            raise TypeError(f"cache_none must be a bool; got {type(cache_none).__name__}")
        if on_remote_error not in ("fallback", "raise"):
            raise ValueError(
                f"on_remote_error must be 'fallback' or 'raise'; got {on_remote_error!r}",
            )
        self._local = local
        self._remote = remote
        self._local_ttl = _require_positive_seconds("local_ttl", local_ttl)
        self._remote_ttl = _require_positive_seconds("remote_ttl", remote_ttl)
        self._max_inflight = _require_positive_int("max_inflight", max_inflight)
        self._load_timeout = _require_positive_seconds("load_timeout", load_timeout)
        self._on_remote_error: Literal["fallback", "raise"] = on_remote_error
        self._cache_none = cache_none
        self._condition = Condition()
        # 按 key 的写锁：loader 回填与 invalidate 的远程删除只对同一个 key 互斥，
        # 慢 key 的远程 I/O 不会阻塞其它 key.
        self._key_locks = _KeyLockTable()
        # 正在失效的 key：窗口内新建的 flight 直接带不可回填标记.
        self._invalidating_keys: set[str] = set()
        self._inflight: dict[str, _Flight] = {}
        self._hits = 0
        self._misses = 0
        self._local_hits = 0
        self._remote_hits = 0
        self._loads = 0
        self._remote_errors = 0
        self._singleflight_waits = 0
        self._rejected = 0
        self._fallbacks = 0
        self._abandoned_loads = 0

    def get_or_load(
        self,
        key: str,
        loader: _Loader,
        *,
        ttl: float | None = None,
    ) -> bytes | None:
        """读取缓存，未命中时执行 loader 并回填.

        读路径依次为一级、二级、loader；同一 key 的并发调用只执行一次共享读路径.
        等待共享结果或加载名额受 `load_timeout` 约束，超时抛出 `TimeoutError`.
        设计逻辑：一级命中在锁外完成，只有注册表与计数器在锁内更新；
        leader 负责二级读取与 loader，二者都在锁外执行；
        等待者也不持有锁，避免慢加载阻塞其它 key.
        二级读取同样由单飞合并：本地过期瞬间 N 个并发调用只打一次远端.
        二级失败按 `on_remote_error` 处理；`fallback` 模式继续加载并计数，
        `raise` 模式原样抛出远程异常.

        Args:
            key (str): 缓存键.
            loader (Callable[[str], bytes | None]): 回源函数，返回 `bytes` 或 `None`.
            ttl (float | None, optional): 本次写入二级缓存的过期秒数；
                `None` 使用构造时的 `remote_ttl`. 不改变一级逻辑 TTL.

        Returns:
            bytes | None: 缓存值或 loader 返回值；loader 返回 `None` 时返回 `None`.

        Raises:
            TimeoutError: 等待共享加载结果或加载名额超过 `load_timeout`.
            RuntimeError: leader 被 `KeyboardInterrupt` / `SystemExit` /
                `CancelledError` 中断时，等待者收到该错误而不是原始控制流异常.
            Exception: loader 或远程存储在 `raise` 模式下抛出的原始异常.

        设计逻辑：`misses` 统计本地未命中并进入共享读路径的调用；
        leader 的二级命中不计 `misses`，只计 `remote_hits` 与 `hits`；
        `loads` 只统计实际执行 loader 的 leader，二者之差即单飞合并的次数.
        """
        remote_ttl = self._remote_ttl if ttl is None else _require_positive_seconds("ttl", ttl)
        started_at = time.monotonic()
        deadline = started_at + self._load_timeout
        stale_retries = 0
        while True:
            found, value = self._local_get(key)
            if found:
                with self._condition:
                    self._local_hits += 1
                    self._hits += 1
                return value
            leader = False
            stale = False
            flight: _Flight
            with self._condition:
                # 检查与登记之间可能有其它线程完成加载并写回一级，这里再检查一次.
                found, value = self._local_get(key)
                if found:
                    self._local_hits += 1
                    self._hits += 1
                    return value
                current = self._inflight.get(key)
                if current is None:
                    self._wait_for_slot_locked(deadline, started_at)
                    found, value = self._local_get(key)
                    if found:
                        self._local_hits += 1
                        self._hits += 1
                        return value
                    current = self._inflight.get(key)
                if current is None:
                    flight = _Flight()
                    # 失效窗口内新建的加载其远程读可能早于删除，结果不得回填.
                    if key in self._invalidating_keys:
                        flight.accept_backfill = False
                    self._inflight[key] = flight
                    leader = True
                else:
                    flight = current
                    # 失效之后开始的调用不能加入失效前创建的 flight，否则会拿到旧值；
                    # 先等旧 flight 结束，再重新走一遍读路径.
                    stale = not current.accept_backfill
                    self._misses += 1
                    self._singleflight_waits += 1
            if leader:
                return self._run_leader(key, loader, remote_ttl, flight)
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not flight.event.wait(remaining):
                with self._condition:
                    self._rejected += 1
                raise self._timeout_error()
            if stale:
                stale_retries += 1
                if stale_retries > _MAX_STALE_FLIGHT_RETRIES:
                    with self._condition:
                        self._rejected += 1
                    raise self._timeout_error()
                continue
            if flight.aborted:
                raise RuntimeError("tiered cache load was aborted by the leader") from None
            if flight.error is not None:
                raise flight.error
            return flight.value

    def _run_leader(
        self,
        key: str,
        loader: _Loader,
        remote_ttl: float,
        flight: _Flight,
    ) -> bytes | None:
        """作为 leader 执行共享读路径：先读二级，未命中再执行 loader.

        参数：`key` 是缓存键；`loader` 是回源函数；`remote_ttl` 是二级写入的
        过期秒数；`flight` 是已登记的共享状态.
        返回：二级命中值或 loader 的返回值.
        原因：把二级读取并入 leader，使并发缺失只产生一次远端读；
        错误只共享 `Exception`，控制流中断（取消/KeyboardInterrupt 等）
        用 aborted 标记，避免把中断传播给无关等待线程.
        """
        if self._remote is not None:
            try:
                found, value = self._remote_read(key)
            except BaseException as err:
                if isinstance(err, Exception):
                    self._finish_error(key, flight, err)
                else:
                    self._finish_abort(key, flight)
                raise
            if found:
                self._record_remote_hit(key, value, flight)
                self._finish_value(key, flight, value)
                return value
        with self._condition:
            self._misses += 1
            self._loads += 1
        try:
            result = loader(key)
        except BaseException as err:
            if isinstance(err, Exception):
                self._finish_error(key, flight, err)
            else:
                self._finish_abort(key, flight)
            raise
        try:
            self._cache_loader_result(key, result, remote_ttl, flight)
        except BaseException as err:
            if isinstance(err, Exception):
                self._finish_error(key, flight, err)
            else:
                self._finish_abort(key, flight)
            raise
        self._finish_value(key, flight, result)
        return result

    def invalidate(self, *keys: str) -> None:
        """同时让一级与二级缓存失效.

        设计逻辑：一级直接删除条目；二级删除失败按 `on_remote_error` 处理，
        `fallback` 模式计数后继续，`raise` 模式抛出原始异常，但本地条目已删除.
        失效只作用于给定 key：窗口期间把该 key 登记进 `_invalidating_keys`，
        并把当前 flight 与窗口内新建的 flight 都标记为不可回填，因此失效前
        开始的远程读/loader 结果不会重新进入缓存，而其它 key 的并发回填完全
        不受影响——不存实例级失效代数.
        删除而不是写逻辑过期占位，避免 `TTLCache(ttl=None)` 时占位条目永久残留.
        写锁按 key 获取并统一按字典序加锁：只有同一 key 的回填/删除互相等待，
        不同 key 的远程删除可以并行；多 key 失效不会与单 key 回填形成环路.

        Note:
            失效不是读屏障：与 `invalidate()` 并发、未等其返回的读仍可能拿到
            失效前的值；保证的是失效返回后开始的新读不会命中旧值，
            且旧值不会被重新写回任何一层缓存.

        Args:
            *keys (str): 待失效的键；空参数直接返回.

        Returns:
            None: 无返回值.

        Raises:
            Exception: `on_remote_error="raise"` 且二级删除失败时抛出原始异常.
        """
        if not keys:
            return
        with self._key_locks.held(keys):
            try:
                self._begin_invalidation_locked(keys)
                for key in keys:
                    self._local.delete(key)
                remote = self._remote
                if remote is not None:
                    try:
                        remote.delete(list(keys))
                    except Exception as err:  # noqa: BLE001 - 远程失败交给统一策略处理
                        self._handle_remote_error("DEL", err)
            finally:
                self._end_invalidation_locked(keys)

    def _begin_invalidation_locked(self, keys: tuple[str, ...]) -> None:
        """登记失效窗口并作废已有 flight；调用方必须持有这些 key 的锁.

        Args:
            keys (tuple[str, ...]): 已加锁的 key 集合.

        Returns:
            None: 无返回值.

        设计逻辑：窗口登记与 flight 标记在条件变量内原子完成；此后新建的 flight
        会在登记时看到窗口并自带不可回填标记，因此不依赖窗口结束后再补一次标记.
        """
        with self._condition:
            for key in keys:
                self._invalidating_keys.add(key)
                flight = self._inflight.get(key)
                if flight is not None:
                    flight.accept_backfill = False

    def _end_invalidation_locked(self, keys: tuple[str, ...]) -> None:
        """结束失效窗口；调用方必须持有这些 key 的锁.

        Args:
            keys (tuple[str, ...]): 已加锁的 key 集合.

        Returns:
            None: 无返回值.

        设计逻辑：窗口结束之后新建的 flight 才允许回填；窗口内开始的远程读
        无论何时完成都已被标记，不会把删除前的旧值写回.
        """
        with self._condition:
            self._invalidating_keys.difference_update(keys)

    def stats(self) -> CacheStats:
        """返回当前统计快照.

        Returns:
            CacheStats: 同一时刻的累计计数与在途加载数.

        设计逻辑：所有字段在同一把条件变量锁内复制，
        快照内部自洽，不会出现命中数与在途数来自不同时刻的组合.
        """
        with self._condition:
            return CacheStats(
                hits=self._hits,
                misses=self._misses,
                local_hits=self._local_hits,
                remote_hits=self._remote_hits,
                loads=self._loads,
                remote_errors=self._remote_errors,
                singleflight_waits=self._singleflight_waits,
                rejected=self._rejected,
                fallbacks=self._fallbacks,
                in_flight=len(self._inflight),
                abandoned_loads=self._abandoned_loads,
            )

    def _record_remote_hit(
        self,
        key: str,
        value: bytes | None,
        flight: _Flight,
    ) -> None:
        """统计远程命中，并仅在读取未跨越失效时回填一级.

        Args:
            key (str): 缓存键.
            value (bytes | None): 远程返回值，可能为缓存的 None.
            flight (_Flight): 本次共享读的登记；被放弃或失效的加载不再回填.

        Returns:
            None: 无返回值.

        设计逻辑：远程值可以返回给并发调用，但只有 flight 仍允许回填时才写一级.
        这里只写本地，检查与写入在条件变量内原子完成：失效窗口的登记也在条件
        变量内，因此不会与回填交错；不占 key 锁，读不会被慢速远程删除阻塞.
        """
        with self._condition:
            if flight.accept_backfill and not flight.abandoned:
                self._local_set(key, value)
            self._remote_hits += 1
            self._hits += 1

    def _cache_loader_result(
        self,
        key: str,
        value: bytes | None,
        ttl: float,
        flight: _Flight,
    ) -> None:
        """在 flight 仍允许回填时写入 loader 结果.

        Args:
            key (str): 缓存键.
            value (bytes | None): loader 返回值.
            ttl (float): 二级缓存过期秒数.
            flight (_Flight): 本次共享加载的登记；被放弃或失效的加载不再回填.

        Returns:
            None: 无返回值.

        设计逻辑：回填与远程删除按 key 共用写锁，防止旧 loader 在 invalidate
        删除后重新写回，同时不同 key 的远程写可以并行；
        失效窗口在 flight 创建时已登记，这里的标记检查与一级写入仍在同一临界区
        完成，远程写保持在条件锁外.
        """
        if value is None and not self._cache_none:
            return
        with self._key_locks.held((key,)):
            with self._condition:
                # 已失效的 flight 不得复活旧值；被放弃的加载迟到结果不能覆盖新值.
                cache_result = flight.accept_backfill and not flight.abandoned
                if cache_result:
                    self._local_set(key, value)
            if cache_result:
                self._remote_set(key, value, ttl)

    def _local_get(self, key: str) -> tuple[bool, bytes | None]:
        """读取一级并按 `local_ttl` 判断逻辑过期.

        Args:
            key (str): 缓存键.

        Returns:
            tuple[bool, bytes | None]: （是否有效命中，值）；缓存 `None` 时返回
            `(True, None)`，未命中或逻辑过期时返回 `(False, None)`.

        设计逻辑：`TTLCache.get` 的命中标记只覆盖它自身的 TTL；
        包装条目再检查 `expires_at`，从而让更短的 `local_ttl` 也能生效.
        逻辑过期时顺手物理删除该条目：`TTLCache(ttl=None)` 下过期项不会被
        `TTLCache` 自己清理，不删除会让从未再次命中的 key 永久占用内存.
        """

        hit, entry = self._local.get(key)
        if not hit or not isinstance(entry, _LocalEntry):
            return False, None
        if entry.expires_at <= time.monotonic():
            self._local.delete(key)
            return False, None
        if isinstance(entry.value, _CachedNone):
            return True, None
        return True, entry.value

    def _local_set(self, key: str, value: bytes | None) -> None:
        """写入一级并记录逻辑过期时间.

        Args:
            key (str): 缓存键.
            value (bytes | None): 缓存值；`None` 用内部哨兵表示.

        Returns:
            None: 无返回值.

        设计逻辑：包装值的实际寿命同时受 `local_ttl` 与 `TTLCache` 自身 TTL 约束，
        两者谁先到期谁生效.
        """

        payload: bytes | _CachedNone = _CACHED_NONE if value is None else value
        self._local.set(key, _LocalEntry(time.monotonic() + self._local_ttl, payload))

    def _remote_read(self, key: str) -> tuple[bool, bytes | None]:
        """读取二级并把失败交给统一策略.

        Args:
            key (str): 缓存键.

        Returns:
            tuple[bool, bytes | None]: （是否命中，值）.

        Raises:
            Exception: `on_remote_error="raise"` 时原样抛出远程异常.

        设计逻辑：`fallback` 模式把远程失败当作未命中，继续走 loader；
        保留哨兵只在开启负缓存时解释，未开启时视为未命中，避免返回内部标记.
        """

        remote = self._remote
        if remote is None:
            return False, None
        try:
            values = remote.get_many([key])
        except Exception as err:  # noqa: BLE001 - 远程失败交给统一策略处理
            self._handle_remote_error("GET", err)
            return False, None
        raw = values[0] if values else None
        if raw is None:
            return False, None
        if raw == _REMOTE_NONE:
            return (True, None) if self._cache_none else (False, None)
        return True, raw

    def _remote_set(self, key: str, value: bytes | None, ttl: float) -> None:
        """写入二级并把失败交给统一策略.

        Args:
            key (str): 缓存键.
            value (bytes | None): 缓存值；`None` 只在开启负缓存时写入哨兵.
            ttl (float): 本次写入的过期秒数，已通过校验.

        Raises:
            Exception: `on_remote_error="raise"` 时原样抛出远程异常.

        设计逻辑：写入二级发生在写一级之后，因此即使二级失败，
        `fallback` 模式仍能让后续调用命中一级；`raise` 模式则保留远程异常.
        """

        remote = self._remote
        if remote is None:
            return
        payload = _REMOTE_NONE if value is None else value
        try:
            remote.set({key: payload}, ttl=ttl)
        except Exception as err:  # noqa: BLE001 - 远程失败交给统一策略处理
            self._handle_remote_error("SET", err)

    def _handle_remote_error(self, operation: str, error: Exception) -> None:
        """累计远程失败并按策略返回或抛出.

        Args:
            operation (str): 远程操作名，用于日志.
            error (Exception): 原始远程异常.

        Returns:
            None: `fallback` 模式返回，调用方继续走本地或 loader.

        Raises:
            Exception: `on_remote_error="raise"` 时原样抛回 `error`.

        设计逻辑：计数与策略判断分开，`remote_errors` 统计所有远程失败，
        `fallbacks` 只统计真正按 `fallback` 继续的失败事件.
        """

        with self._condition:
            self._remote_errors += 1
            if self._on_remote_error == "fallback":
                self._fallbacks += 1
        if self._on_remote_error == "raise":
            raise error
        logger.warning("tiered cache remote %s failed; falling back (%s)", operation, type(error).__name__)

    def _wait_for_slot_locked(self, deadline: float, started_at: float) -> None:
        """在条件变量内等待一个在途加载名额.

        Args:
            deadline (float): 本次调用的等待截止单调时间.
            started_at (float): 本次调用开始等待名额的单调时间，用于识别挂死加载.

        Returns:
            None: 拿到名额后返回.

        Raises:
            TimeoutError: 截止时间前仍没有空闲名额，且没有可回收的挂死加载.

        设计逻辑：调用方必须已持有 `self._condition`；
        `Condition.wait` 会释放锁，因此等待期间其它线程可以完成加载并唤醒这里.
        等待超时后放弃一个在本次等待开始前就已登记的挂死加载并重试：
        挂死 loader 不能永久占满名额，而等待期间新启动的加载不受牵连.
        """
        while len(self._inflight) >= self._max_inflight:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if not self._abandon_hung_locked(started_at):
                    self._misses += 1
                    self._rejected += 1
                    raise self._timeout_error()
                # 腾出的名额可能被其它等待者先抢到，交给循环重新检查.
                self._condition.notify_all()
                continue
            self._condition.wait(remaining)

    def _abandon_hung_locked(self, started_at: float) -> bool:
        """放弃一个在等待者开始等名额之前就已登记的最老在途加载.

        Args:
            started_at (float): 等待者在本次调用中开始等待名额的单调时间.

        Returns:
            bool: 成功放弃并腾出名额时为 `True`；没有可放弃的加载时为 `False`.

        设计逻辑：等待者已经耗尽了完整的 `load_timeout`，因此在其开始等待前
        就存在的加载必然已运行至少 `load_timeout`，可以判定为挂死；用开始时间
        而不是“当前时间减登记时间”比较，避免超时瞬间的时钟粒度让边界判断抖动.
        等待期间新登记的加载不参与放弃，正常但较慢的加载仍受原有超时契约保护.
        放弃只释放名额、不中断挂死 loader 本身（同步无法安全终止线程），
        因此实际并发可能短暂超过 `max_inflight`；其迟到结果不再回填缓存，
        防止覆盖新加载写入的值.
        """
        oldest_key: str | None = None
        oldest_at = math.inf
        for key, flight in self._inflight.items():
            if flight.created_at <= started_at and flight.created_at < oldest_at:
                oldest_key = key
                oldest_at = flight.created_at
        if oldest_key is None:
            return False
        flight = self._inflight.pop(oldest_key)
        flight.abandoned = True
        self._abandoned_loads += 1
        logger.warning(
            "tiered cache load for %r exceeded load_timeout; abandoning in-flight load",
            oldest_key,
        )
        return True

    def _finish_value(self, key: str, flight: _Flight, value: bytes | None) -> None:
        """发布成功结果并移除在途登记.

        Args:
            key (str): 缓存键.
            flight (_Flight): leader 持有的共享状态.
            value (bytes | None): loader 返回值.

        Returns:
            None: 无返回值.

        设计逻辑：结果与移除登记在同一临界区完成，之后才设置事件；
        等待者醒来时一定能看到最终值，且新调用可以开始新一轮加载.
        """

        with self._condition:
            flight.value = value
            flight.error = None
            flight.aborted = False
            if self._inflight.get(key) is flight:
                del self._inflight[key]
            self._condition.notify_all()
        flight.event.set()

    def _finish_error(self, key: str, flight: _Flight, error: Exception) -> None:
        """发布失败结果并移除在途登记.

        Args:
            key (str): 缓存键.
            flight (_Flight): leader 持有的共享状态.
            error (Exception): loader 或远程写入的普通异常.

        Returns:
            None: 无返回值.

        设计逻辑：错误与移除登记在同一临界区完成；
        等待者会收到同一个异常对象，leader 随后把异常继续抛给调用方.
        只有 `Exception` 才允许共享，控制流中断走 `_finish_abort`.
        """

        with self._condition:
            flight.value = None
            flight.error = error
            flight.aborted = False
            if self._inflight.get(key) is flight:
                del self._inflight[key]
            self._condition.notify_all()
        flight.event.set()

    def _finish_abort(self, key: str, flight: _Flight) -> None:
        """发布控制流中断并移除在途登记.

        Args:
            key (str): 缓存键.
            flight (_Flight): leader 持有的共享状态.

        Returns:
            None: 无返回值.

        设计逻辑：`KeyboardInterrupt`、`SystemExit`、`CancelledError` 不是
        “加载结果”，不能让等待者重复抛出同一对象；等待者收到一个普通
        `RuntimeError`，leader 自己仍抛出原始中断.
        """

        with self._condition:
            flight.value = None
            flight.error = None
            flight.aborted = True
            if self._inflight.get(key) is flight:
                del self._inflight[key]
            self._condition.notify_all()
        flight.event.set()

    def _timeout_error(self) -> TimeoutError:
        """构造统一的等待超时异常.

        Returns:
            TimeoutError: 带配置值的运行时异常.
        """
        return TimeoutError(f"tiered cache load wait timed out after {self._load_timeout:g}s")


__all__ = ("TieredCache",)
