#!/usr/bin/python3

# @Author : 0xfe
# @File   : aio.py
# @Time   : 2026/12/05

"""异步两级缓存：本地 `TTLCache` + 异步远程存储 + 单飞加载.

语义与同步版本一致，差异只在等待与取消：
同一 key 的缺失被包装成一个共享 `asyncio.Task`，leader 先读二级再执行 loader，
所有调用者都用 `shield` 等待它；因此一个等待者超时或被取消，
不会取消共享加载，也不影响其它等待者. 二级读取同样被合并，避免并发打远端.
依赖方向：本模块只依赖标准库与同包 `store` / `infra.cache`，不依赖 `client`.
关键取舍：实例绑定一个事件循环；注册表与容量条件由 `asyncio.Condition` 协调，
但 loader 与远程 I/O 都在锁外执行，`stats()` 直接读取单线程内维护的整数.
失效按 key 生效：`invalidate()` 只作废同一 key 的并发回填，不影响其它 key.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Literal

from omniutils.cache.store import (
    _CACHED_NONE,
    _REMOTE_NONE,
    AsyncCacheStore,
    CacheStats,
    _CachedNone,
    _LocalEntry,
    _require_positive_int,
    _require_positive_seconds,
)
from omniutils.infra.cache import TTLCache

logger = logging.getLogger(__name__)

type _AsyncLoader = Callable[[str], Awaitable[bytes | None]]

# 失效风暴下最多重试几次“等完旧 flight 再按新代数重读”，超过按加载超时处理.
_MAX_STALE_FLIGHT_RETRIES = 8


@dataclass
class _AsyncFlight:
    """一个 key 的共享读任务与其回填许可.

    失效之后开始的调用不能复用失效前创建的共享任务，否则会拿到旧值；
    `accept_backfill` 由 `invalidate()` 的失效窗口作废：窗口开始前已存在的 flight
    被显式清除，窗口内新建的 flight 在创建时就带不可回填标记，用于识别陈旧 flight
    并阻止失效前开始的远程读/loader 结果写回缓存.
    `task` 在创建任务后回填：注册与赋值之间没有 await，任务不可能先运行，
    因此等待者读到的 `task` 一定已经就绪.
    `created_at` 用于识别长时间未返回的挂死加载；`abandoned` 标记它已被名额
    等待者放弃，后续结果同样不再回填缓存.
    """

    task: asyncio.Task[bytes | None] = field(init=False)
    created_at: float = field(default_factory=time.monotonic)
    accept_backfill: bool = True
    abandoned: bool = False


class _AsyncKeyLock:
    """单个 key 的异步互斥锁与引用计数."""

    __slots__ = ("lock", "refs")

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.refs = 0


class _AsyncKeyLockTable:
    """按 key 分配的互斥锁表，供回填与失效按 key 串行化.

    设计逻辑：远程写/删除只需要与同一个 key 的其它写操作互斥；
    一把全局写锁会让慢 key 的远程 I/O 阻塞所有 key.
    实例与 `asyncio.Lock` 一样绑定单个事件循环；锁表的查表与计数之间
    没有 await，其它任务不会看到中间状态.
    """

    __slots__ = ("_entries",)

    def __init__(self) -> None:
        self._entries: dict[str, _AsyncKeyLock] = {}

    @asynccontextmanager
    async def held(self, keys: tuple[str, ...]) -> AsyncIterator[None]:
        """按 key 字典序依次加锁，退出时逆序释放.

        Args:
            keys (tuple[str, ...]): 需要加锁的 key 集合，重复项自动去重.

        Yields:
            None: 持锁期间的控制权.

        设计逻辑：所有调用方都按同一全序加锁，多 key 的 invalidate 与
        单 key 的回填不会形成环路等待；不同 key 之间完全并行.
        """
        acquired: list[tuple[str, asyncio.Lock]] = []
        try:
            # 必须逐项登记已获取的锁：列表推导式先完整求值再 extend，
            # 在等后续 key 时被取消会把已拿到的锁丢在临时列表里，
            # finally 无法释放，该 key 会永久死锁.
            for key in sorted(set(keys)):
                # 取消安全优先于 PERF401：extend + 列表推导式会在取消时丢失已获取的锁.
                acquired.append((key, await self._acquire(key)))  # noqa: PERF401
            yield
        finally:
            for key, lock in reversed(acquired):
                self._release(key, lock)

    async def _acquire(self, key: str) -> asyncio.Lock:
        entry = self._entries.get(key)
        if entry is None:
            entry = _AsyncKeyLock()
            self._entries[key] = entry
        entry.refs += 1
        lock = entry.lock
        try:
            await lock.acquire()
        except BaseException:
            # 等待锁时被取消：锁没有拿到，必须回滚引用计数，
            # 否则锁表项永远不会被回收.
            entry.refs -= 1
            if entry.refs <= 0 and self._entries.get(key) is entry:
                del self._entries[key]
            raise
        return lock

    def _release(self, key: str, lock: asyncio.Lock) -> None:
        lock.release()
        entry = self._entries.get(key)
        if entry is not None and entry.lock is lock:
            entry.refs -= 1
            if entry.refs <= 0:
                del self._entries[key]


def _consume_task_exception(task: asyncio.Task[bytes | None]) -> None:
    """读取共享任务的异常，避免未等待的任务触发“异常未取回”告警.

    Args:
        task (asyncio.Task[bytes | None]): 已完成的共享加载任务.

    Returns:
        None: 无返回值.

    设计逻辑：等待者可能全部超时或被取消，此时没有协程 `await` 该任务；
    在完成回调里显式读取一次异常，既保留给后续等待者重新抛出，
    也避免事件循环把同一异常再报告为未取回.
    """
    if task.cancelled():
        return
    try:
        exception = task.exception()
    except asyncio.CancelledError:
        return
    if exception is not None:
        logger.debug("shared tiered cache load failed: %s", exception)


class AsyncTieredCache:
    """异步两级缓存，绑定创建后首次使用的事件循环.

    一级是调用方传入的 `TTLCache`，二级是可选 `AsyncCacheStore`.
    读路径：一级命中直接返回；否则由共享任务读二级；仍未命中才执行 loader.
    设计逻辑：同一 key 的在途缺失读是一个共享 `asyncio.Task`，
    每个调用者通过 `asyncio.shield` 等待，取消或超时只影响自己.
    不同 key 的同时加载数受 `max_inflight` 限制，等待名额同样受 `load_timeout` 约束.

    Args:
        local (TTLCache): 一级缓存实例，调用方负责其容量与自身 TTL.
        remote (AsyncCacheStore | None): 二级缓存；`None` 表示只使用本地缓存.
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
        实例与 `asyncio` 原语一样绑定单个事件循环，不应跨循环或跨线程复用.
        一级缓存的容量与自身 TTL 由调用方控制；`local_ttl` 负责逻辑过期，
        读取到逻辑过期条目时会顺手删除该条目，但从未再次访问的条目不会被主动清理。
        需要严格回收内存时，请给 `local` 设置 `maxsize` 或更短的自身 TTL，
        并且不要与其它原始值共享同一个 `TTLCache`.
        `max_inflight` 是活跃登记上限，不是任务总数上限：被放弃的挂死任务不会被
        取消（取消会改变 leader 的返回语义，且用户 loader 未必可取消），
        它会继续在事件循环中运行，因此实际并发可能短暂超出该上限.
    """

    def __init__(
        self,
        *,
        local: TTLCache,
        remote: AsyncCacheStore | None = None,
        local_ttl: float,
        remote_ttl: float,
        max_inflight: int = 128,
        load_timeout: float = 5.0,
        on_remote_error: Literal["fallback", "raise"] = "fallback",
        cache_none: bool = False,
    ) -> None:
        """初始化异步两级缓存.

        Args:
            local (TTLCache): 一级缓存实例.
            remote (AsyncCacheStore | None, optional): 二级缓存，默认 `None`.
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
        self._condition = asyncio.Condition()
        # 按 key 的写锁：loader 回填与 invalidate 的远程删除只对同一个 key 互斥，
        # 慢 key 的远程 I/O 不会阻塞其它 key.
        self._key_locks = _AsyncKeyLockTable()
        # 正在失效的 key：窗口内新建的 flight 直接带不可回填标记.
        self._invalidating_keys: set[str] = set()
        self._inflight: dict[str, _AsyncFlight] = {}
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

    async def get_or_load(
        self,
        key: str,
        loader: _AsyncLoader,
        *,
        ttl: float | None = None,
    ) -> bytes | None:
        """读取缓存，未命中时执行异步 loader 并回填.

        读路径依次为一级、二级、loader；同一 key 的并发缺失共享一个读任务，
        leader 先读二级，未命中再执行 loader，避免并发打远端.
        等待共享结果或加载名额受 `load_timeout` 约束，超时抛出 `TimeoutError`.
        设计逻辑：共享任务独立于任一等待者，所有等待都用 `shield` 保护；
        等待者超时或被取消不会取消共享任务，也不会影响其它等待者.
        二级失败按 `on_remote_error` 处理；`fallback` 模式继续加载并计数，
        `raise` 模式原样抛出远程异常.

        Args:
            key (str): 缓存键.
            loader (Callable[[str], Awaitable[bytes | None]]): 回源协程函数.
            ttl (float | None, optional): 本次写入二级缓存的过期秒数；
                `None` 使用构造时的 `remote_ttl`. 不改变一级逻辑 TTL.

        Returns:
            bytes | None: 缓存值或 loader 返回值；loader 返回 `None` 时返回 `None`.

        Raises:
            TimeoutError: 等待共享加载结果或加载名额超过 `load_timeout`.
            asyncio.CancelledError: 调用方取消等待；共享加载仍会继续.
            RuntimeError: 共享加载被取消或抛控制流中断时，等待者收到普通错误.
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
                self._local_hits += 1
                self._hits += 1
                return value
            leader = False
            stale = False
            flight: _AsyncFlight
            async with self._condition:
                # 登记前可能有其它任务完成加载并写回一级，这里再检查一次.
                found, value = self._local_get(key)
                if found:
                    self._local_hits += 1
                    self._hits += 1
                    return value
                current = self._inflight.get(key)
                if current is None:
                    await self._wait_for_slot_locked(deadline, started_at)
                    found, value = self._local_get(key)
                    if found:
                        self._local_hits += 1
                        self._hits += 1
                        return value
                    current = self._inflight.get(key)
                if current is None:
                    flight = _AsyncFlight()
                    # 失效窗口内新建的加载其远程读可能早于删除，结果不得回填.
                    if key in self._invalidating_keys:
                        flight.accept_backfill = False
                    task = asyncio.create_task(self._load(key, loader, remote_ttl, flight))
                    task.add_done_callback(_consume_task_exception)
                    flight.task = task
                    self._inflight[key] = flight
                    leader = True
                else:
                    flight = current
                    # 失效之后开始的调用不能加入失效前创建的共享任务，否则会拿到旧值；
                    # 先等旧任务结束，再重新走一遍读路径.
                    stale = not current.accept_backfill
                    self._misses += 1
                    self._singleflight_waits += 1
            if leader:
                return await asyncio.shield(flight.task)
            result = await self._wait_for_shared(flight.task, deadline)
            if stale:
                stale_retries += 1
                if stale_retries > _MAX_STALE_FLIGHT_RETRIES:
                    self._rejected += 1
                    raise self._timeout_error()
                continue
            return result

    async def invalidate(self, *keys: str) -> None:
        """同时让一级与二级缓存失效.

        设计逻辑：一级直接删除条目；二级删除失败按 `on_remote_error` 处理，
        `fallback` 模式计数后继续，`raise` 模式抛出原始异常，但本地条目已删除.
        失效只作用于给定 key：在 key 锁内把该 key 当前与窗口期间新建的 flight
        标记为不可回填，因此失效前开始的远程读/loader 结果不会重新进入缓存，
        而其它 key 的并发回填完全不受影响——不存实例级失效代数或全局窗口.
        起始与结束各标记一次：结束标记覆盖远程删除期间新建的 flight，
        其回填会阻塞在同一把 key 锁上，等锁释放时已能看到标记.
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
        async with self._key_locks.held(keys):
            try:
                await self._begin_invalidation_locked(keys)
                for key in keys:
                    self._local.delete(key)
                remote = self._remote
                if remote is not None:
                    try:
                        await remote.delete(list(keys))
                    except Exception as err:  # noqa: BLE001 - 远程失败交给统一策略处理
                        self._handle_remote_error("DEL", err)
            finally:
                # 同步清理，避免取消再次打断收尾而留下永久失效窗口.
                self._end_invalidation_locked(keys)

    async def _begin_invalidation_locked(self, keys: tuple[str, ...]) -> None:
        """登记失效窗口并作废已有 flight；调用方必须持有这些 key 的锁.

        Args:
            keys (tuple[str, ...]): 已加锁的 key 集合.

        Returns:
            None: 无返回值.

        设计逻辑：窗口登记与 flight 标记在条件变量内原子完成；此后新建的 flight
        会在登记时看到窗口并自带不可回填标记，因此不依赖窗口结束后再补一次标记.
        """
        async with self._condition:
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
        集合只在事件循环线程内访问，普通集合操作即可，无需再等条件变量，
        保证取消路径也能完成清理.
        """
        self._invalidating_keys.difference_update(keys)

    def stats(self) -> CacheStats:
        """返回当前统计快照.

        Returns:
            CacheStats: 当前累计计数与在途加载数.

        设计逻辑：异步实例的状态只在事件循环线程内修改，
        这里直接读取整数；调用方应在同一事件循环内读取，避免跨线程撕裂.
        """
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

    async def _load(
        self,
        key: str,
        loader: _AsyncLoader,
        ttl: float,
        flight: _AsyncFlight,
    ) -> bytes | None:
        """执行共享读路径：先读二级，未命中再执行 loader，并回填缓存.

        Args:
            key (str): 缓存键.
            loader (Callable[[str], Awaitable[bytes | None]]): 回源协程函数.
            ttl (float): 本次写入二级的过期秒数，已通过校验.
            flight (_AsyncFlight): 本次共享读的登记；被放弃或失效后不再回填.

        Returns:
            bytes | None: 二级命中值或 loader 的返回值.

        Raises:
            Exception: loader 或 `raise` 模式下的远程读写异常.

        设计逻辑：共享任务独立于等待者，自身在 `finally` 中清理注册表；
        即使 leader 被取消，只要共享任务还在运行，等待者仍能拿到结果.
        二级读取并入任务，使并发缺失只产生一次远端读.
        """
        try:
            if self._remote is not None:
                found, value = await self._remote_read(key)
                if found:
                    await self._record_remote_hit(key, value, flight)
                    return value
            self._misses += 1
            self._loads += 1
            result = await loader(key)
            await self._cache_loader_result(key, result, ttl, flight)
            return result
        finally:
            current = asyncio.current_task()
            async with self._condition:
                entry = self._inflight.get(key)
                if entry is not None and entry.task is current:
                    del self._inflight[key]
                self._condition.notify_all()

    async def _wait_for_shared(
        self,
        task: asyncio.Task[bytes | None],
        deadline: float,
    ) -> bytes | None:
        """在截止时间前等待共享加载任务.

        Args:
            task (asyncio.Task[bytes | None]): 共享加载任务.
            deadline (float): 本次调用的等待截止单调时间.

        Returns:
            bytes | None: 共享任务的返回值.

        Raises:
            TimeoutError: 超过截止时间仍未完成.
            asyncio.CancelledError: 等待者被取消；共享任务不受影响.
            RuntimeError: 共享任务被取消或抛控制流中断，等待者不重复抛出同一对象.
            Exception: 共享任务本身抛出的普通异常，原样传播.

        设计逻辑：用 `asyncio.wait` 观察 `shield` 包装，而不是让 `wait_for`
        直接等待任务；这样超时或取消只会取消 `shield` 包装，不会取消共享任务.
        `asyncio.wait` 超时与任务自身抛出的 `TimeoutError` 因此可以被区分.
        共享任务被取消时 `await` 会向每个等待者抛 `CancelledError`，把等待者
        自己的任务也标记为取消；这里按同步实现的 `aborted` 语义换成普通
        `RuntimeError`，只有等待者自身被取消才继续传播 `CancelledError`.
        """
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            self._rejected += 1
            raise self._timeout_error()
        waiter = asyncio.shield(task)
        try:
            done, _ = await asyncio.wait({waiter}, timeout=remaining)
        except BaseException:
            waiter.cancel()
            raise
        if not done:
            waiter.cancel()
            self._rejected += 1
            raise self._timeout_error()
        try:
            return await waiter
        except asyncio.CancelledError:
            if not task.cancelled():
                raise
            raise self._aborted_error() from None
        except Exception:
            raise
        except BaseException:  # noqa: BLE001 - 必须拦截控制流异常，不能广播给等待者
            # KeyboardInterrupt / SystemExit 不是加载结果，不能广播给所有等待者.
            raise self._aborted_error() from None

    def _aborted_error(self) -> RuntimeError:
        """构造共享加载被中断时的等待者异常.

        Returns:
            RuntimeError: 与同步实现同文案的普通错误.
        """
        return RuntimeError("tiered cache load was aborted by the leader")

    async def _wait_for_slot_locked(self, deadline: float, started_at: float) -> None:
        """在条件变量内等待一个在途加载名额.

        Args:
            deadline (float): 本次调用的等待截止单调时间.
            started_at (float): 本次调用开始等待名额的单调时间，用于识别挂死加载.

        Returns:
            None: 拿到名额后返回.

        Raises:
            TimeoutError: 截止时间前仍没有空闲名额，且没有可回收的挂死加载.

        设计逻辑：调用方必须已持有 `self._condition`；
        `Condition.wait` 会释放锁，因此等待期间其它任务可以完成加载并唤醒这里.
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
                self._condition.notify_all()
                continue
            try:
                await asyncio.wait_for(self._condition.wait(), timeout=remaining)
            except TimeoutError:
                if not self._abandon_hung_locked(started_at):
                    self._misses += 1
                    self._rejected += 1
                    raise self._timeout_error() from None
                self._condition.notify_all()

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
        放弃只释放名额、不取消挂死任务本身（取消会改变 leader 的返回语义，
        且用户 loader 未必可取消），因此实际并发可能短暂超过 `max_inflight`；
        其迟到结果不再回填缓存，防止覆盖新加载写入的值.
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

    async def _record_remote_hit(
        self,
        key: str,
        value: bytes | None,
        flight: _AsyncFlight,
    ) -> None:
        """统计远程命中，并仅在读取未跨越失效时回填一级.

        Args:
            key (str): 缓存键.
            value (bytes | None): 远程返回值，可能为缓存的 None.
            flight (_AsyncFlight): 本次共享读的登记；被放弃或失效的加载不再回填.

        Returns:
            None: 无返回值.

        设计逻辑：远程值可以返回给并发调用，但只有 flight 仍允许回填时才写一级.
        这里只写本地，检查与写入在条件变量内原子完成：失效窗口的登记也在条件
        变量内，因此不会与回填交错；不占 key 锁，读不会被慢速远程删除阻塞.
        """
        async with self._condition:
            if flight.accept_backfill and not flight.abandoned:
                self._local_set(key, value)
            self._remote_hits += 1
            self._hits += 1

    async def _cache_loader_result(
        self,
        key: str,
        value: bytes | None,
        ttl: float,
        flight: _AsyncFlight,
    ) -> None:
        """在 flight 仍允许回填时写入 loader 结果.

        Args:
            key (str): 缓存键.
            value (bytes | None): loader 返回值.
            ttl (float): 二级缓存过期秒数.
            flight (_AsyncFlight): 本次共享加载的登记；被放弃或失效的加载不再回填.

        Returns:
            None: 无返回值.

        设计逻辑：回填与远程删除按 key 共用写锁，防止旧 loader 在 invalidate
        删除后重新写回，同时不同 key 的远程写可以并行；
        标记检查、一级写入都在同一 key 锁内完成，远程写仍在条件锁外.
        """
        if value is None and not self._cache_none:
            return
        async with self._key_locks.held((key,)):
            async with self._condition:
                # 已失效的 flight 不得复活旧值；被放弃的加载迟到结果不能覆盖新值.
                cache_result = flight.accept_backfill and not flight.abandoned
                if cache_result:
                    self._local_set(key, value)
            if cache_result:
                await self._remote_set(key, value, ttl)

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

    async def _remote_read(self, key: str) -> tuple[bool, bytes | None]:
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
            values = await remote.get_many([key])
        except Exception as err:  # noqa: BLE001 - 远程失败交给统一策略处理
            self._handle_remote_error("GET", err)
            return False, None
        raw = values[0] if values else None
        if raw is None:
            return False, None
        if raw == _REMOTE_NONE:
            return (True, None) if self._cache_none else (False, None)
        return True, raw

    async def _remote_set(self, key: str, value: bytes | None, ttl: float) -> None:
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
            await remote.set({key: payload}, ttl=ttl)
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

        设计逻辑：异步实例的计数只在事件循环线程内修改，
        这里不需要额外加锁；`remote_errors` 统计所有远程失败，
        `fallbacks` 只统计真正按 `fallback` 继续的失败事件.
        """
        self._remote_errors += 1
        if self._on_remote_error == "fallback":
            self._fallbacks += 1
        if self._on_remote_error == "raise":
            raise error
        logger.warning("tiered cache remote %s failed; falling back (%s)", operation, type(error).__name__)

    def _timeout_error(self) -> TimeoutError:
        """构造统一的等待超时异常.

        Returns:
            TimeoutError: 带配置值的运行时异常.
        """
        return TimeoutError(f"tiered cache load wait timed out after {self._load_timeout:g}s")


__all__ = ("AsyncTieredCache",)
