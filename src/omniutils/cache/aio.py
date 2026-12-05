#!/usr/bin/python3

# @Author : 0xfe
# @File   : aio.py
# @Time   : 2026/12/05

"""异步两级缓存：本地 `TTLCache` + 异步远程存储 + 单飞加载.

语义与同步版本一致，差异只在等待与取消：
同一 key 的加载被包装成一个共享 `asyncio.Task`，所有调用者都用 `shield` 等待它；
因此一个等待者超时或被取消，不会取消共享加载，也不影响其它等待者.
依赖方向：本模块只依赖标准库与同包 `store` / `infra.cache`，不依赖 `client`.
关键取舍：实例绑定一个事件循环；注册表与容量条件由 `asyncio.Condition` 协调，
但 loader 与远程 I/O 都在锁外执行，`stats()` 直接读取单线程内维护的整数.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Awaitable, Callable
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
    读路径：一级命中直接返回；否则 `await` 二级；仍未命中才执行 loader.
    设计逻辑：同一 key 的在途加载是一个共享 `asyncio.Task`，
    每个调用者通过 `asyncio.shield` 等待，取消或超时只影响自己.
    不同 key 的同时加载数受 `max_inflight` 限制，等待名额同样受 `load_timeout` 约束.

    Args:
        local (TTLCache): 一级缓存实例，调用方负责其容量与自身 TTL.
        remote (AsyncCacheStore | None): 二级缓存；`None` 表示只使用本地缓存.
        local_ttl (float): 一级条目的逻辑存活秒数，必须为正数.
            实际寿命取它与 `TTLCache` 自身 TTL 的较短者.
        remote_ttl (float): 写入二级缓存的默认过期秒数，必须为正数.
        max_inflight (int, optional): 不同 key 同时在途的 loader 上限，默认 128.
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
        一级缓存的容量与自身 TTL 由调用方控制；`local_ttl` 只负责逻辑过期，
        不会主动删除底层条目。
        需要回收内存时，请给 `local` 设置 `maxsize` 或更短的自身 TTL，
        并且不要与其它原始值共享同一个 `TTLCache`.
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
            load_timeout (float, optional): 等待超时秒数，默认 5.0.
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
        # 与同步实现一致：写锁只串行化 loader 回填和 invalidate 的远程删除，
        # 失效代数检查与一级回填则在条件锁内共同完成.
        self._mutation_lock = asyncio.Lock()
        self._generation = 0
        self._inflight: dict[str, asyncio.Task[bytes | None]] = {}
        self._hits = 0
        self._misses = 0
        self._local_hits = 0
        self._remote_hits = 0
        self._loads = 0
        self._remote_errors = 0
        self._singleflight_waits = 0
        self._rejected = 0
        self._fallbacks = 0

    async def get_or_load(
        self,
        key: str,
        loader: _AsyncLoader,
        *,
        ttl: float | None = None,
    ) -> bytes | None:
        """读取缓存，未命中时执行异步 loader 并回填.

        读路径依次为一级、二级、loader；同一 key 的并发调用共享一个加载任务.
        等待共享结果或加载名额受 `load_timeout` 约束，超时抛出 `TimeoutError`.
        设计逻辑：共享加载任务独立于任一等待者，所有等待都用 `shield` 保护；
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
            Exception: loader 或远程存储在 `raise` 模式下抛出的原始异常.

        设计逻辑：`misses` 统计所有两级未命中并进入加载路径的调用；
        `loads` 只统计实际创建共享加载任务的 leader，二者之差即单飞合并的次数.
        """
        remote_ttl = self._remote_ttl if ttl is None else _require_positive_seconds("ttl", ttl)
        deadline = time.monotonic() + self._load_timeout
        async with self._condition:
            generation = self._generation
        found, value = self._local_get(key)
        if found:
            self._local_hits += 1
            self._hits += 1
            return value
        if self._remote is not None:
            found, value = await self._remote_read(key)
            if found:
                await self._record_remote_hit(key, value, generation)
                return value
        leader = False
        task: asyncio.Task[bytes | None]
        async with self._condition:
            # 读二级期间可能有其它任务完成加载并写回一级，这里再检查一次.
            found, value = self._local_get(key)
            if found:
                self._local_hits += 1
                self._hits += 1
                return value
            current = self._inflight.get(key)
            if current is None:
                await self._wait_for_slot_locked(deadline)
                found, value = self._local_get(key)
                if found:
                    self._local_hits += 1
                    self._hits += 1
                    return value
                current = self._inflight.get(key)
            if current is None:
                task = asyncio.create_task(self._load(key, loader, remote_ttl, generation))
                task.add_done_callback(_consume_task_exception)
                self._inflight[key] = task
                self._misses += 1
                self._loads += 1
                leader = True
            else:
                task = current
                self._misses += 1
                self._singleflight_waits += 1
        if not leader:
            return await self._wait_for_shared(task, deadline)
        return await asyncio.shield(task)

    async def invalidate(self, *keys: str) -> None:
        """同时让一级与二级缓存失效.

        设计逻辑：一级写入逻辑上立即过期的占位条目；
        二级删除失败按 `on_remote_error` 处理，`fallback` 模式计数后继续，
        `raise` 模式抛出原始异常，但本地占位已经生效.
        失效推进会作废此前开始的远程读与 loader 回填，避免旧值重新进入缓存.
        代数按实例全局计数，因此任一 key 的失效都会使其它 key 的并发回填保守地跳过.

        Args:
            *keys (str): 待失效的键；空参数直接返回.

        Returns:
            None: 无返回值.

        Raises:
            Exception: `on_remote_error="raise"` 且二级删除失败时抛出原始异常.
        """
        if not keys:
            return
        async with self._condition:
            self._generation += 1
        async with self._mutation_lock:
            tombstone = _LocalEntry(-math.inf, _CACHED_NONE)
            for key in keys:
                self._local.set(key, tombstone)
            if self._remote is None:
                return
            try:
                await self._remote.delete(list(keys))
            except Exception as err:  # noqa: BLE001 - 远程失败交给统一策略处理
                self._handle_remote_error("DEL", err)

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
        )

    async def _load(
        self,
        key: str,
        loader: _AsyncLoader,
        ttl: float,
        generation: int,
    ) -> bytes | None:
        """执行共享加载并回填缓存，结束时移除在途登记.

        Args:
            key (str): 缓存键.
            loader (Callable[[str], Awaitable[bytes | None]]): 回源协程函数.
            ttl (float): 本次写入二级的过期秒数，已通过校验.
            generation (int): 发起加载时的失效代数；中途失效则丢弃回填.

        Returns:
            bytes | None: loader 的返回值.

        Raises:
            Exception: loader 或 `raise` 模式下的远程写入异常.

        设计逻辑：共享任务独立于等待者，自身在 `finally` 中清理注册表；
        即使 leader 被取消，只要共享任务还在运行，等待者仍能拿到结果.
        """
        try:
            result = await loader(key)
            await self._cache_loader_result(key, result, ttl, generation)
            return result
        finally:
            current = asyncio.current_task()
            async with self._condition:
                if self._inflight.get(key) is current:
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
            Exception: 共享任务本身抛出的异常，原样传播.

        设计逻辑：用 `asyncio.wait` 观察 `shield` 包装，而不是让 `wait_for`
        直接等待任务；这样超时或取消只会取消 `shield` 包装，不会取消共享任务.
        `asyncio.wait` 超时与任务自身抛出的 `TimeoutError` 因此可以被区分.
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
        return await waiter

    async def _wait_for_slot_locked(self, deadline: float) -> None:
        """在条件变量内等待一个在途加载名额.

        Args:
            deadline (float): 本次调用的等待截止单调时间.

        Returns:
            None: 拿到名额后返回.

        Raises:
            TimeoutError: 截止时间前仍没有空闲名额.

        设计逻辑：调用方必须已持有 `self._condition`；
        `Condition.wait` 会释放锁，因此等待期间其它任务可以完成加载并唤醒这里.
        超时同时计入 `misses` 与 `rejected`，因为该调用确实两级都未命中.
        """
        while len(self._inflight) >= self._max_inflight:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._misses += 1
                self._rejected += 1
                raise self._timeout_error()
            try:
                await asyncio.wait_for(self._condition.wait(), timeout=remaining)
            except TimeoutError:
                self._misses += 1
                self._rejected += 1
                raise self._timeout_error() from None

    async def _record_remote_hit(self, key: str, value: bytes | None, generation: int) -> None:
        """统计远程命中，并仅在读取未跨越失效时回填一级.

        Args:
            key (str): 缓存键.
            value (bytes | None): 远程返回值，可能为缓存的 None.
            generation (int): 本次读取开始时的失效代数.

        Returns:
            None: 无返回值.
        """
        async with self._condition:
            # 旧结果可以返回给并发调用，但不能在失效完成后重新污染一级缓存.
            if generation == self._generation:
                self._local_set(key, value)
            self._remote_hits += 1
            self._hits += 1

    async def _cache_loader_result(
        self,
        key: str,
        value: bytes | None,
        ttl: float,
        generation: int,
    ) -> None:
        """在失效代数未变化时回填 loader 结果.

        Args:
            key (str): 缓存键.
            value (bytes | None): loader 返回值.
            ttl (float): 二级缓存过期秒数.
            generation (int): loader 发起时的失效代数.

        Returns:
            None: 无返回值.

        设计逻辑：回填与远程删除共用写锁，防止旧 loader 在 invalidate 删除后重新写回；
        条件锁内同时检查代数与写一级，避免检查和使用之间发生失效.
        """
        if value is None and not self._cache_none:
            return
        async with self._mutation_lock:
            async with self._condition:
                cache_result = generation == self._generation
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
        """
        hit, entry = self._local.get(key)
        if not hit or not isinstance(entry, _LocalEntry):
            return False, None
        if entry.expires_at <= time.monotonic():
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
