#!/usr/bin/python3

# @Author : 0xfe
# @File   : tiered.py
# @Time   : 2026/12/05

"""同步两级缓存：本地 `TTLCache` + 可插拔远程存储 + 单飞加载.

读路径固定为一级、二级、loader；同一 key 的并发加载只执行一次.
依赖方向：本模块依赖 `omniutils.infra.cache`（`TTLCache`）与同包的 `store`，
不依赖 `client`，因此远程存储可以是任意实现 `CacheStore` 的对象.
关键取舍：单飞注册表由一把条件变量保护，loader 与远程 I/O 都在锁外执行；
等待者不持有锁，只等待每个在途加载自己的事件，并受 `load_timeout` 约束.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable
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


@dataclass
class _Flight:
    """一个 key 的在途加载共享状态.

    设计逻辑：leader 执行 loader 后先写入结果或错误，再设置 `event`；
    等待者只在事件上阻塞，不参与注册表锁，也不会取消 leader 的加载.
    `value`、`error` 与 `aborted` 只在 `event` 设置后读取，事件提供必要的可见性顺序.
    `error` 只保存 `Exception`：`KeyboardInterrupt`、`SystemExit` 和
    `CancelledError` 属于控制流中断，不能共享给等待者，否则会打断无关线程.
    """

    event: Event = field(default_factory=Event)
    value: bytes | None = None
    error: Exception | None = None
    aborted: bool = False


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
        一级缓存的容量与自身 TTL 由调用方控制；`local_ttl` 只负责逻辑过期，
        不会主动删除底层条目。
        需要回收内存时，请给 `local` 设置 `maxsize` 或更短的自身 TTL，
        并且不要与其它原始值共享同一个 `TTLCache`.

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
        self._condition = Condition()
        # 失效代数与回填共用条件锁；写锁只串行化 loader 回填和 invalidate 的远程删除，
        # 避免旧 loader 在删除完成后重新写回二级缓存.
        self._mutation_lock = Lock()
        self._generation = 0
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

    def get_or_load(
        self,
        key: str,
        loader: _Loader,
        *,
        ttl: float | None = None,
    ) -> bytes | None:
        """读取缓存，未命中时执行 loader 并回填.

        读路径依次为一级、二级、loader；同一 key 的并发调用只执行一次 loader.
        等待共享结果或加载名额受 `load_timeout` 约束，超时抛出 `TimeoutError`.
        设计逻辑：一级命中与二级回填在锁外完成，只有注册表与计数器在锁内更新；
        leader 执行 loader 前一定释放锁，等待者也不持有锁，避免慢加载阻塞其它 key.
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

        设计逻辑：`misses` 统计所有两级未命中并进入加载路径的调用；
        `loads` 只统计实际执行 loader 的 leader，二者之差即单飞合并的次数.
        """
        remote_ttl = self._remote_ttl if ttl is None else _require_positive_seconds("ttl", ttl)
        deadline = time.monotonic() + self._load_timeout
        with self._condition:
            generation = self._generation
        found, value = self._local_get(key)
        if found:
            with self._condition:
                self._local_hits += 1
                self._hits += 1
            return value
        if self._remote is not None:
            found, value = self._remote_read(key)
            if found:
                self._record_remote_hit(key, value, generation)
                return value
        leader = False
        flight: _Flight
        with self._condition:
            # 读二级期间可能有其它线程完成加载并写回一级，这里再检查一次.
            found, value = self._local_get(key)
            if found:
                self._local_hits += 1
                self._hits += 1
                return value
            current = self._inflight.get(key)
            if current is None:
                self._wait_for_slot_locked(deadline)
                found, value = self._local_get(key)
                if found:
                    self._local_hits += 1
                    self._hits += 1
                    return value
                current = self._inflight.get(key)
            if current is None:
                flight = _Flight()
                self._inflight[key] = flight
                self._misses += 1
                self._loads += 1
                leader = True
            else:
                flight = current
                self._misses += 1
                self._singleflight_waits += 1
        if not leader:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not flight.event.wait(remaining):
                with self._condition:
                    self._rejected += 1
                raise self._timeout_error()
            if flight.aborted:
                raise RuntimeError("tiered cache load was aborted by the leader") from None
            if flight.error is not None:
                raise flight.error
            return flight.value
        try:
            result = loader(key)
        except BaseException as err:
            if isinstance(err, Exception):
                self._finish_error(key, flight, err)
            else:
                self._finish_abort(key, flight)
            raise
        try:
            self._cache_loader_result(key, result, remote_ttl, generation)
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

        设计逻辑：一级没有单键删除接口，这里写入一个逻辑上立即过期的占位条目；
        读取时会把它当作未命中，后续 loader 会覆盖它.
        二级删除失败按 `on_remote_error` 处理；`fallback` 模式计数后继续，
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
        with self._condition:
            self._generation += 1
        with self._mutation_lock:
            tombstone = _LocalEntry(-math.inf, _CACHED_NONE)
            for key in keys:
                self._local.set(key, tombstone)
            if self._remote is None:
                return
            try:
                self._remote.delete(list(keys))
            except Exception as err:  # noqa: BLE001 - 远程失败交给统一策略处理
                self._handle_remote_error("DEL", err)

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
            )

    def _record_remote_hit(self, key: str, value: bytes | None, generation: int) -> None:
        """统计远程命中，并仅在读取未跨越失效时回填一级.

        Args:
            key (str): 缓存键.
            value (bytes | None): 远程返回值，可能为缓存的 None.
            generation (int): 本次读取开始时的失效代数.

        Returns:
            None: 无返回值.
        """
        with self._condition:
            # 旧结果可以返回给并发调用，但不能在失效完成后重新污染一级缓存.
            if generation == self._generation:
                self._local_set(key, value)
            self._remote_hits += 1
            self._hits += 1

    def _cache_loader_result(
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
        with self._mutation_lock:
            with self._condition:
                cache_result = generation == self._generation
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

    def _wait_for_slot_locked(self, deadline: float) -> None:
        """在条件变量内等待一个在途加载名额.

        Args:
            deadline (float): 本次调用的等待截止单调时间.

        Returns:
            None: 拿到名额后返回.

        Raises:
            TimeoutError: 截止时间前仍没有空闲名额.

        设计逻辑：调用方必须已持有 `self._condition`；
        `Condition.wait` 会释放锁，因此等待期间其它线程可以完成加载并唤醒这里.
        超时同时计入 `misses` 与 `rejected`，因为该调用确实两级都未命中.
        """

        while len(self._inflight) >= self._max_inflight:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._misses += 1
                self._rejected += 1
                raise self._timeout_error()
            self._condition.wait(remaining)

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
