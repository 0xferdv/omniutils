#!/usr/bin/python3

# @Author : 0xfe
# @File   : cache.py
# @Time   : 2026/12/05

"""进程内缓存：TTL 过期与 LRU 淘汰.

只依赖标准库；`wraps.memoize` 在这之上实现装饰器语义，缓存本身不感知调用方.
依赖方向：本模块不导入 `omniutils` 的其它层，`wraps` 与 `client` 可复用而不会形成环.
关键取舍：读写共用一把 `Lock`，临界区只做字典操作与单调时钟读取；
过期清扫利用"TTL 固定时插入顺序即过期顺序"这一不变量，
每次只处理真正过期的条目，锁内工作量与过期数量成正比，而不是与缓存规模成正比.
"""

from __future__ import annotations

import math
import time
from collections import OrderedDict
from threading import Lock
from typing import Any, NamedTuple

from omniutils.infra._fork import register_fork_reset
from omniutils.utils.validation import require_int, require_number


class CacheInfo(NamedTuple):
    """缓存统计.

    作为不可变快照返回，调用方无法通过它修改缓存内部计数；
    字段与 `functools.lru_cache` 的 `CacheInfo` 保持接近，便于调用方迁移.
    计数从缓存创建起累计，`clear()` 不会清零，需要重置时重建缓存.
    设计逻辑：用不可变 NamedTuple 而不是可变字典，
    快照可以安全地跨线程传递，也不会被调用方意外改写.

    Attributes:
        hits (int): 命中次数.
        misses (int): 未命中次数.
        curr_size (int): 当前缓存条目数.
        maxsize (int | None): 容量上限，None 表示不限制.
    """

    hits: int
    misses: int
    curr_size: int
    maxsize: int | None


class TTLCache:
    """按 key 缓存值，支持 TTL 过期与 LRU 淘汰，线程安全.

    设计逻辑：用 `OrderedDict` 同时承载 LRU 顺序与哈希查找；
    读取命中的条目移到末尾，容量超限时从头部淘汰最久未使用项.
    TTL 过期顺序另用一张按写入时刻插入的表记录（TTL 固定时插入顺序即过期顺序），
    LRU 顺序与过期顺序互不干扰，清扫时只处理真正的过期条目.
    TTL 使用单调时钟，避免系统时间回拨导致条目提前或延后过期.
    所有状态由一把 `Lock` 保护，临界区短且不执行用户代码.
    """

    def __init__(self, maxsize: int | None, ttl: float | None) -> None:
        """初始化缓存.

        参数在构造期校验并固定：容量与 TTL 不支持运行期修改，
        需要不同策略时请创建新缓存，避免改配置时与并发读写产生不一致.
        `maxsize=None` 时只依靠 TTL 与周期清扫控制内存；
        `ttl=None` 时条目永不过期，只受容量淘汰约束.
        设计逻辑：参数在构造期固定，运行期不再修改，
        因此读写路径不必为“配置变更”加额外的同步或重新计算.

        Args:
            maxsize (int | None): 条目上限，None 表示不限制.
            ttl (float | None): 条目存活秒数，None 表示不过期.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ValueError: maxsize 不是正整数，或 ttl 不是有限正数.

        设计逻辑：`NaN` 会让所有过期比较为假，`inf` 会让条目永不过期；
        布尔与浮点容量则会让上限语义含混，因此在构造期统一拒绝.
        """
        if maxsize is not None:
            require_int(maxsize, "maxsize", minimum=1)
        if ttl is not None:
            require_number(ttl, "ttl", minimum=0, exclusive_min=True)
        self._data: OrderedDict[Any, tuple[float, Any]] = OrderedDict()
        # 过期顺序表：key -> 与 `_data` 中相同的条目对象，按写入时刻插入.
        # TTL 固定时过期时刻随写入时刻单调递增，因此插入顺序即过期顺序；
        # 清扫只需要从头部检查，遇到未过期条目即可停止，锁内工作量与过期数量成正比.
        # 值保存条目对象本身而不是时刻，是为了用对象身份判断"记录是否属于当前代际"
        # （同一 key 被覆盖后旧记录可能尚未清扫，时钟精度不足时刻值可能相同）.
        self._expiry: dict[Any, tuple[float, Any]] = {}
        self._maxsize = maxsize
        self._ttl = ttl
        self._lock = Lock()
        self._hits = 0
        self._misses = 0
        # 每 N 次写入做一次全量过期清扫：`maxsize=None` 时没有容量淘汰，
        # 只靠 get 删除被访问的 key 会让过期项永久占用内存.
        self._writes = 0
        register_fork_reset(self)

    def _reset_after_fork(self) -> None:
        """fork 后在子进程里重建锁，继承的条目数据按写时复制保留.

        Returns:
            None: 无返回值.

        设计逻辑：fork 瞬间父进程其它线程可能正持有 `self._lock`，
        子进程继续使用会永久阻塞；数据本身没有跨进程共享的可变状态，
        因此只替换锁即可，命中统计也按子进程自己的增量继续累计.
        """
        self._lock = Lock()

    def get(self, key: Any) -> tuple[bool, Any]:
        """取缓存.

        用 `(是否命中, 值)` 而不是直接返回值：缓存值本身可以是 None，
        单独的 None 无法区分“未命中”和“命中了一个 None”.
        命中会把条目移到 LRU 末尾；过期条目在读取时立即删除并计入未命中.
        无 TTL 时跳过单调时钟读取，减少热路径开销.
        设计逻辑：命中判断与值返回合并成一次锁内操作，
        避免“先判断存在再取值”之间发生淘汰.

        Args:
            key (Any): 缓存键，必须可哈希.

        Returns:
            tuple[bool, Any]: （是否命中，命中的值）；未命中时为 (False, None).

        Raises:
            TypeError: `key` 不可哈希.
        """
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                self._misses += 1
                return False, None
            if self._ttl is not None:
                expire_at, value = entry
                if time.monotonic() >= expire_at:
                    del self._data[key]
                    self._expiry.pop(key, None)
                    self._misses += 1
                    return False, None
            else:
                # 无 TTL 时条目不会过期，省掉每次命中的单调时钟读取.
                value = entry[1]
            self._data.move_to_end(key)
            self._hits += 1
            return True, value

    def set(self, key: Any, value: Any) -> None:
        """写入缓存并按需淘汰最久未使用的条目.

        已存在的 key 会覆盖旧值并移到 LRU 末尾，不会重复占位.
        每 64 次写入做一次增量过期清扫：`maxsize=None` 时没有容量淘汰，
        只靠 `get` 删除被访问的 key 会让过期项永久占用内存.
        清扫只处理已经过期的条目，不扫描未过期部分，锁内工作量与缓存规模无关.
        清扫与容量淘汰都在锁内完成，写入返回时缓存已满足上限.
        设计逻辑：写入与淘汰在同一临界区内完成，
        返回时缓存一定不超过容量上限.

        Args:
            key (Any): 缓存键，必须可哈希.
            value (Any): 缓存值，按引用保存，不做拷贝.

        Returns:
            None: 无返回值.

        Raises:
            TypeError: `key` 不可哈希.
        """
        with self._lock:
            if self._ttl is None:
                self._data[key] = (math.inf, value)
            else:
                entry = (time.monotonic() + self._ttl, value)
                self._data[key] = entry
                # 覆盖写入得到更晚的过期时刻：旧记录先移除再追加，保持插入顺序 = 过期顺序.
                self._expiry.pop(key, None)
                self._expiry[key] = entry
                self._writes += 1
                if self._writes % 64 == 0:
                    self._sweep_expired_locked()
            self._data.move_to_end(key)
            if self._maxsize is not None:
                while len(self._data) > self._maxsize:
                    evicted, _ = self._data.popitem(last=False)
                    if self._ttl is not None:
                        self._expiry.pop(evicted, None)

    def _sweep_expired_locked(self) -> None:
        """删除所有已过期条目，调用方必须已持有锁.

        过期顺序表按写入时刻插入，TTL 固定时过期时刻单调不减，
        因此头部未过期就意味着其余条目都未过期，可以立即停止.
        每条记录只会被处理一次（清扫或按代际被覆盖），
        整体摊还成本是每次写入 O(1)，不会出现"每 N 次写入全表扫描"的长临界区.
        """
        now = time.monotonic()
        while self._expiry:
            key = next(iter(self._expiry))
            entry = self._expiry[key]
            if entry[0] > now:
                break
            del self._expiry[key]
            # 只有当前代际仍在 `_data` 中时才删除值：同一 key 可能已被覆盖为新条目.
            if self._data.get(key) is entry:
                del self._data[key]

    def delete(self, key: Any) -> bool:
        """删除指定条目，不改变命中/未命中统计.

        Args:
            key (Any): 待删除的键，必须可哈希.

        Returns:
            bool: 删除前存在为 `True`，不存在为 `False`.

        Raises:
            TypeError: `key` 不可哈希.

        设计逻辑：删除是显式失效动作，不应被统计成一次未命中；
        与 `clear()` 一样只移除条目，保留容量与 TTL 配置.
        """
        with self._lock:
            removed = self._data.pop(key, None) is not None
            if removed and self._ttl is not None:
                self._expiry.pop(key, None)
            return removed

    def clear(self) -> None:
        """清空缓存（不清零命中/未命中统计）.

        只移除条目，保留计数器与容量/TTL 配置：
        统计用于观察缓存生命周期内的整体效果，清空不应伪造命中率.
        需要完全重置时请新建 `TTLCache`.
        设计逻辑：只清条目而不重置计数器，
        统计保留整个缓存生命周期的累计值.

        Returns:
            None: 无返回值.
        """
        with self._lock:
            self._data.clear()
            self._expiry.clear()

    def info(self) -> CacheInfo:
        """返回当前缓存统计.

        在锁内一次性读取四个值，保证 hits/misses/curr_size 来自同一时刻，
        不会出现命中数与条目数互相矛盾的快照.
        设计逻辑：四个值在同一把锁内读取，
        快照内部自洽，不会出现命中数与条目数矛盾的组合.

        Returns:
            CacheInfo: 包含命中、未命中、当前条目数与容量上限的不可变快照.
        """
        with self._lock:
            return CacheInfo(self._hits, self._misses, len(self._data), self._maxsize)


__all__ = ("CacheInfo", "TTLCache")
