#!/usr/bin/python3

# @Author : 0xfe
# @File   : store.py
# @Time   : 2026/12/05

"""两级缓存的存储协议、统计快照与共享序列化辅助.

职责：定义同步/异步 `CacheStore` 协议、不可变 `CacheStats`，
以及本地条目包装、哨兵值与参数校验等内部共享工具.
依赖方向：只依赖标准库，`tiered` 与 `aio` 共用本模块，不反向依赖它们.
关键取舍：远程存储只处理 `bytes`，序列化交给调用方或 Redis 适配器；
本地条目额外记录逻辑过期时间，从而在不修改 `TTLCache` 的前提下实现 `local_ttl`.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Protocol


class CacheStore(Protocol):
    """同步远程缓存存储协议.

    值统一为 `bytes`，避免把业务对象类型带进缓存层.
    `None` 表示未命中；实现方不得用 `None` 表示“已缓存的空值”，
    需要负缓存的调用方由两层缓存自行编码哨兵值.
    设计逻辑：协议只包含批量读、批量写与删除三个动作，
    便于内存实现、Redis 实现与测试替身按同一语义替换.
    """

    def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
        """按输入顺序批量读取.

        Args:
            keys (Sequence[str]): 待读取的键，顺序与返回列表一一对应.

        Returns:
            list[bytes | None]: 与 `keys` 等长的值列表，未命中的位置为 `None`.

        Raises:
            Exception: 远程存储不可用或协议错误时由实现方抛出.
        """
        ...

    def set(self, values: Mapping[str, bytes], *, ttl: float) -> None:
        """批量写入并设置统一的过期秒数.

        Args:
            values (Mapping[str, bytes]): 键到字节值的映射.
            ttl (float): 过期秒数，必须为正数.

        Returns:
            None: 无返回值.

        Raises:
            Exception: 远程存储不可用或协议错误时由实现方抛出.
        """
        ...

    def delete(self, keys: Sequence[str]) -> None:
        """删除给定键.

        Args:
            keys (Sequence[str]): 待删除的键；空序列应视为无操作.

        Returns:
            None: 无返回值.

        Raises:
            Exception: 远程存储不可用或协议错误时由实现方抛出.
        """
        ...


class AsyncCacheStore(Protocol):
    """异步远程缓存存储协议，语义与 `CacheStore` 完全一致.

    设计逻辑：单独声明异步协议而不是让同一对象同时暴露两种方法，
    避免调用方在错误的运行模式下拿到另一个事件循环的协程.
    """

    async def get_many(self, keys: Sequence[str]) -> list[bytes | None]:
        """按输入顺序批量读取.

        Args:
            keys (Sequence[str]): 待读取的键，顺序与返回列表一一对应.

        Returns:
            list[bytes | None]: 与 `keys` 等长的值列表，未命中的位置为 `None`.

        Raises:
            Exception: 远程存储不可用或协议错误时由实现方抛出.
        """
        ...

    async def set(self, values: Mapping[str, bytes], *, ttl: float) -> None:
        """批量写入并设置统一的过期秒数.

        Args:
            values (Mapping[str, bytes]): 键到字节值的映射.
            ttl (float): 过期秒数，必须为正数.

        Returns:
            None: 无返回值.

        Raises:
            Exception: 远程存储不可用或协议错误时由实现方抛出.
        """
        ...

    async def delete(self, keys: Sequence[str]) -> None:
        """删除给定键.

        Args:
            keys (Sequence[str]): 待删除的键；空序列应视为无操作.

        Returns:
            None: 无返回值.

        Raises:
            Exception: 远程存储不可用或协议错误时由实现方抛出.
        """
        ...


@dataclass(frozen=True)
class CacheStats:
    """两级缓存的不可变统计快照.

    所有计数从实例创建起累计，读取时在锁内一次性复制，快照内部自洽.
    调用方可以安全地把快照跨线程或跨任务传递，修改它不会影响缓存内部状态.
    设计逻辑：用不可变 dataclass 而不是可变字典，
    既能保留字段名与类型提示，也能避免调用方意外改写计数.

    Args:
        hits (int): 命中一级或二级缓存的调用总数，等于
            `local_hits + remote_hits`.
        misses (int): 两级都未命中并进入加载路径的调用数；
            包含 leader、single-flight 等待者与等待名额超时的调用.
        local_hits (int): 一级缓存命中次数.
        remote_hits (int): 二级缓存命中次数；命中后会写回一级缓存.
        loads (int): loader 实际执行次数；单飞合并后同一 key 只计一次.
        remote_errors (int): 远程读写失败的次数；一次调用可能累计多次.
        singleflight_waits (int): 加入已有在途加载、未自行执行 loader 的次数.
        rejected (int): 等待共享结果或加载名额超时并失败的次数，是
            `misses` 的子集.
        fallbacks (int): 远程失败后按 `fallback` 继续的次数；按失败事件计.
        in_flight (int): 快照时刻在途的 loader 数量.
        abandoned_loads (int): 因等待名额超时被放弃的挂死加载数；这类加载可能
            仍在运行，但结果不再写入缓存.

    Attributes:
        hits (int): 命中总数.
        misses (int): 进入加载路径的调用数.
        local_hits (int): 一级缓存命中次数.
        remote_hits (int): 二级缓存命中次数.
        loads (int): loader 执行次数.
        remote_errors (int): 远程失败次数.
        singleflight_waits (int): 单飞等待次数.
        rejected (int): 超时拒绝次数.
        fallbacks (int): 降级继续次数.
        in_flight (int): 当前在途 loader 数量.
        abandoned_loads (int): 已放弃的挂死加载数量.
    """

    hits: int
    misses: int
    local_hits: int
    remote_hits: int
    loads: int
    remote_errors: int
    singleflight_waits: int
    rejected: int
    fallbacks: int
    in_flight: int
    abandoned_loads: int = 0


class _CachedNone:
    """本地缓存中表示“已缓存的 `None`”的哨兵类型.

    设计逻辑：`TTLCache.get` 返回的命中标记已经能区分未命中，
    但条目包装内部仍需要明确表示值本身是 `None`；
    用单例哨兵而不是第二个布尔字段，可减少包装对象的字段与判断分支.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        """返回稳定的调试字符串.

        Returns:
            str: 固定文本，便于日志与测试断言.
        """
        return "CACHED_NONE"


_CACHED_NONE: Final[_CachedNone] = _CachedNone()

# 负缓存写入二级存储时使用的保留字节值.
# 只有当 `cache_none=True` 时才会写入；读取方在未开启负缓存时会忽略它，
# 因此不会把哨兵当成正常业务字节返回.
_REMOTE_NONE: Final[bytes] = b"\x00\xffomniutils.cache.none\xff\x00"


@dataclass(frozen=True)
class _LocalEntry:
    """一级缓存的条目包装.

    设计逻辑：`TTLCache` 只知道自己的 TTL，无法表达“同一物理条目按
    `local_ttl` 逻辑过期”；包装层记录绝对单调时间，读取时再判断一次.
    实际寿命取 `local_ttl` 与 `TTLCache` 自身 TTL 的较短者：
    `TTLCache` 先过期时由它删除，本包装先过期时由读取逻辑判定为未命中.
    """

    expires_at: float
    value: bytes | _CachedNone


def _require_positive_seconds(name: str, value: float) -> float:
    """校验秒数参数为有限正数并归一为 `float`.

    Args:
        name (str): 参数名，用于错误消息定位.
        value (float): 待校验的秒数.

    Returns:
        float: 归一后的浮点秒数.

    Raises:
        TypeError: 值不是数字（`bool` 也按错误类型处理）.
        ValueError: 值不是有限数，或小于等于 0.

    设计逻辑：构造期与按次覆盖都走同一校验，
    避免 `nan`、`inf` 或负数把过期时间算成不可解释的值.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a number; got {type(value).__name__}")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite positive number; got {value!r}")
    return float(value)


def _require_positive_int(name: str, value: int) -> int:
    """校验整数参数为正整数.

    Args:
        name (str): 参数名，用于错误消息定位.
        value (int): 待校验的整数.

    Returns:
        int: 原值.

    Raises:
        TypeError: 值不是整数（`bool` 也按错误类型处理）.
        ValueError: 值小于 1.

    设计逻辑：`bool` 是 `int` 的子类，但语义上不应作为容量参数，
    因此显式排除，避免 `True` 被当成 1.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer; got {type(value).__name__}")
    if value < 1:
        raise ValueError(f"{name} must be a positive integer; got {value!r}")
    return value


__all__ = ("AsyncCacheStore", "CacheStats", "CacheStore")
