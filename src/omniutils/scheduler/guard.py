#!/usr/bin/python3

# @Author : 0xfe
# @File   : guard.py
# @Time   : 2026/12/05

"""任务互斥协议与进程内实现.

职责：定义调度器使用的 `TaskGuard` 协议，并提供单进程测试用的
`MemoryTaskGuard`；跨进程的 Redis 实现放在 `omniutils.client.rds.guard`.
依赖方向：只依赖标准库；调度器只面向协议，不感知具体存储.
关键取舍：协议保持同步，因为 Redis 客户端是同步的；异步调度器在调用
守卫时通过 `asyncio.to_thread` 隔离阻塞 I/O，避免阻塞事件循环.
"""

from __future__ import annotations

import threading
from typing import Protocol, runtime_checkable


@runtime_checkable
class TaskGuard(Protocol):
    """任务互斥守卫协议.

    语义：同一名称在同一时刻最多只有一个持有者；`acquire` 返回 `False`
    表示其他持有者未释放，调度器应跳过本轮；`release` 释放自己持有的名称.
    实现可以是进程内的，也可以是跨进程的（如 Redis 租约）.
    协议不规定租约时长、超时或阻塞行为：守卫实现必须自己保证 `acquire`
    不会无限阻塞，否则会拖住调度线程或工作线程.
    """

    def acquire(self, name: str) -> bool:
        """尝试获取任务互斥锁.

        Args:
            name (str): 任务名，同一名称的任务共享同一把锁.

        Returns:
            bool: 获取成功为 `True`；已被其他持有者占用为 `False`.
        """
        ...

    def release(self, name: str) -> None:
        """释放任务互斥锁.

        Args:
            name (str): 任务名.

        Returns:
            None: 无返回值；未持有时应保持幂等，不应抛出异常.
        """
        ...


class MemoryTaskGuard:
    """进程内任务互斥实现，用于测试与单进程部署.

    设计逻辑：用一把互斥锁保护字符串集合；`acquire` 是原子的“检查并加入”，
    因此多个线程同时竞争同一名称时只有一个成功.
    该实现没有租约概念：持有者崩溃或忘记 `release` 会永久占用名称；
    生产环境的跨进程互斥应使用 `RedisTaskGuard`.
    """

    __slots__ = ("_held", "_lock")

    def __init__(self) -> None:
        """初始化空的进程内守卫.

        Returns:
            None: 构造函数无返回值.
        """
        self._held: set[str] = set()
        self._lock = threading.Lock()

    def acquire(self, name: str) -> bool:
        """尝试占用名称，调用方必须用 `release` 归还.

        Args:
            name (str): 任务名.

        Returns:
            bool: 首次占用为 `True`；已占用为 `False`.

        设计逻辑：检查与写入在同一临界区内完成，避免两个线程同时看到空闲
        后都成功占用；不在锁内执行任何用户代码.
        """
        with self._lock:
            if name in self._held:
                return False
            self._held.add(name)
            return True

    def release(self, name: str) -> None:
        """释放名称；未持有时为无操作.

        Args:
            name (str): 任务名.

        Returns:
            None: 无返回值.
        """
        with self._lock:
            self._held.discard(name)

    def held_names(self) -> set[str]:
        """返回当前被占用的名称快照.

        Returns:
            set[str]: 新集合；修改它不会影响守卫内部状态.

        设计逻辑：只用于测试与诊断；快照在锁内复制，调用方无需持锁.
        """
        with self._lock:
            return set(self._held)


__all__ = ("MemoryTaskGuard", "TaskGuard")
