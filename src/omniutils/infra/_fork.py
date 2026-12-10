#!/usr/bin/python3

# @Author : 0xfe
# @File   : _fork.py
# @Time   : 2026/12/07

"""fork 后重建线程原语：避免子进程继承“父进程正持有”的锁.

fork 出的子进程只保留调用 fork 的线程；父进程其它线程可能在 fork 瞬间正持有
本模块登记的锁，子进程若继续使用这些锁会永久阻塞.
这里用弱引用集合登记实现了 `_reset_after_fork()` 的原语实例，
在子进程钩子里统一重建锁；不支持 `os.register_at_fork` 的平台（Windows）
只做登记，不注册钩子，实例行为保持不变.
依赖方向：只依赖标准库，`infra` 与 `client` 的原语都可以使用而不形成环.
"""

from __future__ import annotations

import os
import weakref
from typing import Any, Protocol


class ForkResettable(Protocol):
    """可以在 fork 子进程里重置自身线程原语的实例协议."""

    def _reset_after_fork(self) -> None:
        """在 fork 出的子进程中重建锁与瞬时状态，保留持久配置.

        Returns:
            None: 无返回值.
        """
        ...


_instances: weakref.WeakSet[Any] = weakref.WeakSet()
_hook_registered = False


def register_fork_reset(instance: ForkResettable) -> None:
    """登记实例，并在首次登记时安装进程级 fork 钩子.

    Args:
        instance (ForkResettable): 支持 `_reset_after_fork()` 的原语实例.

    Returns:
        None: 无返回值.

    设计逻辑：钩子只安装一次，实例用弱引用登记，随对象回收自动移除，
    避免每个原语各自注册回调导致回调列表无限增长.
    """
    global _hook_registered
    _instances.add(instance)
    if not _hook_registered and hasattr(os, "register_at_fork"):
        os.register_at_fork(after_in_child=_reset_after_fork)
        _hook_registered = True


def _reset_after_fork() -> None:
    """在子进程里重置所有仍存活的已登记实例.

    Returns:
        None: 无返回值.

    设计逻辑：由 `os.register_at_fork(after_in_child=...)` 调用；
    子进程此时只有一个线程，遍历弱引用集合不需要额外同步.
    """
    for instance in list(_instances):
        instance._reset_after_fork()


__all__ = ("ForkResettable", "register_fork_reset")
