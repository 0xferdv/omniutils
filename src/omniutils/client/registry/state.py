#!/usr/bin/python3

# @Author : 0xfe
# @File   : state.py
# @Time   : 2026/12/05

"""命名注册表的每名称状态.

每个连接名只对应一个 Entry，实例、关闭中、卡住与在途探测放在同一个对象里，
状态迁移因此可以在一把锁内完成，不再依赖多个并行字典之间的隐含不变量.

本模块只依赖标准库，不知道任何客户端或驱动类型；注册表负责解释状态，
状态对象只提供原子读写的容器语义.

状态对象可以替换：测试或多租户隔离时通过
`SyncClientRegistry.use_registry_state()` / `AsyncClientRegistry.use_registry_state()`
注入独立实例.
"""

from __future__ import annotations

import asyncio
import threading
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any


@dataclass
class AsyncPending:
    """一次正在进行的异步初始化.

    绑定发起它的事件循环：注册表据此判断能否在当前 loop 等待或取消；
    跨 loop 的 pending 只能跳过或清理，不能直接 await.

    Attributes:
        loop (asyncio.AbstractEventLoop): 发起初始化的事件循环.
        task (asyncio.Task[Any]): 正在执行的启动任务.
    """

    loop: asyncio.AbstractEventLoop
    task: asyncio.Task[Any]


@dataclass
class SyncEntry:
    """一个同步连接名下的全部状态.

    把实例、关闭中、卡住与在途探测放进同一个对象，
    状态迁移就能在一把锁内完成，不需要在多本字典之间维护隐含不变量.
    `client` 在关闭期间仍然保留，确保 `abandon_named()` 能识别过期的后台关闭.

    Attributes:
        client: 当前登记或正在关闭的客户端实例.
        closing: 是否已进入关闭流程.
        stuck: 关闭已超时，但后台 `close()` 仍未返回.
        probe: 在途健康探测（客户端实例，结果 Future）；
            复用可避免探测卡死时反复建线程.
        starting: 在途 `open()` 的完成事件；非 None 表示已有线程在启动该实例，
            其它线程应等待事件而不是并发调用 `start()`.
        close_event: 本次关闭完成的信号；并发 `close_named()` / `close_all()`
            等待同一个关闭任务，而不是提前返回.
        close_error: 本次关闭失败时的原始异常；成功或仍在进行中为 None.
    """

    client: Any
    closing: bool = False
    stuck: bool = False
    probe: tuple[Any, Future[Any]] | None = None
    starting: threading.Event | None = None
    close_event: threading.Event | None = None
    close_error: BaseException | None = None


@dataclass
class AsyncEntry:
    """一个异步连接名下的全部状态.

    `client` 在只有初始化任务时可以为 None；
    `pending` 与 `closing` 一起描述“正在启动/正在关闭”，
    注册表据此拒绝并发替换或返回明确的 `ClientStateError`.

    Attributes:
        client: 已登记的客户端实例；只有初始化任务时可以为 None.
        pending: 在途初始化任务，绑定发起它的事件循环.
        closing: 是否已进入关闭流程.
        close_task: 当前关闭操作共享的任务；后到调用者等待同一任务.
    """

    client: Any | None = None
    pending: AsyncPending | None = None
    closing: bool = False
    close_task: asyncio.Task[None] | None = None


class SyncRegistryState:
    """同步注册表状态：每个名称一个 Entry，一把可重入锁.

    锁保护 `entries` 的读写，所有状态迁移在锁内完成；
    查询方法返回新集合而不是视图，避免调用方在锁外迭代时被并发修改.
    """

    __slots__ = ("entries", "lock")

    def __init__(self) -> None:
        """创建空状态.

        锁使用 `RLock`：注册表方法可能在持锁时调用另一个同样加锁的辅助方法，
        可重入避免自锁.

        Returns:
            None: 无返回值.
        """
        self.entries: dict[str, SyncEntry] = {}
        self.lock = threading.RLock()

    def clear(self) -> None:
        """丢弃全部条目，不触发客户端关闭.

        用于测试隔离或 fork 后清理；调用方需自行负责已登记客户端的资源，
        因为这里只清内存引用.

        Returns:
            None: 无返回值.
        """
        with self.lock:
            self.entries.clear()

    def put(self, name: str, client: Any) -> None:
        """登记或替换一个客户端条目.

        替换会丢掉旧的 `SyncEntry`，包括其关闭中/探测状态；
        调用方应在确认旧实例已无主之后再替换.

        Args:
            name (str): 连接名.
            client (Any): 客户端实例.
        """
        with self.lock:
            self.entries[name] = SyncEntry(client)

    def closing_names(self) -> set[str]:
        """返回正在关闭的名称集合.

        返回新集合而不是共享视图，调用方可在锁外安全迭代；
        主要用于测试与关停排障.

        Returns:
            set[str]: 处于关闭流程中的名称.
        """
        with self.lock:
            return {name for name, entry in self.entries.items() if entry.closing}

    def stuck_names(self) -> set[str]:
        """返回关闭已超时、仍可被放弃的名称集合.

        `stuck` 只在有界关闭超时且后台 `close()` 仍未结束时置位，
        因此该集合就是 `abandon_named()` 可用范围的快照.

        Returns:
            set[str]: 关闭卡住的名称.
        """
        with self.lock:
            return {name for name, entry in self.entries.items() if entry.stuck}

    def probe_names(self) -> set[str]:
        """返回仍有在途健康探测的名称集合.

        在途探测会被后续健康检查复用；集合为空表示没有遗留探测线程.

        Returns:
            set[str]: 存在在途探测的名称.
        """
        with self.lock:
            return {name for name, entry in self.entries.items() if entry.probe is not None}


class AsyncRegistryState:
    """异步注册表状态：每个名称一个 Entry，一把可重入锁.

    锁是 `threading.RLock` 而不是 `asyncio.Lock`：状态查询是纯内存操作，
    可以在 loop 外的同步路径中被调用；真正的等待与取消由注册表在锁外完成.
    """

    __slots__ = ("entries", "lock")

    def __init__(self) -> None:
        """创建空状态.

        与同步状态一致，可重入锁用于兼容持锁时调用的辅助方法.

        Returns:
            None: 无返回值.
        """
        self.entries: dict[str, AsyncEntry] = {}
        self.lock = threading.RLock()

    def clear(self) -> None:
        """丢弃全部条目与在途任务引用，不取消任务.

        任务属于某个事件循环，取消必须回到它自己的 loop 执行；
        这里只解除引用，避免在 fork 子进程中操作父进程的 Task.

        Returns:
            None: 无返回值.
        """
        with self.lock:
            self.entries.clear()

    def put(
        self,
        name: str,
        client: Any | None = None,
        *,
        pending: AsyncPending | None = None,
    ) -> None:
        """登记或替换一个异步条目.

        `client` 与 `pending` 可以只有一个：初始化期间只有 pending，
        完成或失败后由注册表清理 pending.

        Args:
            name (str): 连接名.
            client (Any | None, optional): 客户端实例.
            pending (AsyncPending | None, optional): 在途初始化任务.
        """
        with self.lock:
            self.entries[name] = AsyncEntry(client=client, pending=pending)

    def closing_names(self) -> set[str]:
        """返回正在关闭的名称集合.

        返回新集合而不是共享视图，调用方可在锁外安全迭代；
        主要用于测试与关停排障.

        Returns:
            set[str]: 处于关闭流程中的名称.
        """
        with self.lock:
            return {name for name, entry in self.entries.items() if entry.closing}

    def pending_names(self) -> set[str]:
        """返回存在在途初始化任务的名称集合.

        注册表用它判断某名称是否仍在启动；集合是快照，
        返回后任务可能已经完成.

        Returns:
            set[str]: 正在初始化的名称.
        """
        with self.lock:
            return {name for name, entry in self.entries.items() if entry.pending is not None}


__all__ = (
    "AsyncEntry",
    "AsyncPending",
    "AsyncRegistryState",
    "SyncEntry",
    "SyncRegistryState",
)
