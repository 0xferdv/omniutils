#!/usr/bin/python3

# @Author : 0xfe
# @File   : aio.py
# @Time   : 2026/12/05

"""异步客户端的命名注册表.

按连接名管理异步客户端：`init()` 只登记，`await open()` 才启动连接池.
同一名称的并发 `open()` 共享一次初始化任务（单飞），避免创建多套连接.

依赖方向：本模块依赖 `registry.helpers` / `registry.state` 与客户端公共设施，
不知道具体驱动类型；客户端只需满足 `AsyncClientProtocol`.

关键取舍：

- 异步注册表只能在同一事件循环内关闭实例，跨 loop 的条目留在原 loop 处理；
- 单飞任务绑定发起它的事件循环，跨 loop 的并发调用直接报错而不是等待；
- 启动被取消时用 `shield` 区分“调用方取消”与“初始化本身被取消”；
- 有界关闭超时后放弃后台任务，避免一个卡死的驱动拖住整个关停流程.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any, ClassVar, NoReturn, Self, cast

from omniutils.client.errors import ClientConfigError, ClientStateError
from omniutils.client.meta import require_text
from omniutils.client.observe import Observer, ObserverMixin
from omniutils.client.registry.helpers import (
    _CANCEL_TIMEOUT,
    _CLOSE_TIMEOUT,
    _HEALTH_TIMEOUT,
    _REGISTRY_LOGGER,
    AsyncClientProtocol,
    _await_bounded,
    _cancel_task,
    _circuit_open,
    _client_loop_closed,
    _consume_task_result,
    _DeadlineExceededError,
    _iter_subclasses,
)
from omniutils.client.registry.state import AsyncEntry, AsyncPending, AsyncRegistryState
from omniutils.utils.log_safety import escape_log_text


class AsyncClientRegistry(ObserverMixin):
    """异步客户端的命名注册表混入.

    子类必须满足 `AsyncClientProtocol`：

    - `meta` 属性；
    - `started` / `bound_loop` 属性；
    - `async start()`：幂等启动，返回自身；
    - `async aclose()`：释放连接资源.

    异步 `open()` 在事件循环内用 Task 做单飞：同一名称的并发调用共享同一次初始化，
    不会创建多套连接池.
    跨事件循环初始化会直接失败，因为连接池与后台任务都绑定 loop.
    注册表状态按子类隔离；关闭入口在锁内标记 `closing`，阻止并发替换实例.
    """

    _state: ClassVar[AsyncRegistryState] = AsyncRegistryState()

    @classmethod
    def registry_state(cls) -> AsyncRegistryState:
        """返回当前注册表状态.

        状态按子类隔离；返回真实实例，测试可配合 `use_registry_state()` 替换.

        Returns:
            AsyncRegistryState: 该类专属的状态对象.
        """
        return cls._state

    @classmethod
    def use_registry_state(cls, state: AsyncRegistryState) -> AsyncRegistryState:
        """替换注册表状态，返回旧状态.

        用于测试隔离或多租户场景.

        Args:
            state (AsyncRegistryState): 新的状态对象.

        Returns:
            AsyncRegistryState: 被替换下来的旧状态.
        """
        previous = cls._state
        cls._state = state
        return previous

    @property
    def meta(self) -> Any:
        """构造时的配置对象.

        注册表用它判断同名客户端的配置是否一致；子类必须返回稳定值.

        Returns:
            Any: 配置对象.
        """
        raise NotImplementedError

    @property
    def started(self) -> bool:
        """是否已完成初始化.

        `open()` 用它在单飞流程前快速返回已就绪实例；
        子类必须如实反映连接池/资源状态.

        Returns:
            bool: 已完成为 True.
        """
        raise NotImplementedError

    @property
    def bound_loop(self) -> asyncio.AbstractEventLoop | None:
        """绑定的事件循环，尚未启动时为 None.

        注册表用它拒绝跨 loop 的启动与关闭；实现应在启动后返回真实 loop.

        Returns:
            asyncio.AbstractEventLoop | None: 绑定的事件循环.
        """
        raise NotImplementedError

    async def start(self) -> Self:
        """幂等启动并返回自身.

        由 `open()` 以单飞任务方式调用；实现应把资源绑定到当前事件循环.

        Returns:
            Self: 启动后的自身.
        """
        raise NotImplementedError

    async def aclose(self) -> None:
        """释放连接资源.

        由 `aclose_named()` / `aclose_all()` 调用；实现必须可重复调用，
        且在取消时保持可重试状态.

        Returns:
            None: 无返回值.
        """
        raise NotImplementedError

    def __reduce__(self) -> NoReturn:
        """禁止序列化/复制异步客户端，避免把连接池与 loop 带过进程.

        连接池和 Task 都绑定创建它们的事件循环，跨进程恢复没有意义.

        Raises:
            TypeError: 任何序列化或复制尝试.
        """
        raise TypeError(
            f"{type(self).__name__} cannot be serialized or copied; call init()/open() again in the target process"
        )

    @property
    def logger(self) -> Any:
        """客户端注入的 logger，未注入时回落到注册表 logger.

        健康检查与关闭路径通过它记录每名称的上下文，
        避免注册表把所有错误都打在同一处而丢失连接名.

        Returns:
            Any: 客户端 logger 或注册表 logger.
        """
        return getattr(self, "_logger", None) or _REGISTRY_LOGGER

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """为每个客户端类创建独立注册表与单飞状态."""
        super().__init_subclass__(**kwargs)
        cls._state = AsyncRegistryState()

    @classmethod
    def _reset_after_fork(cls) -> None:
        """在 fork 出的子进程里丢弃注册表与单飞任务.

        事件循环和它上面的 Task 都不能跨进程存活.
        这里不碰 Task，只解除引用，避免在子进程里去取消一个属于父进程 loop 的任务.
        """
        for target in _iter_subclasses(cls):
            target._state = AsyncRegistryState()

    @classmethod
    def _check_name(cls, name: str) -> str:
        require_text(name, f"{cls.__name__}.name")
        return name

    @classmethod
    def _check_meta(cls, name: str, client: AsyncClientProtocol, meta: Any) -> None:
        if client.meta != meta:
            raise ClientConfigError(
                f"client {name!r} is already registered with different config; "
                "reusing a name with new config is not allowed; "
                f"call {cls.__name__}.aclose_named({name!r}) before re-initializing"
            )

    @classmethod
    def _resolve_logger(cls, logger: Any = None) -> Any:
        return logger or _REGISTRY_LOGGER

    @classmethod
    def init(
        cls,
        meta: Any,
        *,
        name: str = "default",
        logger: Any = None,
        observer: Observer | None = None,
    ) -> Self:
        """登记一个异步命名连接，但不启动连接池，也不绑定事件循环.

        Args:
            meta (Any): 客户端配置对象.
            name (str, optional): 连接名，默认 `default`.
            logger (Any, optional): 注入的 logger，名称已存在时忽略.
            observer (Observer | None, optional): 观测回调，传入后覆盖旧回调.

        Returns:
            Self: 注册表中的客户端实例.

        Raises:
            ClientConfigError: 名称为空，或同名已注册了不同配置.
            ClientStateError: 同名客户端正在关闭，或旧实例仍在另一 loop 上初始化.

        设计逻辑：构造阶段不触碰事件循环，因此可以在 loop 之外预登记；
        若旧实例已关闭或其 loop 已关闭，可以安全替换，但仍在进行的初始化必须先结束，
        否则会出现两个初始化任务同时写同一个名称.
        """
        name = cls._check_name(name)
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None and entry.closing:
                raise ClientStateError(f"client {name!r} is closing; retry later")
            if entry is not None and entry.client is not None:
                existing = entry.client
                if getattr(existing, "closed", False) or _client_loop_closed(existing):
                    pending = entry.pending
                    if pending is not None and not (pending.loop.is_closed() or pending.task.done()):
                        raise ClientStateError(
                            f"client {name!r} is initializing and cannot be replaced now; "
                            f"await {cls.__name__}.aclose_named({name!r}) first"
                        )
                    if pending is not None:
                        if pending.task.done():
                            _consume_task_result(pending.task)
                        entry.pending = None
                    state.entries.pop(name, None)
                else:
                    cls._check_meta(name, existing, meta)
                    if observer is not None:
                        existing.set_observer(observer)
                    return cast("Self", existing)
            client = cast(Callable[..., Self], cls)(meta, logger=logger)
            if observer is not None:
                client.set_observer(observer)
            state.entries[name] = AsyncEntry(client=client)
        cls._resolve_logger(logger).debug("registered async client: %s[%s]", cls.__name__, name)
        return client

    @classmethod
    async def open(
        cls,
        meta: Any,
        *,
        name: str = "default",
        logger: Any = None,
        observer: Observer | None = None,
    ) -> Self:
        """登记并启动命名连接，同一名称的并发调用共享一次初始化.

        Args:
            meta (Any): 客户端配置对象.
            name (str, optional): 连接名，默认 `default`.
            logger (Any, optional): 注入的 logger.
            observer (Observer | None, optional): 观测回调.

        Returns:
            Self: 已启动的客户端.

        Raises:
            ClientConfigError: 同名配置冲突.
            ClientStateError: 该名称正在另一个事件循环中初始化，或实例已绑定
                到另一个事件循环，或启动过程被关闭.
            ClientError: 建立连接失败.

        设计逻辑：用 `loop.create_task(client.start())` 做单飞，
        后来的调用 `await asyncio.shield(task)` 共享结果；`shield` 保证等待方取消
        不会连带取消正在进行的初始化. 绑定 loop 在启动前检查，
        避免把为主 loop 创建的资源带进另一个 loop.
        """
        client = cls.init(meta, name=name, logger=logger, observer=observer)
        loop = asyncio.get_running_loop()
        bound = getattr(client, "bound_loop", None)
        if bound is not None and bound is not loop:
            raise ClientStateError(
                f"client {name!r} is bound to another event loop; async clients cannot be reused across loops"
            )
        if getattr(client, "closed", False):
            raise ClientStateError(f"client {name!r} is closed; await aclose_named before re-initializing")
        if client.started:
            return client
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None and entry.closing:
                raise ClientStateError(f"client {name!r} is closing; retry later")
            pending = None if entry is None else entry.pending
            if entry is not None and pending is not None and pending.loop is not loop:
                if pending.loop.is_closed() or pending.task.done():
                    # 旧 loop 已关闭（或完成回调没机会执行）：清掉陈旧单飞状态后重新初始化.
                    if pending.task.done():
                        _consume_task_result(pending.task)
                    entry.pending = None
                    pending = None
                else:
                    raise ClientStateError(
                        f"client {name!r} is initializing on another event loop; cannot wait for it here"
                    )
            if pending is not None:
                task = pending.task
            else:
                task = loop.create_task(client.start())
                if entry is None:
                    entry = AsyncEntry(client=client)
                    state.entries[name] = entry
                entry.pending = AsyncPending(loop=loop, task=task)

                def _done(done: asyncio.Task[Any]) -> None:
                    cls._finish_start(name, done)

                task.add_done_callback(_done)
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.cancelled():
                raise ClientStateError(f"client {name!r} was closed during startup") from None
            raise
        if getattr(client, "closed", False):
            raise ClientStateError(f"client {name!r} was closed during startup")
        cls._resolve_logger(logger).info("async client ready: %s[%s]", cls.__name__, name)
        return client

    @classmethod
    def _finish_start(cls, name: str, task: asyncio.Task[Any]) -> None:
        """清理单飞任务，并消费异常避免 "Task exception was never retrieved"."""
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None and entry.pending is not None and entry.pending.task is task:
                entry.pending = None
        if not task.cancelled():
            task.exception()

    @classmethod
    def lookup(cls, name: str = "default") -> Self:
        """按名称取已登记的客户端，不会自动创建或启动.

        Args:
            name (str, optional): 连接名，默认 `default`.

        Returns:
            Self: 客户端实例.

        Raises:
            ClientStateError: 名称未登记、正在关闭或该实例已关闭.

        设计逻辑：查询不等待初始化任务；需要就绪实例的调用方应使用 `await open()`.
        """
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None and entry.closing:
                raise ClientStateError(f"client {name!r} is closing; retry later")
            client = None if entry is None else entry.client
        if client is None:
            raise ClientStateError(
                f"client {name!r} is not initialized; call {cls.__name__}.init() or await .open() first"
            )
        if getattr(client, "closed", False):
            raise ClientStateError(f"client {name!r} is closed; call init()/open() again")
        return cast("Self", client)

    @classmethod
    def clt(cls, name: str = "default") -> Self:
        """`lookup()` 的别名.

        保留旧调用习惯，避免与客户端自身的 `get()` 操作重名.

        Args:
            name (str, optional): 连接名，默认 `default`.

        Returns:
            Self: 客户端实例.
        """
        return cls.lookup(name)

    @classmethod
    def instances(cls) -> dict[str, Self]:
        """返回当前已登记客户端的只读快照.

        只包含已有 client 的条目；仅有在途初始化的名称由 `pending_names()` 暴露.

        Returns:
            dict[str, Self]: 连接名到实例的副本.
        """
        state = cls._state
        with state.lock:
            return {name: entry.client for name, entry in state.entries.items() if entry.client is not None}

    @classmethod
    def pending_names(cls) -> list[str]:
        """返回正在初始化中的连接名，便于启动检查与排障.

        Returns:
            list[str]: 排序后的名称列表.

        设计逻辑：返回排序结果而不是集合，保证同一状态下日志与测试输出稳定；
        快照之后初始化可能已经完成，调用方不应据此做生命周期决策.
        """
        return sorted(cls._state.pending_names())

    @classmethod
    async def health_all(cls) -> dict[str, bool]:
        """对全部异步命名连接做一次轻量健康检查.

        有 `ping()` 的客户端调用驱动探活（带 5 秒硬上限）.
        HTTP 退化为 `started and not closed`.
        单个连接失败不影响其它连接.

        Returns:
            dict[str, bool]: 连接名到健康状态.

        设计逻辑：各连接并发探测，总耗时接近最慢的一个而不是累加；
        超时通过 `_await_bounded` 取消并设宽限期，
        避免吞掉 `CancelledError` 的驱动把关停流程无限拖住.
        """

        async def check(name: str, client: Any) -> tuple[str, bool]:
            if getattr(client, "closed", False):
                return name, False
            if _circuit_open(client):
                return name, False
            ping = getattr(client, "ping", None)
            if not callable(ping):
                return name, bool(getattr(client, "started", False))
            try:
                return name, bool(await _await_bounded(ping(), _HEALTH_TIMEOUT))
            except _DeadlineExceededError as err:
                client.logger.warning(
                    "client health check timed out: %s[%s]: %s",
                    cls.__name__,
                    name,
                    escape_log_text(err),
                )
                return name, False
            except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
                client.logger.warning(
                    "client health check failed: %s[%s]: %s",
                    cls.__name__,
                    name,
                    escape_log_text(err),
                )
                return name, False

        pairs = await asyncio.gather(*(check(name, client) for name, client in cls.instances().items()))
        return dict(pairs)

    @classmethod
    async def _cancel_pending(cls, name: str, pending: AsyncPending) -> None:
        """取消一次初始化并等待它收尾，超时不无限阻塞关停流程.

        Args:
            name (str): 连接名，只用于日志.
            pending (AsyncPending): 正在进行的初始化.
        """
        pending.task.cancel()
        finished = await _cancel_task(pending.task, _CANCEL_TIMEOUT)
        if not finished:
            _REGISTRY_LOGGER.warning(
                "cancelled client initialization %s[%s]; it did not stop within %gs and was abandoned",
                cls.__name__,
                name,
                _CANCEL_TIMEOUT,
            )
            state = cls._state
            with state.lock:
                entry = state.entries.get(name)
                if entry is not None and entry.pending is pending:
                    entry.pending = None

    @classmethod
    def _start_close_task(
        cls,
        name: str,
        entry: AsyncEntry,
        *,
        client: Any,
        pending: AsyncPending | None,
        abandoned: bool,
    ) -> asyncio.Task[None]:
        """创建或复用名称的共享关闭任务；调用方必须持有状态锁."""
        if entry.close_task is None:
            task = asyncio.create_task(
                cls._close_entry(name, entry, client=client, pending=pending, abandoned=abandoned)
            )
            entry.close_task = task
            task.add_done_callback(_consume_task_result)
        return entry.close_task

    @classmethod
    async def _close_entry(
        cls,
        name: str,
        entry: AsyncEntry,
        *,
        client: Any,
        pending: AsyncPending | None,
        abandoned: bool,
    ) -> None:
        """执行一次名称关闭，并在 finally 中解除关闭标记."""
        state = cls._state
        try:
            if abandoned:
                with state.lock:
                    if entry.client is client:
                        state.entries.pop(name, None)
                _REGISTRY_LOGGER.warning(
                    "the loop bound to client %s[%s] is closed; it was removed from the registry "
                    "and its resources dropped with the loop",
                    cls.__name__,
                    name,
                )
                client = None
            if pending is not None:
                await cls._cancel_pending(name, pending)
            if client is not None:
                try:
                    await _await_bounded(client.aclose(), _CLOSE_TIMEOUT)
                except _DeadlineExceededError as err:
                    raise ClientStateError(f"closing client {name!r} timed out: {err}") from None
                except Exception as err:
                    raise ClientStateError(f"failed to close client {name!r}: {err}") from err
                with state.lock:
                    # 关闭成功后才移除；关闭期间注册的同名新实例不能被误删.
                    if entry.client is client:
                        state.entries.pop(name, None)
                _REGISTRY_LOGGER.info("async client closed: %s[%s]", cls.__name__, name)
        finally:
            with state.lock:
                if entry.close_task is asyncio.current_task():
                    entry.close_task = None
                if state.entries.get(name) is entry:
                    entry.closing = False

    @classmethod
    async def aclose_named(cls, name: str = "default") -> None:
        """关闭并移除一个命名连接，名称不存在时什么也不做.

        Args:
            name (str, optional): 连接名，默认 `default`.

        Returns:
            None: 无返回值.

        Raises:
            ClientStateError: 该名称正在另一个事件循环中初始化，或客户端已绑定到
                另一个事件循环，无法在当前 loop 关闭；或者关闭本身失败/超时.

        设计逻辑：先取消在途初始化，再关闭客户端，避免启动与关闭并发写同一实例；
        关闭在锁外执行，锁内只做状态标记与最终移除.
        若实例绑定的 loop 已关闭，资源只能随 loop 一起丢弃，
        此时从注册表移除并记录告警.
        并发调用者共享同一个关闭任务并等待它完成，避免第二个调用者提前返回.
        """
        loop = asyncio.get_running_loop()
        abandoned = False
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is None:
                return
            pending = entry.pending
            if pending is not None and pending.loop is not loop:
                if pending.loop.is_closed() or pending.task.done():
                    if pending.task.done():
                        _consume_task_result(pending.task)
                    entry.pending = None
                    pending = None
                else:
                    raise ClientStateError(
                        f"client {name!r} is initializing on another event loop; cannot close it here"
                    )
            client = entry.client
            if client is not None:
                bound = getattr(client, "bound_loop", None)
                if bound is not None and bound is not loop:
                    if not bound.is_closed():
                        # 先检查再移除：否则客户端会从注册表消失，原 loop 也再也关不掉它.
                        raise ClientStateError(
                            f"client {name!r} is bound to another event loop and cannot be closed here; "
                            "close it on the loop that owns it"
                        )
                    # 拥有它的 loop 已关闭：实例不可再用，只能从注册表移除.
                    abandoned = True
            if entry.closing:
                task = entry.close_task
                if task is None:
                    raise ClientStateError(f"client {name!r} is closing without an active close task")
            else:
                if pending is None and client is None:
                    return
                # 关闭/取消在锁外执行，标记期间阻止 init()/open()/lookup() 拿到旧实例.
                entry.closing = True
                task = cls._start_close_task(name, entry, client=client, pending=pending, abandoned=abandoned)
        await asyncio.shield(task)

    @classmethod
    def _partition_pendings(
        cls,
        pendings: list[tuple[str, AsyncPending]],
        loop: asyncio.AbstractEventLoop,
    ) -> tuple[list[tuple[str, AsyncPending]], list[str]]:
        """把初始化任务分成“当前 loop 可取消”与“需跳过”两组.

        跨 loop 且已结束（loop 已关闭或任务已完成）的条目直接清理，不再等待.

        Args:
            pendings (list[tuple[str, AsyncPending]]): 注册表中的初始化任务快照.
            loop (asyncio.AbstractEventLoop): 调用方正在运行的事件循环.

        Returns:
            tuple[list[tuple[str, AsyncPending]], list[str]]: 当前 loop 的初始化任务
            与需要跳过的名称列表.
        """
        current: list[tuple[str, AsyncPending]] = []
        skipped: list[str] = []
        state = cls._state
        for name, pending in pendings:
            if pending.loop is loop:
                current.append((name, pending))
                continue
            if pending.loop.is_closed() or pending.task.done():
                if pending.task.done():
                    _consume_task_result(pending.task)
                with state.lock:
                    entry = state.entries.get(name)
                    if entry is not None and entry.pending is pending:
                        entry.pending = None
                continue
            skipped.append(name)
        return current, skipped

    @classmethod
    def _partition_clients(
        cls,
        clients: list[tuple[str, Any]],
        loop: asyncio.AbstractEventLoop,
        skipped: list[str],
    ) -> tuple[list[tuple[str, Any]], list[str]]:
        """选出可在当前 loop 关闭的客户端，清理残留在已关闭 loop 上的实例.

        Args:
            clients (list[tuple[str, Any]]): 注册表快照.
            loop (asyncio.AbstractEventLoop): 调用方正在运行的事件循环.
            skipped (list[str]): 初始化阶段判定需跳过的名称，本方法会继续追加.

        Returns:
            tuple[list[tuple[str, Any]], list[str]]: 当前 loop 可关闭的客户端
            与因 loop 已关闭而放弃的名称.
        """
        current: list[tuple[str, Any]] = []
        abandoned: list[str] = []
        state = cls._state
        for name, client in clients:
            if name in skipped:
                continue
            bound = getattr(client, "bound_loop", None)
            if bound is not None and bound is not loop:
                if not bound.is_closed():
                    skipped.append(name)
                    continue
                # 拥有它的 loop 已关闭：实例不可再用，从注册表移除，资源随 loop 丢弃.
                with state.lock:
                    entry = state.entries.get(name)
                    if entry is not None and entry.client is client:
                        state.entries.pop(name, None)
                abandoned.append(name)
                continue
            current.append((name, client))
        return current, abandoned

    @classmethod
    async def aclose_all(cls) -> None:
        """关闭本类注册表中的全部客户端.
        跨 loop 的实例留在原 loop 关闭.

        Returns:
            None: 全部关闭成功时无返回值.

        Raises:
            ClientStateError: 有连接关闭失败，消息里列出失败名称.

        设计逻辑：先把在途初始化与客户端分成“当前 loop 可处理”和“需跳过”两组，
        再在锁内集中标记 `closing`，最后在锁外并发取消/关闭；
        这避免逐个持锁做 I/O，也防止其它调用者重复处理同一名称.
        绑定已关闭 loop 的实例直接从注册表移除，资源随 loop 丢弃并记录告警.
        """
        loop = asyncio.get_running_loop()
        state = cls._state
        with state.lock:
            entries = list(state.entries.items())
        pendings = [(name, entry.pending) for name, entry in entries if entry.pending is not None]
        clients = [(name, entry.client) for name, entry in entries if entry.client is not None]
        current_pending, skipped = cls._partition_pendings(pendings, loop)
        current_clients, abandoned = cls._partition_clients(clients, loop, skipped)
        pending_by_name = dict(current_pending)
        clients_by_name = dict(current_clients)
        jobs: dict[str, asyncio.Task[None]] = {}
        failures: list[str] = []
        with state.lock:
            for name in {name for name, _ in current_pending} | {name for name, _ in current_clients}:
                entry = state.entries.get(name)
                if entry is None:
                    continue
                if entry.closing:
                    # 已有调用者负责关闭时，本调用者仍等待同一个任务，不能提前返回.
                    if entry.close_task is None:
                        failures.append(name)
                        continue
                    jobs[name] = entry.close_task
                    continue
                entry.closing = True
                jobs[name] = cls._start_close_task(
                    name,
                    entry,
                    client=clients_by_name.get(name),
                    pending=pending_by_name.get(name),
                    abandoned=False,
                )
        closed_count = 0
        for name, task in jobs.items():
            try:
                await asyncio.shield(task)
            except Exception:
                failures.append(name)
                entry = state.entries.get(name)
                client = None if entry is None else entry.client
                logger = _REGISTRY_LOGGER if client is None else client.logger
                logger.exception("failed to close async client %s[%s]", cls.__name__, name)
            else:
                closed_count += 1
        abandoned_names = sorted(set(abandoned))
        if abandoned_names:
            _REGISTRY_LOGGER.warning(
                "connections bound to closed loops were removed from the registry "
                "(resources dropped with the loop): %s",
                ", ".join(abandoned_names),
            )
        skipped_names = sorted(set(skipped))
        if skipped_names:
            _REGISTRY_LOGGER.warning(
                "connections bound to other event loops were not closed here: %s; "
                "close them on the loop that owns them",
                ", ".join(skipped_names),
            )
        if failures:
            raise ClientStateError(f"failed to close {cls.__name__} clients: {', '.join(failures)}")
        _REGISTRY_LOGGER.info(
            "all async clients closed: %s (%d)",
            cls.__name__,
            closed_count,
        )
