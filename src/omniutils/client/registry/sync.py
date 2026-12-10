#!/usr/bin/python3

# @Author : 0xfe
# @File   : sync.py
# @Time   : 2026/12/05

"""同步客户端的命名注册表.

按连接名管理客户端实例的生命周期：`init()` 只登记，`open()` 才启动；
同名同配置复用，同名不同配置直接拒绝，避免配置漂移.

依赖方向：本模块依赖 `registry.helpers` / `registry.state` 与客户端公共设施，
不知道任何具体驱动的类型；客户端只需满足 `SyncClientProtocol`.

关键取舍：

- 连接建立在注册表锁外，避免一个慢驱动阻塞所有名称；
- 关闭先标记 `closing` 再执行，阻止并发 `init()` 复用即将失效的实例；
- 有界关闭超时后名称保持“关闭中”，只有显式 `abandon_named()` 才放弃；
- fork 后清空注册表但不关闭继承连接，避免向父进程共享连接发送 close 帧.
"""

from __future__ import annotations

import contextlib
import functools
import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from typing import Any, ClassVar, NoReturn, Self, cast

from omniutils.client.errors import ClientConfigError, ClientStateError
from omniutils.client.meta import require_number, require_text
from omniutils.client.observe import Observer, ObserverMixin
from omniutils.client.registry.helpers import (
    _REGISTRY_LOGGER,
    SyncClientProtocol,
    _circuit_open,
    _CloseTimeoutError,
    _consume_future,
    _HealthTimeoutError,
    _iter_subclasses,
    _start_bounded_close,
    _start_probe,
    _wait_probe,
)
from omniutils.client.registry.state import SyncEntry, SyncRegistryState
from omniutils.utils.log_safety import escape_log_text


class SyncClientRegistry(ObserverMixin):
    """同步客户端的命名注册表混入.

    子类必须满足 `SyncClientProtocol`：

    - `meta` 属性：构造时的配置对象；
    - `started` 属性：是否已完成初始化；
    - `start()`：幂等的启动动作，返回自身；
    - `close()`：释放连接资源.

    构造器必须只做内存初始化，不得在构造期间建立连接，否则 `init()` 会在注册表
    锁内做 I/O.
    每个子类在 `__init_subclass__` 中获得独立状态，父类与兄弟类之间的连接名互不干扰.
    """

    _state: ClassVar[SyncRegistryState] = SyncRegistryState()

    @classmethod
    def registry_state(cls) -> SyncRegistryState:
        """返回当前注册表状态.

        状态按子类隔离；返回的是真实实例而非副本，测试中可通过
        `use_registry_state()` 替换.

        Returns:
            SyncRegistryState: 该类专属的状态对象.
        """
        return cls._state

    @classmethod
    def use_registry_state(cls, state: SyncRegistryState) -> SyncRegistryState:
        """替换注册表状态，返回旧状态.

        用于测试隔离或多租户场景：传入一个全新的 `SyncRegistryState` 即可从空注册表开始.

        Args:
            state (SyncRegistryState): 新的状态对象.

        Returns:
            SyncRegistryState: 被替换下来的旧状态.
        """
        previous = cls._state
        cls._state = state
        return previous

    @property
    def meta(self) -> Any:
        """构造时的配置对象.

        注册表用它比较同名客户端的配置是否一致；子类必须实现为稳定值.

        Returns:
            Any: 配置对象.
        """
        raise NotImplementedError

    @property
    def started(self) -> bool:
        """是否已完成初始化.

        `open()` 用它在持锁流程外判断是否需要启动；
        子类必须如实反映连接/资源状态.

        Returns:
            bool: 已完成为 True.
        """
        raise NotImplementedError

    def start(self) -> Self:
        """幂等启动并返回自身.

        由 `open()` 调用；实现应在失败时保留可重试状态，
        不得把实例标记为永久关闭.

        Returns:
            Self: 启动后的自身.
        """
        raise NotImplementedError

    def close(self) -> None:
        """释放连接资源.

        由 `close_named()` / `close_all()` 调用；实现必须可重复调用，
        且不应吞掉需要调用方感知的错误（注册表会在超时后再次尝试）.

        Returns:
            None: 无返回值.
        """
        raise NotImplementedError

    def __reduce__(self) -> NoReturn:
        """禁止序列化/复制客户端，避免把连接池跨进程带过去.

        连接绑定到创建它的进程与线程，pickle 或 `copy` 后在别处恢复没有意义.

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
        """为每个客户端类创建独立注册表，避免子类共用父类连接名."""
        super().__init_subclass__(**kwargs)
        cls._state = SyncRegistryState()

    @classmethod
    def _reset_after_fork(cls) -> None:
        """在 fork 出的子进程里丢弃继承来的注册表.

        只清引用，不调用 `close()`：子进程关闭的是父子共享的连接，`pika` 关闭连接时
        会向 broker 发送 close 帧，影响父进程正在使用的连接.
        锁也必须换新：fork 的瞬间若其它线程正持有锁，子进程里永远等不到.
        """
        for target in _iter_subclasses(cls):
            target._state = SyncRegistryState()

    def _bind_process(self) -> None:
        """把实例绑定到首次使用的进程，fork 后的旧实例直接拒绝.

        延迟到首次操作才绑定，是为了允许“父进程只 `init`、子进程再启动”的
        预加载用法：此时还没有任何连接，子进程接管是安全的.

        Raises:
            ClientStateError: 实例在另一个进程里已经用过.
        """
        pid = os.getpid()
        bound = getattr(self, "_pid", None)
        if bound is None:
            self._pid = pid
            return
        if bound != pid:
            raise ClientStateError(
                f"{type(self).__name__} was created/used in process {bound}, current process {pid}; "
                "call init()/open() again after fork and do not carry the old instance into the child"
            )

    def _is_foreign_process(self) -> bool:
        """当前是否处在 fork 出的子进程里.

        Returns:
            bool: 实例已在别的进程使用过，且当前进程不同.
        """
        bound = getattr(self, "_pid", None)
        return bound is not None and bound != os.getpid()

    @classmethod
    def _check_name(cls, name: str) -> str:
        require_text(name, f"{cls.__name__}.name")
        return name

    @classmethod
    def _check_meta(cls, name: str, client: SyncClientProtocol, meta: Any) -> None:
        if client.meta != meta:
            raise ClientConfigError(
                f"client {name!r} is already registered with different config; "
                "reusing a name with new config is not allowed; "
                f"call {cls.__name__}.close_named({name!r}) before re-initializing"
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
        """登记一个命名连接，但不建立网络连接.

        构造器只做内存初始化，真正连接发生在 `open()` 或第一次操作时.
        同一名称已存在且配置一致时复用实例；配置不同则拒绝，避免静默切换端点.

        Args:
            meta (Any): 客户端配置对象.
            name (str, optional): 连接名，默认 `default`.
            logger (Any, optional): 注入的 logger，名称已存在时忽略.
            observer (Observer | None, optional): 观测回调，传入后覆盖旧回调.

        Returns:
            Self: 注册表中的客户端实例.

        Raises:
            ClientConfigError: 名称为空，或同名已注册了不同配置.
            ClientStateError: 同名客户端正在关闭.

        设计逻辑：整个查找/登记在锁内完成，防止两个线程同时创建同一名称的实例；
        构造器可能在锁内执行，因此约定构造器不得做 I/O.
        """
        name = cls._check_name(name)
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None and entry.closing:
                raise ClientStateError(f"client {name!r} is closing; retry later")
            if entry is not None:
                existing = entry.client
                if getattr(existing, "closed", False):
                    state.entries.pop(name, None)
                else:
                    cls._check_meta(name, existing, meta)
                    if observer is not None:
                        existing.set_observer(observer)
                    return cast("Self", existing)
            client = cast(Callable[..., Self], cls)(meta, logger=logger)
            if observer is not None:
                client.set_observer(observer)
            state.entries[name] = SyncEntry(client)
        cls._resolve_logger(logger).debug("registered client: %s[%s]", cls.__name__, name)
        return client

    @classmethod
    def open(
        cls,
        meta: Any,
        *,
        name: str = "default",
        logger: Any = None,
        observer: Observer | None = None,
    ) -> Self:
        """登记并启动命名连接，启动失败会保持可重试状态.

        Args:
            meta (Any): 客户端配置对象.
            name (str, optional): 连接名，默认 `default`.
            logger (Any, optional): 注入的 logger.
            observer (Observer | None, optional): 观测回调.

        Returns:
            Self: 已启动的客户端.

        Raises:
            ClientConfigError: 同名配置冲突.
            ClientStateError: 名称正在关闭，或启动过程中被关闭.
            ClientError: 建立连接失败，实例仍留在注册表中，可修复外部条件后重试.

        设计逻辑：`start()` 在注册表锁外执行，慢驱动不会阻塞其它名称；
        同一名称的并发 `open()` 通过 `SyncEntry.starting` 事件单飞：
        只有第一个线程调用 `start()`，其余线程等待事件后复查 `started`，
        避免两个线程各自建立一套连接池.
        启动前再次确认未进入关闭流程，启动后检查是否被并发关闭，缩小竞态窗口.
        """
        client = cls.init(meta, name=name, logger=logger, observer=observer)
        state = cls._state
        while True:
            with state.lock:
                entry = state.entries.get(name)
                if entry is not None and entry.closing:
                    raise ClientStateError(f"client {name!r} is closing; retry later")
                if entry is not None and entry.client is not client:
                    raise ClientStateError(f"client {name!r} was replaced during initialization; call open() again")
                if entry is None:
                    raise ClientStateError(f"client {name!r} was removed during initialization; call open() again")
                if getattr(client, "closed", False):
                    raise ClientStateError(f"client {name!r} is closed; call close_named before re-initializing")
                if client.started:
                    return client
                event = entry.starting
                if event is None:
                    event = threading.Event()
                    if entry is not None:
                        entry.starting = event
                    leader = True
                else:
                    leader = False
            if not leader:
                # 有界等待并复查条目：关闭或状态替换必须能唤醒等待者，不能依赖 Leader 最终返回.
                while not event.wait(0.1):
                    with state.lock:
                        current = state.entries.get(name)
                        if current is not entry or entry.closing or getattr(client, "closed", False):
                            raise ClientStateError(
                                f"client {name!r} was closed or replaced during initialization; call open() again"
                            )
                continue
            try:
                client.start()
            finally:
                with state.lock:
                    current = state.entries.get(name)
                    if current is not None and current.starting is event:
                        current.starting = None
                event.set()
            if getattr(client, "closed", False):
                raise ClientStateError(f"client {name!r} was closed during startup")
            with state.lock:
                current = state.entries.get(name)
                if current is not entry or entry.closing:
                    raise ClientStateError(f"client {name!r} was closed or replaced during startup")
            cls._resolve_logger(logger).info("client ready: %s[%s]", cls.__name__, name)
            return client

    @classmethod
    def lookup(cls, name: str = "default") -> Self:
        """按名称取已登记的客户端，不会自动创建.

        Args:
            name (str, optional): 连接名，默认 `default`.

        Returns:
            Self: 客户端实例.

        Raises:
            ClientStateError: 名称未登记、正在关闭或该实例已关闭.

        设计逻辑：名称查找与关闭检查在锁内取快照，但返回后实例仍可能被并发关闭；
        需要强一致的调用方应自行协调生命周期.
        """
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None and entry.closing:
                raise ClientStateError(f"client {name!r} is closing; retry later")
            client = None if entry is None else entry.client
        if client is None:
            raise ClientStateError(f"client {name!r} is not initialized; call {cls.__name__}.init() or .open() first")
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

        返回新的字典；调用方可以安全迭代，但其中的实例本身仍可能被并发关闭.

        Returns:
            dict[str, Self]: 连接名到实例的副本.
        """
        state = cls._state
        with state.lock:
            return {name: entry.client for name, entry in state.entries.items()}

    @classmethod
    def _probe_health(cls, name: str, client: Any, timeout: float) -> Any:
        """在守护线程里执行客户端的 `ping()`，同一名称的在途探测会被复用.

        复用是为了给卡死的探测设置上界：反复调用 `health_all` 不应每次都新建线程，
        否则一个永久阻塞的客户端会持续制造后台线程. 探测结束后由回调清理条目，
        下一次健康检查重新发起.

        Args:
            name (str): 连接名.
            client (Any): 待探测的客户端.
            timeout (float): 本次等待秒数.

        Returns:
            Any: `ping()` 的返回值.

        Raises:
            _HealthTimeoutError: 超过期限仍未返回.
            Exception: `ping()` 自身抛出的异常原样传递.
        """
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is None:
                # 名称刚被移除：本次探测无法复用，执行后由等待方收尾.
                box = _start_probe(client.ping)
                box.add_done_callback(_consume_future)
            else:
                probe = entry.probe
                if probe is not None and probe[0] is not client:
                    # 名称已被同名的另一个实例替换，旧探测的结果不再有用.
                    entry.probe = None
                    probe = None
                if probe is None:
                    box = _start_probe(client.ping)
                    entry.probe = (client, box)
                    box.add_done_callback(functools.partial(cls._finish_probe, state, name, client))
                else:
                    box = probe[1]
        # 等待必须在锁外进行：探测最长可达 timeout 秒，持锁等待会阻塞整个注册表.
        return _wait_probe(box, timeout)

    @classmethod
    def _finish_probe(cls, state: SyncRegistryState, name: str, client: Any, box: Future[Any]) -> None:
        """探测结束后的清理：只移除属于自己的条目并消费结果.

        Args:
            state (SyncRegistryState): 发起探测时的注册表状态，避免运行期替换后清理错对象.
            name (str): 连接名.
            client (Any): 发起探测的客户端.
            box (Future[Any]): 已结束的探测结果.
        """
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None:
                probe = entry.probe
                if probe is not None and probe[0] is client and probe[1] is box:
                    entry.probe = None
        if not box.cancelled():
            with contextlib.suppress(Exception):  # 结果已无人等待时也要取走异常
                box.exception()

    @classmethod
    def health_all(cls, *, timeout: float | None = None) -> dict[str, bool]:
        """对全部命名连接做一次轻量健康检查.

        有 `ping()` 的客户端调用驱动探活.
        HTTP 没有统一探活接口，退化为 `started and not closed`.
        单个连接失败不影响其它连接.

        Args:
            timeout (float | None, optional): 单个客户端探活的最长等待秒数；
                None 表示完全由客户端自身的超时配置控制.
                超时的探测线程无法被强制结束，会在后台继续运行；
                同一名称的在途探测会被后续调用复用，不会重复创建线程.

        Returns:
            dict[str, bool]: 连接名到健康状态.

        Raises:
            ClientConfigError: `timeout` 不是正的有限数值.

        设计逻辑：熔断打开或已关闭的客户端直接判为不健康，不再触发 I/O；
        超时探测复用同一个 Future，避免一个永久阻塞的客户端持续制造后台线程.
        """
        if timeout is not None:
            require_number(timeout, "health_all timeout", minimum=0, exclusive_min=True)
        result: dict[str, bool] = {}
        for name, client in cls.instances().items():
            if getattr(client, "closed", False):
                result[name] = False
                continue
            if _circuit_open(client):
                result[name] = False
                continue
            ping = getattr(client, "ping", None)
            if callable(ping):
                try:
                    result[name] = bool(ping() if timeout is None else cls._probe_health(name, client, timeout))
                except _HealthTimeoutError as err:
                    client.logger.warning(
                        "client health check timed out: %s[%s]: %s",
                        cls.__name__,
                        name,
                        escape_log_text(err),
                    )
                    result[name] = False
                except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
                    client.logger.warning(
                        "client health check failed: %s[%s]: %s",
                        cls.__name__,
                        name,
                        escape_log_text(err),
                    )
                    result[name] = False
            else:
                result[name] = bool(getattr(client, "started", False))
        return result

    @classmethod
    def _clear_closing(
        cls,
        state: SyncRegistryState,
        name: str,
        client: SyncClientProtocol | None,
        *,
        error: BaseException | None = None,
    ) -> None:
        """清除属于该实例的"关闭中"标记、超时记录并唤醒等待者.

        名称可能在旧实例关闭期间被新实例复用，按实例身份清理可避免误伤新实例.
        调用方必须已持有 `state.lock`.

        Args:
            state (SyncRegistryState): 发起关闭时的注册表状态.
            name (str): 连接名.
            client (Any): 本次关闭的实例.
            error (BaseException | None, optional): 关闭失败时的原始异常；
                并发等待同一个关闭的调用者会收到它. `None` 表示关闭成功结束.
        """
        entry = state.entries.get(name)
        if entry is not None and entry.client is client:
            entry.closing = False
            entry.stuck = False
            entry.close_error = error
            if entry.close_event is not None:
                entry.close_event.set()

    @classmethod
    def _mark_stuck(cls, state: SyncRegistryState, name: str, client: SyncClientProtocol, box: Future[Any]) -> None:
        """记录一个已超时但仍在后台执行的 close()；已完成则不记录.

        Args:
            state (SyncRegistryState): 发起关闭时的注册表状态.
            name (str): 连接名.
            client (Any): 本次关闭的实例.
            box (Future[Any]): 后台 close() 的结果.
        """
        if box.done():
            return
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None and entry.client is client and entry.closing:
                entry.stuck = True

    @classmethod
    def _finish_late_close(
        cls, state: SyncRegistryState, name: str, client: SyncClientProtocol, done: Future[Any]
    ) -> None:
        """超时后 `close()` 结束时的收尾：成功则移除，失败则保留以便重试.

        Args:
            state (SyncRegistryState): 发起关闭时的注册表状态，避免状态替换后清理错对象.
            name (str): 连接名.
            client (Any): 本次尝试关闭的实例.
            done (Future[Any]): 后台 `close()` 的结果.
        """
        error = None if done.cancelled() else done.exception()
        event = None
        with state.lock:
            entry = state.entries.get(name)
            if entry is not None and entry.client is client:
                entry.closing = False
                entry.stuck = False
                entry.close_error = error
                event = entry.close_event
                if error is None:
                    state.entries.pop(name, None)
        if event is not None:
            # 唤醒所有等待同一个关闭任务的并发调用者.
            event.set()
        if error is None:
            _REGISTRY_LOGGER.info("client closed (finished after timeout): %s[%s]", cls.__name__, name)
        else:
            client.logger.error(
                "client %s[%s] failed to close after timing out: %s",
                cls.__name__,
                name,
                escape_log_text(error),
            )

    @classmethod
    def close_named(cls, name: str = "default", *, timeout: float | None = None) -> None:
        """关闭并移除一个命名连接，名称不存在时什么也不做.

        关闭动作在锁外执行；开始前先在锁内把名称标记为关闭中，
        阻止并发 `init()` 复用即将失效的实例.

        Args:
            name (str, optional): 连接名，默认 `default`.
            timeout (float | None, optional): 等待 `close()` 返回的最长秒数.
                None 表示一直等到它返回. 超时后 `close()` 仍在后台继续，名称保持
                "关闭中"，直到它真正结束；确需提前恢复名称时使用 `abandon_named()`.

        Returns:
            None: 无返回值.

        Raises:
            ClientConfigError: `timeout` 不是正的有限数值.
            ClientStateError: 关闭超过 `timeout`.
            Exception: 客户端 `close()` 抛出的异常原样传递.

        设计逻辑：关闭成功后才移除条目；失败时保留，调用方可以修复外部条件后重试.
        超时不等于完成，后台回调 `_finish_late_close` 负责最终收尾，
        期间名称不可复用，避免新旧实例共享同名状态.
        并发调用者共享同一个关闭任务并等待它完成，避免第二个调用者提前返回；
        等待方使用自己的 `timeout`，超时只结束等待，不取消正在进行的关闭.
        """
        if timeout is not None:
            require_number(timeout, "close_named timeout", minimum=0, exclusive_min=True)
        state = cls._state
        leader = False
        with state.lock:
            entry = state.entries.get(name)
            if entry is None:
                return
            client = entry.client
            event = entry.close_event
            if not entry.closing:
                leader = True
                entry.closing = True
                entry.stuck = False
                entry.close_error = None
                event = threading.Event()
                entry.close_event = event
                if entry.starting is not None:
                    entry.starting.set()
        if not leader:
            # 由另一个调用者负责关闭：等待同一个关闭结果，而不是提前返回.
            if event is None:
                raise ClientStateError(f"client {name!r} is closing without an active close task")
            deadline = None if timeout is None else time.monotonic() + timeout
            while True:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    closed, error, next_event = False, None, None
                else:
                    closed, error, next_event = cls._wait_close_round(state, name, entry, event, remaining)
                if not closed:
                    raise ClientStateError(f"closing client {name!r} timed out: another close is still running")
                if next_event is None:
                    if error is not None:
                        raise error
                    return
                # 等待期间已有新一轮关闭开始：上一轮结果被覆盖，继续等当前这一代.
                event = next_event
        try:
            if timeout is None:
                client.close()
            else:
                _start_bounded_close(
                    client,
                    timeout,
                    functools.partial(cls._finish_late_close, state, name, client),
                )
        except _CloseTimeoutError as err:
            cls._mark_stuck(state, name, client, err.box)
            raise ClientStateError(f"closing client {name!r} timed out: {err}") from None
        except BaseException as err:
            with state.lock:
                cls._clear_closing(state, name, client, error=err)
            raise
        with state.lock:
            # 关闭成功后才移除；关闭失败时保留条目，调用方可以修复外部条件后重试.
            if state.entries.get(name) is entry:
                state.entries.pop(name, None)
            entry.close_error = None
            if entry.close_event is not None:
                entry.close_event.set()
        _REGISTRY_LOGGER.info("client closed: %s[%s]", cls.__name__, name)

    @classmethod
    def close_all(cls, *, timeout: float | None = None) -> None:
        """关闭并移除本类注册表中的全部客户端.

        单个关闭失败不影响其余连接.

        Args:
            timeout (float | None, optional): 等待每个 `close()` 返回的最长秒数.
                超时的 `close()` 仍在后台继续，对应名称保持"关闭中"直到真正结束；
                确需提前恢复名称时使用 `abandon_named()` / `abandon_all()`.

        Returns:
            None: 全部关闭成功时无返回值.

        Raises:
            ClientConfigError: `timeout` 不是正的有限数值.
            ClientStateError: 有连接关闭失败或超时，消息里列出失败名称.

        设计逻辑：先在锁内挑选并标记待关闭名称，再在锁外逐个关闭，
        既避免长时间持锁，也防止并发调用重复关闭同一实例.
        对已被其它调用者认领的名称，本调用等待同一个关闭任务完成，
        而不是跳过并让调用方误以为全部关闭已经结束.
        """
        if timeout is not None:
            require_number(timeout, "close_all timeout", minimum=0, exclusive_min=True)
        state = cls._state
        with state.lock:
            targets: list[tuple[str, SyncEntry]] = []
            waits: list[tuple[str, SyncEntry]] = []
            for name, entry in state.entries.items():
                if entry.closing:
                    # 另一个调用者正在关闭该名称：本调用者仍等待同一个关闭任务.
                    waits.append((name, entry))
                    continue
                entry.closing = True
                entry.stuck = False
                entry.close_error = None
                entry.close_event = threading.Event()
                if entry.starting is not None:
                    entry.starting.set()
                targets.append((name, entry))
        failures = []
        _index = 0
        try:
            for _index, (name, entry) in enumerate(targets):
                client = entry.client
                timed_out = False
                error: BaseException | None = None
                try:
                    if timeout is None:
                        client.close()
                    else:
                        _start_bounded_close(
                            client,
                            timeout,
                            functools.partial(cls._finish_late_close, state, name, client),
                        )
                except _CloseTimeoutError as err:
                    timed_out = True
                    cls._mark_stuck(state, name, client, err.box)
                    failures.append(name)
                    client.logger.warning(
                        "timed out closing client %s[%s]; waiting in the background", cls.__name__, name
                    )
                except Exception as err:
                    error = err
                    failures.append(name)
                    client.logger.exception("failed to close client %s[%s]", cls.__name__, name)
                else:
                    with state.lock:
                        # 只移除本次关闭的实例，避免误删关闭期间新建的同名客户端.
                        if state.entries.get(name) is entry:
                            state.entries.pop(name, None)
                        entry.close_error = None
                        if entry.close_event is not None:
                            entry.close_event.set()
                finally:
                    if not timed_out and error is not None:
                        with state.lock:
                            cls._clear_closing(state, name, client, error=error)
            cls._wait_for_shared_closes(waits, timeout, failures)
        except BaseException as err:
            # KeyboardInterrupt / SystemExit 穿过循环时，尚未处理的名称还带着
            # closing 标记，不恢复会让 init()/open() 永远报“正在关闭”.
            # 已超时的名称保持 closing/stuck，由 abandon_* 显式恢复.
            with state.lock:
                for remaining_name, remaining_entry in targets[_index:]:
                    cls._clear_closing(state, remaining_name, remaining_entry.client, error=err)
            raise
        if failures:
            raise ClientStateError(f"failed or timed out closing {cls.__name__} clients: {', '.join(failures)}")
        _REGISTRY_LOGGER.info(
            "all clients closed: %s (%d)",
            cls.__name__,
            len(targets) - len(failures),
        )

    @classmethod
    def _wait_close_round(
        cls,
        state: SyncRegistryState,
        name: str,
        entry: SyncEntry,
        event: threading.Event,
        wait: float | None,
    ) -> tuple[bool, BaseException | None, threading.Event | None]:
        """等待一轮关闭闭环，并在锁内读取这一轮的结果.

        Args:
            state (SyncRegistryState): 注册表状态.
            name (str): 连接名.
            entry (SyncEntry): 发起等待时该名称的条目.
            event (threading.Event): 本轮关闭的完成信号.
            wait (float | None): 本轮等待秒数；None 表示一直等待.

        Returns:
            tuple[bool, BaseException | None, threading.Event | None]:
                第一项为 False 表示等待超时；第二项是本轮关闭失败时的原始异常；
                第三项非 None 表示等待期间已有新一轮关闭开始，本轮结果已被覆盖.

        设计逻辑：事件被设置后，`close_error` 仍可能被下一代关闭重置为 None；
        必须回到锁内确认事件仍是当前这一代（`entry.close_event is event`），
        否则会把“关闭失败”误读成“关闭成功”.
        """
        if not event.wait(wait):
            return False, None, None
        with state.lock:
            if state.entries.get(name) is not entry:
                # 条目已移除：本轮关闭成功，或名称被显式放弃.
                return True, None, None
            if entry.close_event is event:
                return True, entry.close_error, None
            return True, None, entry.close_event

    @classmethod
    def _wait_for_shared_closes(
        cls,
        waits: list[tuple[str, SyncEntry]],
        timeout: float | None,
        failures: list[str],
    ) -> None:
        """等待其它调用者正在执行的关闭任务，并登记失败或超时.

        Args:
            waits (list[tuple[str, SyncEntry]]): 关闭中的名称与条目快照.
            timeout (float | None): 每个关闭任务的最长等待秒数；None 表示一直等待.
            failures (list[str]): 失败名称收集列表，就地追加.

        Returns:
            None: 无返回值.

        设计逻辑：与异步注册表的 `aclose_all()` 一致，等待同一个关闭任务，
        而不是跳过并让调用方误以为全部关闭已经结束；
        等待方使用自己的 `timeout`，超时只结束等待，不取消正在进行的关闭.
        """
        for name, entry in waits:
            event = entry.close_event
            if event is None:
                failures.append(name)
                continue
            deadline = None if timeout is None else time.monotonic() + timeout
            while True:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    closed, error, next_event = False, None, None
                else:
                    closed, error, next_event = cls._wait_close_round(cls._state, name, entry, event, remaining)
                if not closed:
                    failures.append(name)
                    _REGISTRY_LOGGER.warning("timed out waiting for another close of client %s[%s]", cls.__name__, name)
                    break
                if next_event is not None:
                    # 新一轮关闭已开始：旧结果被覆盖，继续等当前这一代.
                    event = next_event
                    continue
                if error is not None:
                    failures.append(name)
                    entry.client.logger.error(
                        "client %s[%s] failed to close: %s",
                        cls.__name__,
                        name,
                        escape_log_text(error),
                    )
                break

    @classmethod
    def abandon_named(cls, name: str = "default") -> bool:
        """放弃一个 close() 超时且仍未返回的名称，使其可以重新初始化.

        只对 `close_named(..., timeout=...)` / `close_all(timeout=...)` 报告超时、
        且后台 close() 仍未结束的名称生效；正在正常关闭的名称不会被放弃.
        旧实例的 close() 仍在后台执行，完成后不会再触碰同名新实例；
        若它最终失败，旧实例的资源可能泄漏，调用方需要自行确认.

        Args:
            name (str, optional): 连接名，默认 `default`.

        Returns:
            bool: 确实放弃了一个卡住的名称返回 True.

        设计逻辑：卡住的名称占着“关闭中”状态，会让 `init()` 永远等不到可复用实例；
        显式放弃把恢复决策交给调用方，并在日志中说明可能泄漏的风险.
        """
        state = cls._state
        with state.lock:
            entry = state.entries.get(name)
            if entry is None or not entry.stuck:
                return False
            state.entries.pop(name, None)
            # 关闭已被放弃：唤醒等待同一关闭任务的调用者，明确告诉他们未得到可靠结果.
            entry.close_error = ClientStateError(f"client {name!r} was abandoned while its close() was still running")
            if entry.close_event is not None:
                entry.close_event.set()
        _REGISTRY_LOGGER.warning(
            "timed out closing client %s[%s]; the name was abandoned and the background close() "
            "is still running, so resources may leak",
            cls.__name__,
            name,
        )
        return True

    @classmethod
    def abandon_all(cls) -> list[str]:
        """放弃所有 close() 超时且仍未返回的名称，便于关停流程恢复.

        Returns:
            list[str]: 实际被放弃的名称.

        设计逻辑：逐个调用 `abandon_named()` 而不是批量改字典，
        让身份校验与日志语义与单名称路径保持一致.
        """
        state = cls._state
        with state.lock:
            names = [name for name, entry in state.entries.items() if entry.stuck]
        return [name for name in names if cls.abandon_named(name)]
