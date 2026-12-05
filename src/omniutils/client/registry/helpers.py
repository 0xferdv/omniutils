#!/usr/bin/python3

# @Author : 0xfe
# @File   : helpers.py
# @Time   : 2026/12/05

"""注册表共享的协议、超时助手与关闭/探测基础设施.

同步与异步注册表都在这里取用统一的超时常量、守护线程探测与有界关闭工具，
避免两端各自实现一套语义不一致的停机逻辑.

关键取舍：

- 超时不是可选装饰：任何可能永久阻塞的驱动调用都要有上界；
- 无法强制终止的线程/任务只放弃等待，由 Future/Task 容纳结果，
  在后续调用中复用而不是无限新建；
- 内部信号异常（`_DeadlineExceededError` 等）只在模块内流转，
  对外统一映射成 `ClientStateError`.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
from collections.abc import Awaitable, Callable, Iterator
from concurrent.futures import Future, wait
from typing import Any, Protocol, Self

from omniutils.client.resilience import CircuitState

_REGISTRY_LOGGER = logging.getLogger("omniutils.client.registry")

_CANCEL_TIMEOUT = 5.0
_CLOSE_TIMEOUT = 10.0
_CANCEL_GRACE = 1.0
_HEALTH_TIMEOUT = 5.0


class _DeadlineExceededError(Exception):
    """内部信号：操作超过关停截止时间."""


class _HealthTimeoutError(Exception):
    """内部信号：同步健康检查超过调用方给的期限."""


class _CloseTimeoutError(Exception):
    """内部信号：同步关闭超过调用方给的期限."""

    def __init__(self, message: str, box: Future[Any]) -> None:
        """记录超时的 close() 结果容器，供调用方判断后台是否已经完成.

        Args:
            message (str): 错误描述.
            box (Future[Any]): 仍在后台执行的 close() 结果.
        """
        super().__init__(message)
        self.box = box


def _start_probe(func: Callable[[], Any]) -> Future[Any]:
    """在守护线程里执行一次探测，返回承载结果的 Future.

    线程无法被强制终止；超时的探测仍在后台运行，由 Future 容纳结果，
    避免重复探测为同一个客户端反复创建线程.

    Args:
        func (Callable[[], Any]): 无参探测函数.

    Returns:
        Future[Any]: 探测结果的 Future.
    """
    box: Future[Any] = Future()

    def run() -> None:
        try:
            box.set_result(func())
        except BaseException as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            box.set_exception(err)

    threading.Thread(target=run, name="omniutils-health", daemon=True).start()
    return box


def _wait_probe(box: Future[Any], timeout: float) -> Any:
    """等待探测结果，超过期限抛 `_HealthTimeoutError`.

    Args:
        box (Future[Any]): `_start_probe` 返回的 Future.
        timeout (float): 等待秒数.

    Returns:
        Any: 探测函数返回值.

    Raises:
        _HealthTimeoutError: 超过期限仍未返回.
        Exception: 探测自身抛出的异常原样传递.
    """
    done, _ = wait([box], timeout=timeout)
    if done:
        # 只有 Future 已结束才读取异常，避免把等待期限与客户端自身的 TimeoutError 混为一谈.
        return box.result()
    raise _HealthTimeoutError(f"no response within {timeout:g}s") from None


def _consume_future(box: Future[Any]) -> None:
    """取走无人等待的 Future 结果，避免未消费异常告警.

    Args:
        box (Future[Any]): 已结束的探测结果.
    """
    if not box.cancelled():
        with contextlib.suppress(Exception):
            box.exception()


def _start_bounded_close(
    client: SyncClientProtocol,
    timeout: float,
    on_late_done: Callable[[Future[Any]], None],
) -> None:
    """在守护线程里执行 `close()`，最多等待 timeout 秒.

    `close()` 无法被强制中断；超时后动作仍在后台继续，完成时交给
    `on_late_done` 收尾. 调用方必须让名称保持"关闭中"，直到该回调执行.

    Args:
        client (Any): 待关闭的客户端.
        timeout (float): 正常等待秒数.
        on_late_done (Callable[[Future[Any]], None]): 超时后 close 完成时的回调.

    Raises:
        _CloseTimeoutError: 超过期限仍未返回.
        Exception: `close()` 自身抛出的异常原样传递.
    """
    box: Future[Any] = Future()

    def run() -> None:
        try:
            client.close()
            box.set_result(None)
        except BaseException as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            box.set_exception(err)

    threading.Thread(target=run, name="omniutils-close", daemon=True).start()
    done, _ = wait([box], timeout=timeout)
    if done:
        # 期限与完成同时发生时按已完成处理；客户端自身的 TimeoutError 仍通过 result() 原样传播.
        box.result()
        return
    box.add_done_callback(on_late_done)
    raise _CloseTimeoutError(f"close() did not return within {timeout:g}s", box) from None


def _circuit_open(client: Any) -> bool:
    """客户端熔断器是否处于打开状态."""
    breaker = getattr(client, "breaker", None)
    return getattr(breaker, "state", None) is CircuitState.OPEN


def _client_loop_closed(client: AsyncClientProtocol) -> bool:
    """客户端绑定的事件循环是否已关闭.

    关闭后实例不能再使用，应重新初始化.
    """
    bound = getattr(client, "bound_loop", None)
    return bound is not None and bound.is_closed()


def _consume_task_result(task: asyncio.Task[Any]) -> None:
    """消费任务结果，避免被放弃的任务产生 "exception was never retrieved"."""
    if task.cancelled():
        return
    with contextlib.suppress(Exception):  # 取异常本身不应失败
        task.exception()


# ASYNC109 豁免：超时由调用方显式控制，这里只负责取消并等待退出.
async def _cancel_task(task: asyncio.Task[Any], timeout: float) -> bool:  # noqa: ASYNC109
    """取消任务并最多等待 timeout 秒.

    Args:
        task (asyncio.Task): 待取消任务.
        timeout (float): 等待其退出的秒数.

    Returns:
        bool: 在时限内退出返回 True，否则返回 False.
    """
    task.cancel()
    try:
        _, pending = await asyncio.wait({task}, timeout=timeout)
    except asyncio.CancelledError:
        task.add_done_callback(_consume_task_result)
        raise
    if not pending:
        _consume_task_result(task)
        return True
    task.add_done_callback(_consume_task_result)
    return False


async def _await_bounded(
    awaitable: Awaitable[Any],
    timeout: float,  # noqa: ASYNC109 - 超时语义由调用方显式控制
) -> Any:
    """等待协程完成，超时后取消.
    取消也不退出时不再无限等待.

    不用 `asyncio.wait_for`：驱动若吞掉 `CancelledError`，`wait_for` 在超时后
    仍会继续等取消完成，关停会被无限拖住.
    这里最多再等一个固定的取消宽限期.

    Args:
        awaitable (Awaitable[Any]): 待等待协程.
        timeout (float): 正常等待秒数.

    Returns:
        Any: 协程返回值.

    Raises:
        _DeadlineExceededError: 超过 timeout，或取消宽限期后仍未退出.
    """
    task = asyncio.ensure_future(awaitable)
    try:
        _, pending = await asyncio.wait({task}, timeout=timeout)
    except asyncio.CancelledError:
        task.cancel()
        task.add_done_callback(_consume_task_result)
        raise
    if not pending:
        return task.result()
    task.cancel()
    try:
        _, pending = await asyncio.wait({task}, timeout=_CANCEL_GRACE)
    except asyncio.CancelledError:
        task.add_done_callback(_consume_task_result)
        raise
    task.add_done_callback(_consume_task_result)
    if pending:
        raise _DeadlineExceededError(
            f"operation did not finish within {timeout:g}s and is still running {_CANCEL_GRACE:g}s after cancellation"
        )
    raise _DeadlineExceededError(f"operation did not finish within {timeout:g}s")


def _iter_subclasses(base: type) -> Iterator[Any]:
    """深度优先遍历注册表混入类及其全部子类.

    Args:
        base (type): 起始类.

    Yields:
        Any: 起始类自身与所有后代类.
            类属性由 `__init_subclass__` 动态创建，这里用 Any 避免 mypy 把 `type`
            当成没有注册表状态的普通类型.
    """
    stack = [base]
    while stack:
        current = stack.pop()
        yield current
        stack.extend(current.__subclasses__())


class SyncClientProtocol(Protocol):
    """同步客户端交给注册表管理所需的最小契约.

    可选成员（用 `getattr` 探测）：`closed`、`ping()`、`breaker`.
    只声明必需成员，避免注册表依赖某个具体驱动的实现细节；
    可选能力通过运行时探测，缺失时退化为更保守的行为（例如把 `started`
    当作健康状态）.
    """

    @property
    def meta(self) -> Any:
        """构造时的配置对象.

        注册表用对象相等性判断同名是否重复登记，因此实现应返回稳定配置.

        Returns:
            Any: 客户端配置对象.
        """
        ...

    @property
    def started(self) -> bool:
        """是否已完成初始化.

        注册表在 `open()` 中据此跳过重复启动；
        没有 `ping()` 时也用它作为健康状态.

        Returns:
            bool: 已完成为 True.
        """
        ...

    @property
    def logger(self) -> Any:
        """客户端日志器.

        注册表在健康检查或关闭失败时通过它记录每名称上下文.

        Returns:
            Any: 客户端 logger.
        """
        ...

    def start(self) -> Self:
        """幂等启动并按需建立连接.

        Returns:
            Self: 启动后的客户端自身.
        """
        ...

    def close(self) -> None:
        """释放连接资源.

        实现必须可重复调用；注册表在超时或失败时可能再次尝试.

        Returns:
            None: 无返回值.
        """
        ...


class AsyncClientProtocol(Protocol):
    """异步客户端交给注册表管理所需的最小契约.

    可选成员（用 `getattr` 探测）：`closed`、`bound_loop`、`ping()`、`breaker`.
    异步注册表额外依赖 `bound_loop` 判断实例能否在当前事件循环关闭，
    因此它虽是可选项，实现异步客户端时仍应提供.
    """

    @property
    def meta(self) -> Any:
        """构造时的配置对象.

        注册表用对象相等性判断同名是否重复登记，因此实现应返回稳定配置.

        Returns:
            Any: 客户端配置对象.
        """
        ...

    @property
    def started(self) -> bool:
        """是否已完成初始化.

        注册表在 `open()` 中据此跳过重复启动；
        没有 `ping()` 时也用它作为健康状态.

        Returns:
            bool: 已完成为 True.
        """
        ...

    @property
    def logger(self) -> Any:
        """客户端日志器.

        注册表在健康检查或关闭失败时通过它记录每名称上下文.

        Returns:
            Any: 客户端 logger.
        """
        ...

    async def start(self) -> Self:
        """幂等启动并按需建立连接.

        Returns:
            Self: 启动后的客户端自身.
        """
        ...

    async def aclose(self) -> None:
        """释放连接资源.

        实现必须可重复调用；注册表在超时或失败时可能再次尝试.

        Returns:
            None: 无返回值.
        """
        ...
