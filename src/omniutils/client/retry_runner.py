#!/usr/bin/python3

# @Author : 0xfe
# @File   : retry_runner.py
# @Time   : 2026/12/05

"""客户端共用的重试执行器.

各客户端在熔断器内部执行一次或多次尝试；`attempts <= 1` 时直接调用，
省掉重试装饰器为单次尝试构造的额外包装. 这里把这段重复控制流收敛到一处，
错误映射、连接获取与观测仍留在各客户端，避免耦合驱动细节.

依赖方向：只依赖 `resilience` 的重试实现与 `utils.protocols.LoggerLike`，
不感知具体客户端、数据库或事件循环，因此同步与异步客户端都能复用.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import replace

from omniutils.client.resilience import DEFAULT_RETRY_ON, RetryPolicy, retry_async, retry_sync
from omniutils.utils.protocols import LoggerLike


def _effective_policy(policy: RetryPolicy, attempts: int) -> RetryPolicy:
    """返回以显式 `attempts` 为准的策略副本.

    参数：`policy` 是调用方配置的策略；`attempts` 是本次调用的尝试次数上限。
    返回：二者次数一致时原样返回，否则返回替换了 `attempts` 的副本。
    原因：`retry_sync()`/`retry_async()` 只读取策略里的次数，若直接透传，
    显式传入的 `attempts`（例如客户端按配置裁剪后的次数）会被静默忽略。
    """
    if policy.attempts == attempts:
        return policy
    return replace(policy, attempts=attempts)


def run_sync[T](
    invoke: Callable[[], T],
    *,
    attempts: int,
    policy: RetryPolicy,
    logger: LoggerLike,
    operation: str,
    retry_on: tuple[type[BaseException], ...] = DEFAULT_RETRY_ON,
    on_retry: Callable[[int, BaseException, float], None] | None = None,
) -> T:
    """同步执行一次调用，`attempts > 1` 时按策略重试.

    Args:
        invoke (Callable[[], T]): 单次尝试，内部负责异常映射.
        attempts (int): 允许的尝试次数，`1` 表示不重试.
        policy (RetryPolicy): 重试策略.
        logger (LoggerLike): 重试日志器.
        operation (str): 日志里的操作名.
        retry_on (tuple[type[BaseException], ...], optional): 可重试异常.
        on_retry (Callable[[int, BaseException, float], None] | None, optional):
            重试前回调，通常用于观测事件.

    Returns:
        T: `invoke()` 的返回值.

    Raises:
        Exception: `invoke()` 在最后一次尝试抛出的原始异常.

    设计逻辑：单次尝试走快路径，避免无意义地构造重试上下文；
    多次尝试交给 `retry_sync()`，使退避、日志与回调行为只有一处实现.
    """
    if attempts <= 1:
        return invoke()
    return retry_sync(
        invoke,
        policy=_effective_policy(policy, attempts),
        logger=logger,
        operation=operation,
        retry_on=retry_on,
        on_retry=on_retry,
    )


async def run_async[T](
    invoke: Callable[[], Awaitable[T]],
    *,
    attempts: int,
    policy: RetryPolicy,
    logger: LoggerLike,
    operation: str,
    retry_on: tuple[type[BaseException], ...] = DEFAULT_RETRY_ON,
    on_retry: Callable[[int, BaseException, float], None] | None = None,
) -> T:
    """异步执行一次调用，`attempts > 1` 时按策略重试.

    Args:
        invoke (Callable[[], Awaitable[T]]): 单次尝试，内部负责异常映射.
        attempts (int): 允许的尝试次数，`1` 表示不重试.
        policy (RetryPolicy): 重试策略.
        logger (LoggerLike): 重试日志器.
        operation (str): 日志里的操作名.
        retry_on (tuple[type[BaseException], ...], optional): 可重试异常.
        on_retry (Callable[[int, BaseException, float], None] | None, optional):
            重试前回调，通常用于观测事件.

    Returns:
        T: `invoke()` 的结果.

    Raises:
        Exception: `invoke()` 在最后一次尝试抛出的原始异常.

    设计逻辑：与 `run_sync()` 对称，单次尝试直接 await，省去重试包装；
    多次尝试委托给 `retry_async()`，等待期间不阻塞事件循环.
    """
    if attempts <= 1:
        return await invoke()
    return await retry_async(
        invoke,
        policy=_effective_policy(policy, attempts),
        logger=logger,
        operation=operation,
        retry_on=retry_on,
        on_retry=on_retry,
    )


__all__ = ("run_async", "run_sync")
