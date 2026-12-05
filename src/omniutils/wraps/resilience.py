#!/usr/bin/python3

# @Author : 0xfe
# @File   : resilience.py
# @Time   : 2026/12/05

"""wraps 子包：重试、超时与限流装饰器.

依赖方向：resilience -> infra.rate_limit / utils / wraps._shared；
本模块不依赖 client，也不把配额状态放到模块级，状态随每次装饰调用创建.
关键取舍：同步与异步各有一套实现，但共享同一套参数校验与退避计算；
等待分别使用 `time.sleep` 与 `asyncio.sleep`，避免阻塞事件循环.
"""

from __future__ import annotations

import asyncio
import functools
import time
from collections.abc import Awaitable, Callable, Coroutine
from concurrent.futures import Future
from contextvars import copy_context
from threading import Semaphore, Thread
from typing import Any

from omniutils.infra.rate_limit import RateLimitError, TokenBucket
from omniutils.utils.callables import is_await_fun
from omniutils.utils.protocols import LoggerLike
from omniutils.utils.validation import require_int, require_number
from omniutils.wraps._shared import (
    P,
    R,
    _compute_delay,
    _format_retry,
    _name_of,
    _reject_unsupported,
    _resolve_logger,
    _validate_retry,
)


def retry(
    attempts: int = 3,
    *,
    delay: float = 0.0,
    backoff: float = 1.0,
    max_delay: float | None = None,
    jitter: float = 0.0,
    exceptions: tuple[type[BaseException], ...] = (Exception,),
    logger: LoggerLike | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """失败重试装饰器（同步）.

    第 n 次重试前等待 `delay * backoff ** (n - 1)` 秒.
    重试次数用尽后原样抛出最后一次异常，保留原始异常类型与调用栈，
    便于上层 catcher 或业务分支继续处理（不包装成新的异常类型）.
    设计逻辑：只捕获 `exceptions` 列出的类型，其余异常立即传播；
    参数在装饰期校验，大 attempts 配指数退避可能导致浮点溢出的组合会提前报错，
    不把错误延迟到运行期以 `OverflowError` 结束.
    等待使用 `time.sleep`，因此只适用于同步调用；协程请使用 `aio_retry`.

    Args:
        attempts (int): 总尝试次数（含首次），默认 3，必须 >= 1.
        delay (float): 首次重试前的等待秒数，默认 0，必须 >= 0.
        backoff (float): 退避倍数，默认 1.0（固定间隔），必须 >= 0.
        max_delay (float | None): 单次等待上限，默认 None 表示不限制.
        jitter (float): 抖动系数，取值 [0, 1]，实际等待在
            `[wait * (1 - jitter), wait]` 之间随机，用于打散多实例的重试风暴.
        exceptions (tuple[type[BaseException], ...]): 需要重试的
            异常类型，默认 (Exception,).
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；返回原函数的结果或最后一次异常.

    Raises:
        ValueError: 参数不合法时在装饰期立即报错.
        TypeError: 被装饰对象是协程或生成器函数时.
        Exception: 重试次数用尽时原样抛出最后一次异常.
    """
    _validate_retry(attempts, delay, backoff, max_delay, jitter)

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        _reject_unsupported(func, "retry", "aio_retry")

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            attempt = 0
            while True:
                attempt += 1
                try:
                    return func(*args, **kwargs)
                except exceptions as err:
                    if attempt >= attempts:
                        raise
                    wait = _compute_delay(attempt, delay, backoff, max_delay, jitter)
                    _resolve_logger(logger).warning(
                        _format_retry(func, attempt, attempts, wait, err),
                    )
                    time.sleep(wait)

        return wrapper

    return decorator


def aio_retry(
    attempts: int = 3,
    *,
    delay: float = 0.0,
    backoff: float = 1.0,
    max_delay: float | None = None,
    jitter: float = 0.0,
    exceptions: tuple[type[BaseException], ...] = (Exception,),
    logger: LoggerLike | None = None,
) -> Callable[
    [Callable[P, Awaitable[R]]],
    Callable[P, Coroutine[Any, Any, R]],
]:
    """失败重试装饰器（协程），语义与 retry 相同，等待期间不阻塞事件循环.

    设计逻辑：退避计算与 `retry` 共用 `_compute_delay`，
    保证同步/异步路径的等待策略一致；等待使用 `asyncio.sleep`，
    让出事件循环，其他任务仍可运行.
    包装器保持协程函数形态，可继续叠加 `aio_timeout` / `aio_rate_limit`.

    Args:
        attempts (int): 总尝试次数（含首次），默认 3，必须 >= 1.
        delay (float): 首次重试前的等待秒数，默认 0，必须 >= 0.
        backoff (float): 退避倍数，默认 1.0（固定间隔），必须 >= 0.
        max_delay (float | None): 单次等待上限，默认 None 表示不限制.
        jitter (float): 抖动系数，取值 [0, 1].
        exceptions (tuple[type[BaseException], ...]): 需要重试的
            异常类型，默认 (Exception,).
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；返回原协程的结果或最后一次异常.

    Raises:
        TypeError: 被装饰对象不是协程函数时报错.
        ValueError: 参数不合法时在装饰期立即报错.
        Exception: 重试次数用尽时原样抛出最后一次异常.
    """
    _validate_retry(attempts, delay, backoff, max_delay, jitter)

    def decorator(
        func: Callable[P, Awaitable[R]],
    ) -> Callable[P, Coroutine[Any, Any, R]]:
        if not is_await_fun(func):
            raise TypeError(f"aio_retry can only decorate coroutine functions: {func!r}")

        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            attempt = 0
            while True:
                attempt += 1
                try:
                    return await func(*args, **kwargs)
                except exceptions as err:
                    if attempt >= attempts:
                        raise
                    wait = _compute_delay(attempt, delay, backoff, max_delay, jitter)
                    _resolve_logger(logger).warning(
                        _format_retry(func, attempt, attempts, wait, err),
                    )
                    await asyncio.sleep(wait)

        return wrapper

    return decorator


def timeout(
    seconds: float,
    *,
    logger: LoggerLike | None = None,
    max_workers: int = 32,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """同步超时装饰器.

    Python 无法抢占式中断线程，因此超时后底层调用仍在后台线程继续执行，
    调用方只是立刻拿到 TimeoutError.
    适用于保护可能长时间阻塞的 I/O 调用，不适合限制 CPU 计算.
    协程场景使用 aio_timeout（会真正取消任务）.
    设计逻辑：每次调用创建一个 daemon 线程与 `Future`，
    主线程只等待 `Future` 结果，因此不会永久阻塞调用方.
    后台线程在超时后仍可能完成并写入 `Future`，但其结果无人读取；
    业务自身抛出的 TimeoutError 会先写入 `Future`，与装饰器超时区分后再原样抛出.
    每个装饰器最多同时运行 `max_workers` 个调用，容量耗尽时立即拒绝而不排队；
    调用上下文通过 `contextvars` 复制到工作线程，避免超时包装改变业务行为.

    Args:
        seconds (float): 超时秒数，必须 > 0.
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.
        max_workers (int): 同时执行的调用上限，默认 32，必须 >= 1.
            超时后底层调用仍占用名额直到真正结束；满载时新调用立即抛 RuntimeError.

    Returns:
        Callable: 装饰器；超时前返回原函数结果.

    Raises:
        TimeoutError: 调用超过 seconds 仍未返回，或原函数自身抛出 TimeoutError.
        RuntimeError: 工作线程已满，或线程创建失败.
        ValueError: seconds 不是有限正数，或 max_workers 小于 1.
        TypeError: max_workers 不是整数，或被装饰对象是协程或生成器函数时.
    """
    require_number(seconds, "timeout seconds", minimum=0, exclusive_min=True)
    require_int(max_workers, "timeout max_workers", minimum=1)

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        _reject_unsupported(func, "timeout", "aio_timeout")
        slots = Semaphore(max_workers)

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            if not slots.acquire(blocking=False):
                raise RuntimeError(
                    f"{_name_of(func)} timeout executor is at capacity ({max_workers} running calls)",
                )
            future: Future[R] = Future()
            context = copy_context()

            def run() -> None:
                try:
                    result = context.run(func, *args, **kwargs)
                except BaseException as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
                    future.set_exception(err)
                else:
                    future.set_result(result)
                finally:
                    slots.release()

            try:
                Thread(target=run, name=f"timeout-{_name_of(func)}", daemon=True).start()
            except BaseException:
                slots.release()
                raise
            try:
                return future.result(timeout=seconds)
            except TimeoutError:
                if future.done():
                    # 结果可能与等待超时同时到达：成功时返回结果，业务 TimeoutError 则在此原样抛出.
                    return future.result()
                _resolve_logger(logger).error(
                    f"{_name_of(func)} timed out (>{seconds}s); the underlying call is still running in the background",
                )
                raise

        return wrapper

    return decorator


def aio_timeout(
    seconds: float,
    *,
    logger: LoggerLike | None = None,
) -> Callable[
    [Callable[P, Awaitable[R]]],
    Callable[P, Coroutine[Any, Any, R]],
]:
    """协程超时装饰器，超时时会真正取消被装饰的协程任务.

    设计逻辑：使用 `asyncio.timeout` 建立截止时间，超时后取消当前任务，
    被装饰协程因此有机会执行清理（如关闭连接）.
    捕获到 TimeoutError 后先检查 `deadline.expired()`：
    只有截止时间真正到期才按装饰器超时处理，
    原协程自身抛出的 TimeoutError 会原样传播.

    Args:
        seconds (float): 超时秒数，必须 > 0.
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；超时前返回原协程结果.

    Raises:
        TimeoutError: 调用超过 seconds 仍未返回，或原协程自身抛出 TimeoutError.
        TypeError: 被装饰对象不是协程函数时报错.
        ValueError: seconds 不是有限正数.
    """
    require_number(seconds, "aio_timeout seconds", minimum=0, exclusive_min=True)

    def decorator(
        func: Callable[P, Awaitable[R]],
    ) -> Callable[P, Coroutine[Any, Any, R]]:
        if not is_await_fun(func):
            raise TypeError(f"aio_timeout can only decorate coroutine functions: {func!r}")

        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            deadline = asyncio.timeout(seconds)
            try:
                async with deadline:
                    return await func(*args, **kwargs)
            except TimeoutError:
                if not deadline.expired():
                    # 业务自身抛出的 TimeoutError，不是本装饰器的超时.
                    raise
                _resolve_logger(logger).error(
                    f"{_name_of(func)} timed out (>{seconds}s); task cancelled",
                )
                raise

        return wrapper

    return decorator


def rate_limit(
    calls: int,
    period: float,
    *,
    block: bool = True,
    logger: LoggerLike | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """进程内限流装饰器（令牌桶）.

    桶容量为 calls，每 period 秒补满：空闲后允许突发 calls 次，
    之后按 calls / period 的速率放行.
    设计逻辑：桶在装饰期创建，每个被装饰函数拥有独立配额；
    每次调用先尝试取令牌，未取到就按返回的等待时间重试，
    `block=False` 时直接抛 `RateLimitError`，避免调用方线程被挂起.
    等待使用 `time.sleep`，只适用于同步调用；协程请使用 `aio_rate_limit`.
    配额按进程生效，多进程/多实例共享需要分布式限流.

    Args:
        calls (int): 每个 period 内允许的调用次数，必须 >= 1.
        period (float): 时间窗口秒数，必须 > 0.
        block (bool): True 表示等待到可执行为止，False 表示超过配额
            时直接抛 RateLimitError，默认 True.
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；返回原函数结果或抛出限流异常.

    Raises:
        RateLimitError: block=False 且超过配额时.
        ValueError: calls 不是正整数，或 period 不是有限正数.
        TypeError: 被装饰对象是协程或生成器函数时.

    Note:
        配额按进程、按被装饰函数独立，多进程/多实例共享配额需要分布式限流
        （如 redis），不在本装饰器范围内.
    """
    require_int(calls, "rate_limit calls", minimum=1)
    require_number(period, "rate_limit period", minimum=0, exclusive_min=True)

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        _reject_unsupported(func, "rate_limit", "aio_rate_limit")
        bucket = TokenBucket(calls, period)

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            while True:
                wait = bucket.acquire()
                if wait <= 0:
                    return func(*args, **kwargs)
                if not block:
                    raise RateLimitError(
                        f"{_name_of(func)} exceeded the rate limit: {calls} calls / {period} seconds",
                    )
                _resolve_logger(logger).warning(
                    f"{_name_of(func)} rate limited; waiting {wait:.3f}s",
                )
                time.sleep(wait)

        return wrapper

    return decorator


def aio_rate_limit(
    calls: int,
    period: float,
    *,
    block: bool = True,
    logger: LoggerLike | None = None,
) -> Callable[
    [Callable[P, Awaitable[R]]],
    Callable[P, Coroutine[Any, Any, R]],
]:
    """协程限流装饰器，语义与 rate_limit 相同（等待时让出事件循环）.

    设计逻辑：与 `rate_limit` 共享同一套进程内配额语义，
    桶状态用 `threading.Lock` 保护且临界区不含 await，
    因此不存在跨事件循环绑定问题，同步与异步代码可安全共用同一个桶实现.
    等待使用 `asyncio.sleep`，不会阻塞事件循环中的其他任务.

    Args:
        calls (int): 每个 period 内允许的调用次数，必须 >= 1.
        period (float): 时间窗口秒数，必须 > 0.
        block (bool): True 表示等待到可执行为止，False 表示超过配额
            时直接抛 RateLimitError，默认 True.
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；返回原协程结果或抛出限流异常.

    Raises:
        RateLimitError: block=False 且超过配额时.
        TypeError: 被装饰对象不是协程函数时报错.
        ValueError: calls 不是正整数，或 period 不是有限正数.

    Note:
        配额按进程、按被装饰函数独立；跨进程共享需要分布式限流.
    """
    require_int(calls, "aio_rate_limit calls", minimum=1)
    require_number(period, "aio_rate_limit period", minimum=0, exclusive_min=True)

    def decorator(
        func: Callable[P, Awaitable[R]],
    ) -> Callable[P, Coroutine[Any, Any, R]]:
        if not is_await_fun(func):
            raise TypeError(f"aio_rate_limit can only decorate coroutine functions: {func!r}")

        bucket = TokenBucket(calls, period)

        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            while True:
                wait = bucket.acquire()
                if wait <= 0:
                    return await func(*args, **kwargs)
                if not block:
                    raise RateLimitError(
                        f"{_name_of(func)} exceeded the rate limit: {calls} calls / {period} seconds",
                    )
                _resolve_logger(logger).warning(
                    f"{_name_of(func)} rate limited; waiting {wait:.3f}s",
                )
                await asyncio.sleep(wait)

        return wrapper

    return decorator
