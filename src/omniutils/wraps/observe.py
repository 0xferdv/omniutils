#!/usr/bin/python3

# @Author : 0xfe
# @File   : observe.py
# @Time   : 2026/12/05

"""wraps 子包：异常捕获、耗时记录、废弃提示与类装饰器单例.

依赖方向：observe -> utils / wraps._shared；本模块不导入 infra 或 client.
关键取舍：同步装饰器拒绝协程与生成器函数，避免“调用成功但函数体未执行”的假象；
耗时统计使用 finally，异常路径同样留下日志.
"""

from __future__ import annotations

import functools
import time
import warnings
from collections.abc import Awaitable, Callable, Coroutine
from threading import Lock
from typing import Any, cast

from omniutils.utils.callables import is_await_fun
from omniutils.utils.protocols import LoggerLike
from omniutils.wraps._shared import (
    _MISSING,
    P,
    R,
    T,
    _deprecation_message,
    _format_elapsed,
    _format_exception,
    _reject_unsupported,
    _resolve_logger,
)


def catcher(
    logger: LoggerLike | None = None,
    *,
    default: Any = _MISSING,
    default_factory: Callable[[], Any] | None = None,
    reraise: bool = False,
) -> Callable[[Callable[P, R]], Callable[P, R | None]]:
    """常规异常捕获装饰器：捕获异常并记录，避免单个调用点的异常向上传播.

    默认捕获后记录日志并返回 None；
    需要兜底返回值时传 `default`，需要在记录后继续抛出时传 `reraise=True`.
    设计逻辑：只捕获 `Exception`，不捕获 `KeyboardInterrupt` / `SystemExit`，
    避免把进程终止信号吞掉.
    `default` 按引用返回，适合不可变对象；可变兜底值必须用 `default_factory`，
    否则多次失败会共享同一个对象.

    Args:
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.
        default (Any): 异常时的返回值，默认内部哨兵表示返回 None.
            该对象按引用原样返回，多次失败会共享同一个可变对象.
        default_factory (Callable[[], Any] | None): 每次异常时调用并返回其结果，
            适合 `dict` / `list` 等可变默认值；与 `default` 不能同时提供.
        reraise (bool): 记录后是否重新抛出异常，默认 False.

    Returns:
        Callable: 装饰器；被装饰函数异常时返回兜底值或继续抛出.

    Raises:
        TypeError: `default_factory` 不可调用，或与 `default` 同时提供时.
        TypeError: 被装饰对象是协程或生成器函数时.
        Exception: `reraise=True` 时原样重新抛出被捕获的异常.

    Example:
        ```
        @catcher(default_factory=dict)
        def load_config() -> dict:
            ...
        ```
    """
    if default_factory is not None and not callable(default_factory):
        raise TypeError(f"default_factory must be callable; got {type(default_factory).__name__}")
    if default_factory is not None and default is not _MISSING:
        raise TypeError("catcher cannot take both default and default_factory")

    def decorator(func: Callable[P, R]) -> Callable[P, R | None]:
        _reject_unsupported(func, "catcher", "aio_catcher")

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R | None:
            try:
                return func(*args, **kwargs)
            except Exception as err:
                _resolve_logger(logger).error(_format_exception(func, err))
                if reraise:
                    raise
                if default_factory is not None:
                    return cast("R | None", default_factory())
                return cast("R | None", None if default is _MISSING else default)

        return wrapper

    return decorator


def aio_catcher(
    logger: LoggerLike | None = None,
    *,
    default: Any = _MISSING,
    default_factory: Callable[[], Any] | None = None,
    reraise: bool = False,
) -> Callable[
    [Callable[P, Awaitable[R]]],
    Callable[P, Coroutine[Any, Any, R | None]],
]:
    """协程异常捕获装饰器，语义与 catcher 相同.

    设计逻辑：在装饰期用 `is_await_fun` 校验可调用对象，
    避免把同步函数误包成协程包装器；捕获发生在 `await` 之后，
    因此协程体内的异常也能进入兜底分支.
    兜底值的引用语义与 `catcher` 一致，可变对象同样需要 `default_factory`.

    Args:
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.
        default (Any): 异常时的返回值，默认内部哨兵表示返回 None.
            该对象按引用原样返回，多次失败会共享同一个可变对象.
        default_factory (Callable[[], Any] | None): 每次异常时调用并返回其结果，
            与 `default` 不能同时提供.
        reraise (bool): 记录后是否重新抛出异常，默认 False.

    Returns:
        Callable: 装饰器；被包装协程异常时返回兜底值或继续抛出.

    Raises:
        TypeError: 被装饰对象不是协程函数时，在装饰期报错，不延迟到调用期.
        TypeError: `default_factory` 不可调用，或与 `default` 同时提供时.
        Exception: `reraise=True` 时原样重新抛出被捕获的异常.
    """
    if default_factory is not None and not callable(default_factory):
        raise TypeError(f"default_factory must be callable; got {type(default_factory).__name__}")
    if default_factory is not None and default is not _MISSING:
        raise TypeError("aio_catcher cannot take both default and default_factory")

    def decorator(
        func: Callable[P, Awaitable[R]],
    ) -> Callable[P, Coroutine[Any, Any, R | None]]:
        if not is_await_fun(func):
            raise TypeError(f"aio_catcher can only decorate coroutine functions: {func!r}")

        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R | None:
            try:
                return await func(*args, **kwargs)
            except Exception as err:
                _resolve_logger(logger).error(_format_exception(func, err))
                if reraise:
                    raise
                if default_factory is not None:
                    return cast("R | None", default_factory())
                return cast("R | None", None if default is _MISSING else default)

        return wrapper

    return decorator


def runtime(
    logger: LoggerLike | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """常规耗时统计装饰器.

    使用单调时钟 time.perf_counter()，并在 finally 中记录，
    因此异常路径同样会留下耗时日志.
    设计逻辑：从调用前开始计时，到函数返回或抛出为止；
    `finally` 保证日志不会被提前返回或异常跳过.
    日志写入失败时的行为由日志器决定，本装饰器不吞业务异常.

    Args:
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；不改变原函数的返回值与异常.

    Raises:
        TypeError: 被装饰对象是协程或生成器函数时.
        Exception: 原函数的异常原样传播，耗时日志仍在 finally 中记录.
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        _reject_unsupported(func, "runtime", "aio_runtime")

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            start = time.perf_counter()
            try:
                return func(*args, **kwargs)
            finally:
                _resolve_logger(logger).info(
                    _format_elapsed(func, time.perf_counter() - start),
                )

        return wrapper

    return decorator


def aio_runtime(
    logger: LoggerLike | None = None,
) -> Callable[
    [Callable[P, Awaitable[R]]],
    Callable[P, Coroutine[Any, Any, R]],
]:
    """协程耗时统计装饰器，语义与 runtime 相同（包含 await 的真实耗时）.

    设计逻辑：计时覆盖整个 `await` 周期，
    因此等待 I/O 或调度器让出的时间都会计入，适合观察真实端到端延迟.
    若只关心 CPU 时间，应使用同步 `runtime` 或 profiler，而不是本装饰器.
    包装器保持协程函数形态，可与其他异步装饰器叠加.

    Args:
        logger (LoggerLike | None): 日志器，不传则用本模块 logger.

    Returns:
        Callable: 装饰器；不改变原协程的返回值与异常.

    Raises:
        TypeError: 被装饰对象不是协程函数时报错.
        Exception: 原协程的异常原样传播，耗时日志仍在 finally 中记录.
    """

    def decorator(
        func: Callable[P, Awaitable[R]],
    ) -> Callable[P, Coroutine[Any, Any, R]]:
        if not is_await_fun(func):
            raise TypeError(f"aio_runtime can only decorate coroutine functions: {func!r}")

        @functools.wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            start = time.perf_counter()
            try:
                return await func(*args, **kwargs)
            finally:
                _resolve_logger(logger).info(
                    _format_elapsed(func, time.perf_counter() - start),
                )

        return wrapper

    return decorator


def deprecated(
    reason: str | None = None,
    *,
    replacement: str | None = None,
    version: str | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """标记函数已废弃：每次调用发出 DeprecationWarning.

    同步函数与协程函数都适用，协程函数仍会被包装成协程包装器，
    因此 iscoroutinefunction 判定不变，可以与 aio_runtime / aio_retry 等叠加.
    设计逻辑：告警在调用时而不是导入时发出，调用方真正使用旧接口时才会看到；
    `stacklevel=2` 让警告指向调用点而不是装饰器内部.
    只发出警告、不改变调用行为，给调用方迁移窗口.

    Args:
        reason (str | None): 废弃原因，默认 None 表示不附加原因.
        replacement (str | None): 替代实现的名字，会拼进告警文本，默认 None.
        version (str | None): 计划移除的版本号，默认 None 表示不承诺版本.

    Returns:
        Callable: 装饰器；保留原函数的签名与返回值.

    Raises:
        Exception: 原函数的异常原样传播，废弃告警不会改变异常类型.

    Example:
        ```
        @deprecated("接口已下线", replacement="fetch_v2", version="0.3.0")
        def fetch() -> None:
            ...
        ```
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        message = _deprecation_message(func, reason, replacement, version)

        if is_await_fun(func):

            @functools.wraps(func)
            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
                warnings.warn(message, DeprecationWarning, stacklevel=2)
                return await cast("Awaitable[Any]", func(*args, **kwargs))

            return cast("Callable[P, R]", async_wrapper)

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            warnings.warn(message, DeprecationWarning, stacklevel=2)
            return func(*args, **kwargs)

        return wrapper

    return decorator


def singleton[T](cls: type[T]) -> Callable[..., T]:
    """[已废弃] 类装饰器形式的单例.

    类装饰器形式会让 isinstance / 继承失效，因此标记为废弃，
    推荐改用 `omniutils.singleton.SingletonMeta`（或继承 `Singleton`）.
    设计逻辑：返回的工厂函数用双重检查加锁惰性构造实例，
    第一次调用时创建，之后直接返回缓存；参数只在首次构造时生效.
    装饰后名字指向工厂函数而不是类，`isinstance`、`issubclass` 与继承都会失效，
    因此只保留给旧代码，不要在新代码中使用.
    每次调用还会发出 DeprecationWarning，提示尽早迁移.

    Args:
        cls (type): 被装饰的类，必须可由 `functools.wraps` 包装.

    Returns:
        Callable: 返回单例实例的工厂函数；首次调用后缓存实例.

    Raises:
        Exception: 首次构造时 `cls(...)` 抛出的异常会原样传播，实例不会缓存.
    """
    warnings.warn(
        "wraps.singleton is deprecated; use omniutils.singleton.SingletonMeta instead",
        DeprecationWarning,
        stacklevel=2,
    )
    lock = Lock()
    instances: dict[type, Any] = {}

    @functools.wraps(cls, updated=())
    def get_instance(*args: Any, **kwargs: Any) -> T:
        instance = instances.get(cls, _MISSING)
        if instance is _MISSING:
            with lock:
                instance = instances.get(cls, _MISSING)
                if instance is _MISSING:
                    instance = cls(*args, **kwargs)
                    instances[cls] = instance
        return cast("T", instance)

    return get_instance
