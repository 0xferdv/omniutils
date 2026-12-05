#!/usr/bin/python3

# @Author : 0xfe
# @File   : decorators.py
# @Time   : 2026/12/05

"""`profiling` 上下文管理器与 `profiled` 装饰器.

两者共用 options 的校验与 session 的实现；本模块只负责“如何创建会话”和
“何时把结果交给回调”.
依赖方向：decorators -> options / session / utils，不反向导入.
关键取舍：装饰器在嵌套调用时让位给最外层，避免互调函数触发分析器冲突；
需要严格嵌套检查时使用上下文管理器.
"""

from __future__ import annotations

import functools
import inspect
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, ParamSpec, TypeVar, cast

from omniutils.profiler.options import ProfileResult, _make_options, _replace_name
from omniutils.profiler.session import _ACTIVE, ProfileSession, _log_safe
from omniutils.utils.callables import is_await_fun
from omniutils.utils.protocols import LoggerLike

P = ParamSpec("P")
R = TypeVar("R")


def profiling(
    *,
    output_dir: str | Path = "profiles",
    name: str | None = None,
    dump: bool = True,
    report: bool = False,
    sort_by: str = "cumulative",
    limit: int | None = 30,
    logger: LoggerLike | None = None,
) -> ProfileSession:
    """创建一个分析会话（上下文管理器）.

    设计逻辑：选项在这里一次性校验，返回的会话尚未启动；
    `with` 进入时才启用 cProfile，因此构造失败不会留下活动分析器.
    产物目录只在真正需要写文件时创建，只读报告不会触碰磁盘.

    Args:
        output_dir (str | Path, optional): 产物目录，不存在时递归创建，默认 `profiles`.
        name (str | None, optional): 产物文件名与排障标签，不传时使用 `block`.
        dump (bool, optional): 是否写 `.prof`，默认 True.
        report (bool, optional): 是否同时写 `.txt` 报告，默认 False.
        sort_by (str, optional): 报告排序字段，默认 `cumulative`，支持 `cumtime` 等别名.
        limit (int | None, optional): 报告只保留前 N 条，None 表示全部，默认 30.
        logger (LoggerLike | None, optional): 日志器，不传时使用本模块 logger.

    Returns:
        ProfileSession: 会话对象，用 `with` 包住被分析的代码块.

    Raises:
        TypeError: `output_dir` 不是 str 或 Path，或 `dump` / `report` 不是 bool.
        ValueError: `output_dir` 为空、`name` 为空串、排序字段不认识或 `limit` 非法.

    Example:
        ```
        with profiling(output_dir="profiles", name="review", report=True) as session:
            run_review()
        print(session.result.report_text)
        ```
    """
    return ProfileSession(
        _make_options(
            output_dir=output_dir,
            name=name,
            dump=dump,
            report=report,
            sort_by=sort_by,
            limit=limit,
            logger=logger,
        ),
    )


def profiled(
    *,
    output_dir: str | Path = "profiles",
    name: str | None = None,
    dump: bool = True,
    report: bool = False,
    sort_by: str = "cumulative",
    limit: int | None = 30,
    logger: LoggerLike | None = None,
    on_result: Callable[[ProfileResult], None] | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """分析装饰器，同步函数与协程函数通用.

    协程函数会被包装成协程包装器，`iscoroutinefunction` 的判定不变，
    因此可以与 `aio_runtime` / `aio_retry` 等叠加.
    设计逻辑：装饰期完成所有类型与选项校验，运行期只做“是否嵌套”的轻量判断；
    嵌套时直接调用原函数，让最外层会话统一统计，
    避免同一线程出现多个 cProfile 钩子.
    回调在 finally 中执行，业务返回值与异常都不受回调失败影响.

    Args:
        output_dir (str | Path, optional): 产物目录，默认 `profiles`.
        name (str | None, optional): 产物文件名，不传时使用函数限定名.
        dump (bool, optional): 是否写 `.prof`，默认 True.
        report (bool, optional): 是否同时写 `.txt` 报告，默认 False.
        sort_by (str, optional): 报告排序字段，默认 `cumulative`.
        limit (int | None, optional): 报告条数上限，默认 30，None 表示全部.
        logger (LoggerLike | None, optional): 日志器，不传时使用本模块 logger.
        on_result (Callable[[ProfileResult], None] | None, optional): 每次分析结束后的回调，
            用于在装饰器模式下取结果.
            回调自身抛异常只告警，不影响被装饰函数.

    Returns:
        Callable: 装饰器.

    Raises:
        TypeError: `output_dir` 类型非法、`dump` / `report` 不是 bool、
            `on_result` 不可调用或是协程函数、或修饰的是生成器函数.
        ValueError: 选项取值非法，在装饰期报错，不延迟到首次调用.

    Note:
        装饰器彼此嵌套（含递归）时只有最外层产生结果：
        内层检测到同线程已有分析，会直接执行被装饰函数，由外层统一统计.
        这样 `@profiled` 可以安全地叠在调用链上，不会因为函数互调而抛错.
        需要严格的嵌套检查时使用 `profiling()` 上下文管理器.
        生成器与异步生成器函数会在装饰期被拒绝：
        装饰器只能看到生成器对象的创建，看不到迭代，
        继续接受只会给出误导性的数据.
        每次调用都会产生一份新产物.
        高频函数建议用 `profiling()` 包住循环，或关闭 `dump` 只保留报告与回调.
        被装饰函数若在多线程中并发调用，`on_result` 也会并发执行.
        回调需要自行加锁或只做线程安全操作.
    """
    if on_result is not None:
        if not callable(on_result):
            raise TypeError(f"on_result must be callable; got {type(on_result).__name__}")
        if is_await_fun(on_result):
            raise TypeError("on_result must be a sync callback; schedule async callbacks on the event loop yourself")
    options = _make_options(
        output_dir=output_dir,
        name=name,
        dump=dump,
        report=report,
        sort_by=sort_by,
        limit=limit,
        logger=logger,
    )

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        if inspect.isgeneratorfunction(func) or inspect.isasyncgenfunction(func):
            raise TypeError(
                f"profiled does not support generator functions: {_func_name(func)}; "
                "wrap the consumption loop with profiling()",
            )
        label = name or _func_name(func)
        call_options = _replace_name(options, label)
        if is_await_fun(func):

            @functools.wraps(func)
            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
                async_func = cast("Callable[..., Awaitable[Any]]", func)
                if _nested_active():
                    return await async_func(*args, **kwargs)
                session = ProfileSession(call_options)
                try:
                    with session:
                        return await async_func(*args, **kwargs)
                finally:
                    _notify(session, on_result, call_options.logger)

            return cast("Callable[P, R]", async_wrapper)

        @functools.wraps(func)
        def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
            if _nested_active():
                return func(*args, **kwargs)
            session = ProfileSession(call_options)
            try:
                with session:
                    return func(*args, **kwargs)
            finally:
                _notify(session, on_result, call_options.logger)

        return sync_wrapper

    return decorator


def _func_name(func: Any) -> str:
    """取可读的被分析对象名字（兼容函数、方法与可调用对象）."""
    for attribute in ("__qualname__", "__name__"):
        name = getattr(func, attribute, None)
        if name:
            return str(name)
    return type(func).__qualname__


def _nested_active() -> bool:
    """当前线程是否已有分析在进行（装饰器据此让位给最外层）."""
    return getattr(_ACTIVE, "label", None) is not None


def _notify(
    session: ProfileSession,
    callback: Callable[[ProfileResult], Any] | None,
    logger: LoggerLike,
) -> None:
    """把结果交给回调，回调失败只告警，不影响业务返回值与异常."""
    result = session._peek_result()
    if callback is None or result is None:
        return
    try:
        outcome = callback(result)
        if inspect.isawaitable(outcome):
            # 回调声明为同步却返回了协程：不 await 会触发 RuntimeWarning，主动关闭并提示.
            close = getattr(outcome, "close", None)
            if callable(close):
                close()
            _log_safe(
                logger,
                "warning",
                "on_result returned an awaitable; the coroutine was discarded; use a sync callback instead",
            )
    except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
        _log_safe(logger, "warning", "profiler callback failed (skipped): %s", err)
