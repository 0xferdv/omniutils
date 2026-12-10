#!/usr/bin/python3

# @Author : 0xfe
# @File   : _shared.py
# @Time   : 2026/12/05

"""wraps 子包的共享类型、哨兵与格式化助手.

依赖方向：本模块依赖 `omniutils.utils`，被 cache / observe / resilience 共用；
内部函数不以 `_` 之外的名字导出，避免把实现细节变成公共 API.
关键取舍：错误消息统一拼成单个字符串，兼容只接受单参数的日志器；
参数校验尽量在装饰期完成，运行期只做重试/休眠等必要工作.
"""

from __future__ import annotations

import logging
import random
import traceback
from typing import Any, Final, ParamSpec, TypeVar, cast

from omniutils.utils.callables import is_await_fun, is_generator_fun
from omniutils.utils.log_safety import escape_log_text
from omniutils.utils.protocols import LoggerLike
from omniutils.utils.validation import require_int, require_number

_LOGGER: Final = logging.getLogger(__name__)

P = ParamSpec("P")
R = TypeVar("R")
T = TypeVar("T")

# 哨兵：区分“尚未构造”与“实例恰为 None / falsy”两种情况.
_MISSING: Final[object] = object()


def _reject_unsupported(func: Any, name: str, alternative: str) -> None:
    """同步装饰器在装饰期拒绝协程与生成器函数.

    这类函数在调用时只返回协程/生成器对象，同步包装器看到的“调用成功”并不代表
    函数体执行；不拒绝会把错误结果或失效的缓存静默交给调用方.
    """
    if is_await_fun(func):
        raise TypeError(f"{name} can only decorate sync functions; use {alternative} for coroutines: {func!r}")
    if is_generator_fun(func):
        raise TypeError(
            f"{name} does not support generator functions: {func!r}; generator bodies do not run until iterated"
        )


def with_meta(meta: type, base_class: type = object) -> type:
    """构建一个以指定元类创建的新类.

    等价于 `class NewBase(base_class, metaclass=meta)`，用于把元类当基类复用.
    设计逻辑：`class` 语句的 `metaclass=` 不能接收变量，
    这里用元类直接调用创建同名类，使调用方可以用表达式组合元类.
    返回的类名固定为 `NewBase`，仅作为中间基类使用，不应依赖其名称.
    不复制 `base_class` 的任何命名空间，继承关系由基类元组表达.

    Args:
        meta (type): 元类，`type` 或其派生类.
        base_class (type): 新类的基类，默认 `object`.

    Returns:
        type: 以 `meta` 为元类、`base_class` 为唯一基类的新类.

    Raises:
        TypeError: `meta` 不是可调用的元类，或创建类时基类/命名空间不合法.

    Example:
        ```
        class Test(with_meta(type, SuperClass)):
            pass
        ```
    """
    return cast("type", meta("NewBase", (base_class,), {}))


def _resolve_logger(logger: LoggerLike | None) -> LoggerLike:
    """取日志器，未显式传入时回落到本模块 logger."""
    return _LOGGER if logger is None else logger


def _name_of(func: Any) -> str:
    """取可读的调用对象标识，兼容函数/方法/可调用对象."""
    return str(getattr(func, "__qualname__", func))


def _format_exception(func: Any, err: BaseException) -> str:
    """拼装异常日志.

    使用单个字符串参数而非 logging 的 %-惰性格式化：
    未知日志器对多参数的处理方式不确定，单参数是最兼容的调用形式.
    异常文本与 traceback 都可能带外部输入（驱动消息、文件名）：
    统一走 `escape_log_text`，把换行、控制字符与 Unicode 格式化字符
    转义成可见形式，避免攻击者伪造日志行或重排显示顺序；
    代价是 traceback 的换行变成字面量 `\\n`，以安全优先.
    """
    return escape_log_text(f"{_name_of(func)} failed: {err}\n{traceback.format_exc()}")


def _format_elapsed(func: Any, elapsed: float) -> str:
    """拼装耗时日志，单位毫秒，保留 3 位小数."""
    return f"{_name_of(func)} took {elapsed * 1000:.3f} ms"


def _format_retry(
    func: Any,
    attempt: int,
    attempts: int,
    wait: float,
    err: BaseException,
) -> str:
    """拼装重试日志.

    异常文本来自外部服务，同样需要转义后再写日志，避免注入换行或控制序列.
    """
    return escape_log_text(f"{_name_of(func)} failed on attempt {attempt}/{attempts} ({err}); retrying in {wait:.3f}s")


def _deprecation_message(
    func: Any,
    reason: str | None,
    replacement: str | None,
    version: str | None,
) -> str:
    """拼装弃用告警文本."""
    parts = [f"{_name_of(func)} is deprecated"]
    if reason:
        parts.append(reason)
    if replacement:
        parts.append(f"use {replacement} instead")
    if version:
        parts.append(f"planned removal in {version}")
    return ", ".join(parts)


def _validate_retry(
    attempts: int,
    delay: float,
    backoff: float,
    max_delay: float | None,
    jitter: float,
) -> None:
    """校验重试参数，让配置错误在装饰期暴露，不延迟到运行期.

    Raises:
        ValueError: 参数不是整数/有限数或超出范围.

    设计逻辑：`NaN` 会让所有区间比较为假，`inf` 会让等待时间溢出到
    `time.sleep()` 或 `asyncio.sleep()`；统一在入口拒绝，而不是等首次重试.
    """
    require_int(attempts, "attempts", minimum=1)
    require_number(delay, "delay", minimum=0)
    require_number(backoff, "backoff", minimum=0)
    if max_delay is not None:
        require_number(max_delay, "max_delay", minimum=0)
    require_number(jitter, "jitter", minimum=0, maximum=1)
    # 大 attempts 配指数退避会让浮点幂溢出；有 max_delay 时上限可以兜底，
    # 没有上限时在装饰期直接报错，避免运行期以 OverflowError 结束.
    if delay > 0 and backoff > 1 and max_delay is None:
        try:
            delay * (backoff ** (attempts - 1))
        except OverflowError:
            raise ValueError(
                "delay/backoff/attempts combination overflows the floating-point range; set max_delay"
            ) from None


def _compute_delay(
    attempt: int,
    delay: float,
    backoff: float,
    max_delay: float | None,
    jitter: float,
) -> float:
    """计算第 attempt 次重试前的等待秒数（attempt 从 1 开始）."""
    try:
        wait = delay * (backoff ** (attempt - 1))
    except OverflowError:
        # 装饰期已拦截会溢出的组合；这里兜底，仍有 max_delay 时按上限等待.
        wait = max_delay if max_delay is not None else 0.0
    if max_delay is not None:
        wait = min(wait, max_delay)
    if jitter:
        wait = random.uniform(wait * (1 - jitter), wait)  # noqa: S311 - 仅用于退避抖动
    return wait
