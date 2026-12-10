#!/usr/bin/python3

# @Author : 0xfe
# @File   : validation.py
# @Time   : 2026/12/05

"""配置与调用参数的类型 / 范围校验.

校验函数只依赖标准库，失败时抛 `ValidationError`（`ValueError` 子类）.
客户端层把同一套规则包装成 `ClientConfigError`，保持既有异常语义.
依赖方向：`infra`、`wraps` 与 `client` 均可复用；
本模块不导入任何 omniutils 模块，避免校验层反向依赖业务层.
取舍：校验在参数进入系统时立即失败，错误消息带字段位置，
避免错误值延迟到 I/O 或驱动层才以难懂的方式暴露.
"""

from __future__ import annotations

import math
from typing import Any

# ASCII 控制字符（0x00-0x1F）、DEL（0x7F）与 C1 控制字符（0x80-0x9F）：
# 会污染日志行，也可能被嵌进 URL / 头字段（U+0085 会被当作换行，U+009B 是 8 位 CSI）.
# 另拒绝不可见的 Unicode 格式化/分隔字符：双向控制（U+202A-202E、U+2066-2069、
# U+200E/200F、U+061C）可以伪造日志显示顺序，零宽字符（U+200B、U+FEFF）、
# 软连字符（U+00AD）与行/段分隔符（U+2028/2029）同样会隐藏配置值或伪造日志行.
_FORBIDDEN_CONTROL_CODES = frozenset(
    {
        *range(32),
        127,
        *range(0x80, 0xA0),
        0x00AD,
        0x061C,
        0x180E,
        *range(0x200B, 0x2010),
        0x2028,
        0x2029,
        *range(0x202A, 0x202F),
        *range(0x2060, 0x2065),
        *range(0x2066, 0x2070),
        0xFEFF,
        *range(0xFFF9, 0xFFFC),
    }
)


class ValidationError(ValueError):
    """字段校验失败.

    继承 `ValueError`：非法参数值属于调用方错误，调用方可按值错误统一处理.
    消息中带字段位置（`where`），便于配置系统直接指出出错项，
    因此本异常不额外携带结构化字段.
    设计逻辑：校验错误统一为一种类型，调用方可以用一个 `except` 捕获所有字段问题；
    字段位置写进消息，避免为每个配置项定义专用异常.
    """


def require_text(value: Any, where: str, *, allow_empty: bool = False) -> str:
    """校验一个非空字符串字段.

    设计逻辑：配置里的空串与全空白串通常意味着漏填，
    因此默认用 `strip()` 判断“空”；`allow_empty=True` 时只做类型与控制字符检查.
    控制字符与不可见的 Unicode 格式化字符会污染日志行、伪造显示顺序，
    也可能被嵌进 URL / 头字段，配置值里没有合法用途，所以统一拒绝而不做转义.
    返回值是原值而不是 `strip()` 后的结果：校验不改变调用方数据.

    Args:
        value (Any): 待校验的值，必须是 `str`.
        where (str): 报错里的字段位置，如 `RdsMeta.host`.
        allow_empty (bool): 是否允许空串或纯空白串，默认 False.

    Returns:
        str: 原值，未做任何裁剪或转换.

    Raises:
        ValidationError: 不是字符串，或为空，或含控制字符/不可见格式字符.
    """
    if not isinstance(value, str):
        raise ValidationError(f"{where} must be a string; got {type(value).__name__}")
    if not allow_empty and not value.strip():
        raise ValidationError(f"{where} must not be empty")
    # 控制字符会污染日志行，也可能被嵌进 URL / 头字段.
    # 配置值里没有合法用途.
    if any(ord(char) in _FORBIDDEN_CONTROL_CODES for char in value):
        raise ValidationError(f"{where} must not contain control characters")
    return value


def require_int(
    value: Any,
    where: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    """校验一个整数字段.

    设计逻辑：`bool` 是 `int` 的子类，但配置里的 `True` 不是合法整数，
    因此单独排除，避免 `1` / `True` 混用.
    边界为闭区间，`minimum` / `maximum` 为 None 表示该侧不限制；
    类型检查先于范围检查，错误消息能明确区分“类型不对”和“越界”.

    Args:
        value (Any): 待校验的值，必须是 `int` 且不是 `bool`.
        where (str): 报错里的字段位置.
        minimum (int | None): 允许的最小值（含），默认 None 表示不限制.
        maximum (int | None): 允许的最大值（含），默认 None 表示不限制.

    Returns:
        int: 原值.

    Raises:
        ValidationError: 不是整数或越界.
    """
    # bool 是 int 的子类，但配置里的 `True` 不是合法整数.
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError(f"{where} must be an integer; got {type(value).__name__}")
    if minimum is not None and value < minimum:
        raise ValidationError(f"{where} must be >= {minimum}; got {value}")
    if maximum is not None and value > maximum:
        raise ValidationError(f"{where} must be <= {maximum}; got {value}")
    return value


def require_number(
    value: Any,
    where: str,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
    exclusive_min: bool = False,
) -> float:
    """校验一个数值字段.

    设计逻辑：`nan` / `inf` 会绕过区间比较，让 `value < 0` 为假、上限形同虚设，
    错误会延迟到 `time.sleep` / `int()` / 驱动连接参数处才暴露，
    因此在入口统一要求有限值.
    `exclusive_min` 只影响下界，适用于“必须大于 0”的超时/间隔参数；
    上界始终包含边界值，保持另一侧语义简单.
    返回值转成 `float`：`int` 与 `float` 在后续计算中统一按浮点处理.

    Args:
        value (Any): 待校验的值，必须是 `int` 或 `float` 且不是 `bool`.
        where (str): 报错里的字段位置.
        minimum (float | None): 允许的最小值，默认 None 表示不限制.
        maximum (float | None): 允许的最大值（含），默认 None 表示不限制.
        exclusive_min (bool): True 表示最小值本身不允许取到，默认 False.

    Returns:
        float: 原值的浮点形式.

    Raises:
        ValidationError: 不是数值、非有限值或越界.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValidationError(f"{where} must be a number; got {type(value).__name__}")
    number = float(value)
    # `nan` / `inf` 会绕过区间比较：`nan` 让 `value < 0` 为假，`inf` 让上限形同虚设.
    # 错误延迟到 `time.sleep` / `int()` / 驱动连接参数处才暴露，定位成本高.
    if not math.isfinite(number):
        raise ValidationError(f"{where} must be a finite number; got {value!r}")
    if minimum is not None:
        if exclusive_min and number <= minimum:
            raise ValidationError(f"{where} must be > {minimum}; got {value}")
        if not exclusive_min and number < minimum:
            raise ValidationError(f"{where} must be >= {minimum}; got {value}")
    if maximum is not None and number > maximum:
        raise ValidationError(f"{where} must be <= {maximum}; got {value}")
    return number


def require_bool(value: Any, where: str) -> bool:
    """校验一个布尔字段.

    设计逻辑：不做真值转换，`0` / `1` / `"true"` 一律拒绝；
    隐式转换会让配置里的字符串 `"false"` 被当成 True，
    这类错误在开关类参数上难以发现.
    需要宽松解析时应在调用方显式转换，再把结果交给本函数.

    Args:
        value (Any): 待校验的值，必须是 `bool`.
        where (str): 报错里的字段位置.

    Returns:
        bool: 原值.

    Raises:
        ValidationError: 不是布尔值.
    """
    if not isinstance(value, bool):
        raise ValidationError(f"{where} must be a bool; got {type(value).__name__}")
    return value


__all__ = (
    "ValidationError",
    "require_bool",
    "require_int",
    "require_number",
    "require_text",
)
