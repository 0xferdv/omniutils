#!/usr/bin/python3

# @Author : 0xfe
# @File   : meta.py
# @Time   : 2026/10/23

"""连接配置基类与字段校验.

各客户端的 `XxxMeta` 都是 frozen dataclass，校验放在 `__post_init__` 里，
让配置错误在构造阶段暴露，而不是等到第一次网络调用.
校验规则本身在 `omniutils.utils.validation`，本层只把失败转换为 `ClientConfigError`.

依赖方向：本模块依赖 `errors` 与 `utils.validation`，不依赖任何具体客户端实现.
设计取舍：通用校验集中在一处，客户端侧只负责映射异常类型；
这样新增客户端时不必复制长度、控制字符、范围等规则，也不会出现两套判定标准.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from dataclasses import MISSING, dataclass
from typing import Any, Self, cast

from omniutils.client.errors import ClientConfigError
from omniutils.utils.validation import (
    ValidationError,
)
from omniutils.utils.validation import (
    require_bool as _require_bool,
)
from omniutils.utils.validation import (
    require_int as _require_int,
)
from omniutils.utils.validation import (
    require_number as _require_number,
)
from omniutils.utils.validation import (
    require_text as _require_text,
)


def require_text(value: Any, where: str, *, allow_empty: bool = False) -> str:
    """校验一个非空字符串字段.

    Args:
        value (Any): 待校验的值.
        where (str): 报错里的字段位置，如 `RdsMeta.host`.
        allow_empty (bool, optional): 是否允许空串，默认不允许.

    Returns:
        str: 原值.

    Raises:
        ClientConfigError: 不是字符串，或为空，或含控制字符.

    设计逻辑：客户端侧只关心“失败类型统一”，具体判定交给共享校验层；
    这样其他客户端复用同一规则时，不会因实现漂移而出现行为差异.
    """
    try:
        return _require_text(value, where, allow_empty=allow_empty)
    except ValidationError as err:
        raise ClientConfigError(str(err)) from err


def require_int(
    value: Any,
    where: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    """校验一个整数字段.

    Args:
        value (Any): 待校验的值.
        where (str): 报错里的字段位置.
        minimum (int | None, optional): 允许的最小值.
        maximum (int | None, optional): 允许的最大值.

    Returns:
        int: 原值.

    Raises:
        ClientConfigError: 不是整数或越界.

    设计逻辑：`bool` 在 Python 中是 `int` 子类，这里依赖共享校验层排除 `True/False`；
    端口、连接数等取值范围由调用方传入，避免每个客户端硬编码边界.
    """
    try:
        return _require_int(value, where, minimum=minimum, maximum=maximum)
    except ValidationError as err:
        raise ClientConfigError(str(err)) from err


def require_number(
    value: Any,
    where: str,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
    exclusive_min: bool = False,
) -> float:
    """校验一个数值字段.

    Args:
        value (Any): 待校验的值.
        where (str): 报错里的字段位置.
        minimum (float | None, optional): 允许的最小值.
        maximum (float | None, optional): 允许的最大值.
        exclusive_min (bool, optional): True 表示最小值本身不允许取到.

    Returns:
        float: 原值的浮点形式.

    Raises:
        ClientConfigError: 不是数值、非有限值或越界.

    设计逻辑：超时与退避参数会直接参与定时计算，`NaN`/`inf` 会让等待逻辑失控；
    因此共享校验层统一拒绝非有限值，客户端无需在每个字段上重复判断.
    """
    try:
        return _require_number(
            value,
            where,
            minimum=minimum,
            maximum=maximum,
            exclusive_min=exclusive_min,
        )
    except ValidationError as err:
        raise ClientConfigError(str(err)) from err


def require_bool(value: Any, where: str) -> bool:
    """校验一个布尔字段.

    Args:
        value (Any): 待校验的值.
        where (str): 报错里的字段位置.

    Returns:
        bool: 原值.

    Raises:
        ClientConfigError: 不是布尔值.

    设计逻辑：配置常来自 ini/env，`0/1` 与 `"true"` 的语义容易产生歧义；
    这里只接受真正的 `bool`，让类型问题在构造期暴露，而不是在分支里悄悄走错.
    """
    try:
        return _require_bool(value, where)
    except ValidationError as err:
        raise ClientConfigError(str(err)) from err


@dataclass(frozen=True)
class MetaBase:
    """连接配置基类.

    子类用 dataclass 字段声明配置.
    必填字段不设默认值，`from_mapping()` 会点名缺失的键.
    `describe()` 只输出 `repr=True` 的字段，凭据字段统一 `repr=False`.

    设计逻辑：配置对象保持不可变，既避免运行期被意外修改，也让它可安全地跨线程共享；
    解析、校验、脱敏摘要分三步完成，使“从外部配置构造”与“写日志”共用同一套字段定义.
    """

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any], *, where: str = "config") -> Self:
        """从映射构造配置，严格拒绝未知键与缺失必填键.

        Args:
            data (Mapping[str, Any]): 配置项，调用方负责把 ini/env 的值转成正确类型.
            where (str, optional): 报错里的配置位置，如 `[rds]`，默认 `config`.

        Returns:
            Self: 配置实例.

        Raises:
            ClientConfigError: 含非字符串键、未知键、缺必填键，或构造参数不匹配.

        设计逻辑：未知键直接报错而不是忽略，是为了尽早发现拼写错误或过期配置；
        缺失键在调用构造前单独检测，能给出比 `TypeError` 更可操作的错误消息.
        """
        if not isinstance(data, Mapping):
            raise ClientConfigError(f"{where} must be a mapping; got {type(data).__name__}")
        bad_keys = sorted(repr(key) for key in cast("Mapping[Any, Any]", data) if not isinstance(key, str))
        if bad_keys:
            raise ClientConfigError(f"{where} keys must be strings: {', '.join(bad_keys)}")
        known = {field.name: field for field in dataclasses.fields(cls)}
        unknown = sorted(set(data) - set(known))
        if unknown:
            raise ClientConfigError(
                f"{where} has unknown keys: {', '.join(unknown)}; allowed keys: {', '.join(sorted(known))}"
            )
        missing = [
            name
            for name, field in known.items()
            if field.default is MISSING and field.default_factory is MISSING and name not in data
        ]
        if missing:
            raise ClientConfigError(f"{where} is missing required keys: {', '.join(missing)}")
        try:
            return cls(**dict(data))
        except TypeError as err:
            raise ClientConfigError(f"{where} has invalid arguments: {err}") from err

    def describe(self) -> str:
        """返回可写进日志的配置摘要.
        `repr=False` 的字段不会出现.

        Returns:
            str: 逐项 `name=value` 的摘要.

        设计逻辑：凭据字段在 dataclass 定义处标记 `repr=False`，摘要逻辑只读该标志；
        这样新增配置项时无需记得同时维护脱敏清单，降低口令泄漏进日志的概率.
        """
        parts = []
        for field in dataclasses.fields(self):
            if not field.repr:
                continue
            parts.append(f"{field.name}={getattr(self, field.name)!r}")
        return "，".join(parts)


__all__ = (
    "MetaBase",
    "require_bool",
    "require_int",
    "require_number",
    "require_text",
)
