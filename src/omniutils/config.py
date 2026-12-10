#!/usr/bin/python3

# @Author : 0xfe
# @File   : config.py
# @Time   : 2026/12/05

"""基于 dataclass 的配置加载：TOML 打底，环境变量覆盖.

只依赖标准库（`tomllib`、`dataclasses`），不引入 pydantic 等第三方模型库.
优先级固定为“dataclass 默认值 < TOML 文件 < 环境变量”，高优先级来源覆盖低优先级.
绑定范围只限 dataclass 已声明的字段：TOML 未知键直接报错，
带前缀的环境变量出现未知字段同样报错，避免拼写错误被静默忽略.
设计取舍：本模块不接管业务校验，字段级不变量仍放在 dataclass 的
`__post_init__`；这里只负责来源合并与简单类型转换，失败统一抛 `ConfigError`.
"""

from __future__ import annotations

import dataclasses
import math
import os
import tomllib
import types
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import MISSING
from pathlib import Path
from typing import Any, Self, Union, cast, get_args, get_origin, get_type_hints

_TRUE_TOKENS = frozenset({"1", "true", "yes", "on"})
_FALSE_TOKENS = frozenset({"0", "false", "no", "off"})


class ConfigError(ValueError):
    """配置加载失败.

    继承 `ValueError`：配置错误属于调用方输入问题，启动期可按值错误统一处理.
    错误消息只描述字段与期望类型，不包含原始值，避免密钥或凭据进入日志.
    设计逻辑：一个异常类型覆盖文件读取、TOML 解析、类型转换与合并冲突，
    调用方无需逐个识别内部失败点.
    """


def mask_secret(value: str | None) -> str:
    """把密钥替换成固定占位符，绝不返回原值或长度.

    Args:
        value (str | None): 原始密钥；`None` 与空串视为未配置.

    Returns:
        str: 非空密钥返回 `***`，未配置返回空串.

    设计逻辑：不保留前缀、后缀或长度，避免通过脱敏摘要反推密钥特征；
    需要排查“是否配置”时，用空串与非空串即可区分.
    """
    if value is None or value == "":
        return ""
    return "***"


class ConfigBase:
    """配置 dataclass 的加载基类.

    子类按普通 dataclass 声明字段与默认值，通过 `load_config()` 从外部来源构造.
    本类不定义字段，也不改变子类的 frozen / slots 等设置；
    字段校验与跨字段约束继续放在子类的 `__post_init__`.

    设计逻辑：把“来源合并 + 类型转换”与“业务校验”分层，
    基类只关心外部输入能否安全地转换为目标类型，子类只关心语义是否合法.
    """

    @classmethod
    def load_config(
        cls,
        *,
        env_prefix: str = "",
        toml_path: str | os.PathLike[str] | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> Self:
        """从 TOML 与环境变量构造配置.

        Args:
            env_prefix (str, optional): 环境变量前缀，默认空串.
                非空时只读取以该前缀开头的变量，且去掉前缀后必须等于
                某字段名的大写形式；出现未知字段会报错.
                空前缀且未显式传入 `environ` 时完全忽略进程环境，
                避免 `PATH` / `USERNAME` / `TEMP` 等系统变量静默覆盖同名字段；
                空前缀传入 `environ` 时只匹配“字段名大写形式”完全相同的变量，
                其余变量忽略（便于测试与自定义来源）.
            toml_path (str | os.PathLike[str] | None, optional):
                TOML 文件路径；None 表示不读取文件. 文件必须存在且可解析.
            environ (Mapping[str, str] | None, optional):
                环境变量映射；None 时读取 `os.environ`（仅当 `env_prefix` 非空）.
                显式传入便于测试，不修改进程环境.

        Returns:
            Self: 合并并转换后的配置实例.

        Raises:
            ConfigError: 类不是 dataclass、文件缺失或无法解析、
                TOML 存在未知键、环境变量未知字段、类型转换失败或缺少必填字段.

        设计逻辑：TOML 的值先按字段注解校验，环境变量再按同一套规则做文本转换；
        合并完成后再检查必填字段，错误消息能指出是哪个来源缺少了哪一项.
        TOML 只绑定顶层键，不支持嵌套表，避免与字段名空间产生歧义.
        """
        config_type = cast("type[Any]", cls)
        if not dataclasses.is_dataclass(config_type):
            raise ConfigError(f"{config_type.__name__} must be a dataclass to use load_config")
        fields = {field.name: field for field in dataclasses.fields(config_type)}
        hints = _resolve_hints(config_type)
        merged: dict[str, Any] = {}

        if toml_path is not None:
            path = Path(toml_path)
            toml_data = _read_toml(path)
            unknown = sorted(set(toml_data) - set(fields))
            if unknown:
                allowed = ", ".join(sorted(fields))
                raise ConfigError(f"{path} has unknown keys: {', '.join(unknown)}; allowed keys: {allowed}")
            for name, value in toml_data.items():
                hint = hints.get(name, Any)
                merged[name] = _validate_toml_value(value, hint, name)

        source: Mapping[str, str] = {}
        if environ is not None or env_prefix:
            # 空前缀 + 进程环境是一组危险默认：字段名如 `path` / `username` / `temp`
            # 会与系统变量碰撞，启动失败或静默读到错误值.
            # 只有调用方显式给出前缀或映射时才认为它想要环境覆盖.
            source = os.environ if environ is None else environ
        merged.update(_read_environment(source, env_prefix, fields, hints))

        missing = [
            name
            for name, field in fields.items()
            if field.default is MISSING and field.default_factory is MISSING and name not in merged
        ]
        if missing:
            raise ConfigError(f"missing required config fields: {', '.join(sorted(missing))}")

        try:
            instance = config_type(**merged)
        except (TypeError, ValueError) as err:
            # 用户校验器可能把密钥拼进异常；只保留异常类型，且在 except 外抛出新异常，
            # 避免 __context__ 继续引用含敏感明文的原异常.
            error_type = type(err).__name__
        else:
            return cast("Self", instance)
        raise ConfigError(
            f"invalid configuration for {config_type.__name__} ({error_type}); "
            "details suppressed to avoid exposing secret values",
        ) from None


def load_config[T: ConfigBase](
    config_type: type[T],
    *,
    env_prefix: str = "",
    toml_path: str | os.PathLike[str] | None = None,
    environ: Mapping[str, str] | None = None,
) -> T:
    """从 TOML 与环境变量构造任意 `ConfigBase` 子类.

    Args:
        config_type (type[T]): 目标 dataclass 类型，必须继承 `ConfigBase`.
        env_prefix (str, optional): 环境变量前缀，语义同 `ConfigBase.load_config`.
        toml_path (str | os.PathLike[str] | None, optional): TOML 文件路径.
        environ (Mapping[str, str] | None, optional): 环境变量映射.

    Returns:
        T: 合并并转换后的配置实例.

    Raises:
        ConfigError: 目标不是 dataclass，或任一来源的内容不合法.

    设计逻辑：提供模块级入口，便于把配置类型作为参数动态传入；
    实际逻辑仍在 `ConfigBase.load_config()`，两种调用方式行为完全一致.
    """
    return config_type.load_config(
        env_prefix=env_prefix,
        toml_path=toml_path,
        environ=environ,
    )


def _resolve_hints(config_type: type[Any]) -> dict[str, Any]:
    """解析 dataclass 字段注解，兼容 `from __future__ import annotations`.

    Args:
        config_type (type[Any]): 目标 dataclass 类型.

    Returns:
        dict[str, Any]: 字段名到已解析注解的映射.

    Raises:
        ConfigError: 注解包含无法解析的前向引用或非法类型表达式.

    设计逻辑：`dataclass` 只保存注解文本，`get_type_hints()` 才把它还原成类型；
    解析失败通常意味着用户漏导入类型，在入口直接报错比逐个字段猜测更清晰.
    """
    try:
        return get_type_hints(config_type)
    except (NameError, TypeError) as err:
        raise ConfigError(f"cannot resolve type hints for {config_type.__name__}: {err}") from err


def _read_toml(path: Path) -> dict[str, Any]:
    """读取并解析 TOML 文件.

    Args:
        path (Path): TOML 文件路径.

    Returns:
        dict[str, Any]: 顶层键值映射.

    Raises:
        ConfigError: 文件无法读取或 TOML 语法错误.

    设计逻辑：读取失败与语法错误都转换为 `ConfigError`，并保留原始异常链；
    文件内容按 UTF-8 解码，与 TOML 规范的字符串编码一致.
    """
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as err:
        raise ConfigError(f"cannot read config file {path}: {err}") from err
    try:
        return tomllib.loads(text)
    except tomllib.TOMLDecodeError as err:
        raise ConfigError(f"invalid TOML in {path}: {err}") from err


def _read_environment(
    environ: Mapping[str, str],
    prefix: str,
    fields: Mapping[str, dataclasses.Field[Any]],
    hints: Mapping[str, Any],
) -> dict[str, Any]:
    """按前缀读取环境变量并转换为字段类型.

    Args:
        environ (Mapping[str, str]): 环境变量来源.
        prefix (str): 变量名前缀；空串表示只匹配字段名大写形式.
        fields (Mapping[str, dataclasses.Field[Any]]): 允许绑定的字段.
        hints (Mapping[str, Any]): 字段注解.

    Returns:
        dict[str, Any]: 字段名到转换后值的映射.

    Raises:
        ConfigError: 前缀后出现未知字段，或文本无法转换为字段类型.

    设计逻辑：非空前缀下，前缀后出现未知字段视为配置错误，便于发现拼写问题；
    空前缀下无法区分“本应用的变量”和“系统变量”，因此只接受精确匹配，
    其余变量一律忽略，否则任何进程环境都无法通过加载.
    调用方未显式传入映射时，空前缀不会读取进程环境（见 `load_config`），
    这里收到的空映射就是“无环境覆盖”.
    """
    values: dict[str, Any] = {}
    canonical = {name.upper(): name for name in fields}
    for key, raw in environ.items():
        if prefix:
            if not key.startswith(prefix):
                continue
            suffix = key[len(prefix) :]
            name = canonical.get(suffix)
            if name is None:
                allowed = ", ".join(sorted(canonical))
                raise ConfigError(f"unknown environment variable {key}; expected one of: {allowed}")
        else:
            name = canonical.get(key)
            if name is None:
                continue
        values[name] = _parse_environment_value(raw, hints.get(name, Any), name)
    return values


def _unwrap_optional(hint: Any) -> tuple[Any, bool]:
    """去掉 `Optional[...]` / `T | None` 的 None 分支.

    Args:
        hint (Any): 字段注解.

    Returns:
        tuple[Any, bool]: 内层类型，以及原注解是否允许 None.

    设计逻辑：环境变量永远是文本，无法表达 None；这里只解开唯一内层类型，
    让 `str | None` 这类字段仍可按 `str` 规则解析.
    多类型联合或复杂注解保持原样，交由调用方判断.
    """
    origin = get_origin(hint)
    if origin is Union or origin is types.UnionType:
        args = get_args(hint)
        non_none = tuple(arg for arg in args if arg is not type(None))
        if len(non_none) == 1 and len(non_none) < len(args):
            return non_none[0], True
    return hint, False


def _validate_toml_value(value: Any, hint: Any, where: str) -> Any:
    """校验 TOML 值的类型，必要时把 int 统一为 float.

    Args:
        value (Any): `tomllib` 解析出的值.
        hint (Any): 字段注解.
        where (str): 报错里的字段名.

    Returns:
        Any: 校验后的值.

    Raises:
        ConfigError: 类型不匹配、非有限浮点或不允许 None.

    设计逻辑：TOML 已自带类型，不需要像环境变量那样从文本解析；
    对支持的类型做严格匹配，对复杂注解（如 list/dict）保留原值，
    由 dataclass 构造器或 `__post_init__` 决定是否接受.
    """
    inner, optional = _unwrap_optional(hint)
    if value is None:
        if optional:
            return None
        raise ConfigError(f"{where} must not be None")
    if inner is str:
        if not isinstance(value, str):
            raise ConfigError(f"{where} must be a string; got {type(value).__name__}")
        return value
    if inner is bool:
        if not isinstance(value, bool):
            raise ConfigError(f"{where} must be a bool; got {type(value).__name__}")
        return value
    if inner is int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ConfigError(f"{where} must be an integer; got {type(value).__name__}")
        return value
    if inner is float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ConfigError(f"{where} must be a number; got {type(value).__name__}")
        try:
            number = float(value)
        except OverflowError:
            # 超大整数转换 finite 检查前就会溢出，统一归为配置错误.
            raise ConfigError(f"{where} must be a finite number") from None
        if not math.isfinite(number):
            raise ConfigError(f"{where} must be a finite number")
        return number
    if isinstance(inner, type) and not isinstance(value, inner):
        raise ConfigError(f"{where} must be {inner.__name__}; got {type(value).__name__}")
    return value


def _parse_environment_value(text: str, hint: Any, where: str) -> Any:
    """把环境变量文本转换为字段类型.

    Args:
        text (str): 原始环境变量值.
        hint (Any): 字段注解.
        where (str): 报错里的字段名.

    Returns:
        Any: 转换后的值.

    Raises:
        ConfigError: 文本无法转换，或字段类型不在支持的标量集合内.

    设计逻辑：布尔值接受常见的 true/false、1/0、yes/no、on/off，
    大小写与首尾空白不敏感；其余文本不做裁剪，保持调用方原样.
    错误消息不带原始值，避免密钥通过异常文本泄漏.
    """
    inner, _ = _unwrap_optional(hint)
    if inner is str:
        return text
    if inner is bool:
        token = text.strip().lower()
        if token in _TRUE_TOKENS:
            return True
        if token in _FALSE_TOKENS:
            return False
        raise ConfigError(f"{where} must be a boolean; accepted values: true/false, 1/0, yes/no, on/off")
    if inner is int:
        with suppress(ValueError):
            return int(text, 10)
        # 在抑制块外抛出新异常，防止 __context__ 保留带原始输入的错误.
        raise ConfigError(f"{where} must be an integer") from None
    if inner is float:
        try:
            number = float(text)
        except ValueError:
            # 与 int 分支一致：在转换失败处直接给出 ConfigError，不保留原始输入链.
            raise ConfigError(f"{where} must be a number") from None
        if not math.isfinite(number):
            raise ConfigError(f"{where} must be a finite number")
        return number
    raise ConfigError(f"{where} has unsupported type for an environment override; use str, int, float or bool")


__all__ = ("ConfigBase", "ConfigError", "load_config", "mask_secret")
