#!/usr/bin/python3

# @Author : 0xfe
# @File   : helpers.py
# @Time   : 2026/12/05

"""Redis 客户端共享的驱动加载、参数校验与 JSON 编解码.

JSON 编解码使用 `orjson`：它输出 UTF-8 紧凑字节，序列化/反序列化速度明显高于标准库，
且对 `datetime`/`UUID` 等类型有原生支持.
`orjson` 与其他驱动一样按需导入.

职责：集中驱动延迟导入、写入标量校验与 JSON 编解码，供同步与异步客户端共用.
依赖方向：只依赖 `omniutils.client.errors`，不依赖具体客户端，同步与异步实现
都能复用同一套校验与编解码语义.
关键取舍：`redis` / `orjson` 延迟导入，未安装时核心包仍可导入，只有真正使用
对应能力才报 `ClientConfigError`；写入接口只接受标量，复杂对象必须显式走
`set_json()`，避免 `dict` 被驱动静默转成字符串后难以排查.
"""

from __future__ import annotations

from typing import Any

from omniutils.client.errors import (
    ClientConfigError,
    ClientConnectionError,
    ClientOperationError,
    ClientTimeoutError,
)

_FAILURE_ON = (ClientConnectionError, ClientTimeoutError)


def _load_redis() -> Any:
    """延迟导入 `redis` 包.

    设计逻辑：驱动是可选依赖，顶层导入会让未安装环境的整个客户端子包不可用；
    延迟到建连或异常映射时再导入，配置校验与类型定义仍可正常使用.
    返回模块而不是实例，同步与异步实现各自按需构造 `Redis` / `asyncio.Redis`.

    Args:
        无.

    Returns:
        module: `redis` 模块.

    Raises:
        ClientConfigError: 未安装 `redis`.
    """
    try:
        import redis
    except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
        raise ClientConfigError("RdsClient requires redis; install redis>=5") from err
    return redis


def _load_orjson() -> Any:
    """延迟导入 `orjson`.

    设计逻辑：只有使用 `get_json()` / `set_json()` 的调用方才需要 `orjson`；
    延迟导入让只用字符串接口的部署不必安装该依赖，错误也集中在这一处转换.

    Args:
        无.

    Returns:
        module: `orjson` 模块.

    Raises:
        ClientConfigError: 未安装 `orjson`.
    """
    try:
        import orjson
    except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
        raise ClientConfigError("RdsClient JSON helpers require orjson; install orjson>=3.10") from err
    return orjson


def _check_value(value: Any, where: str) -> None:
    """限制可写入的标量类型，避免把 `dict` 静默变成字符串.

    设计逻辑：`redis-py` 会把非字节对象转成字符串，`dict` 会得到不可读的
    `repr`，调用方往往到读取时才发现；这里在写入口直接拒绝，并提示改用
    `set_json()`.
    `bool` 虽然是 `int` 的子类，但 redis-py 8 的编码器对 bool 显式抛
    `DataError`（要求调用方明确用 0/1），因此这里提前拒绝，给出可操作的错误.

    Args:
        value (Any): 待写入的值.
        where (str): 报错里的位置，便于定位是哪个接口的参数.

    Returns:
        无.

    Raises:
        ClientConfigError: 是 bool，或不是 `str`/`bytes`/`int`/`float`.
    """
    if isinstance(value, bool):
        raise ClientConfigError(f"{where} does not accept bool; pass 0 or 1 explicitly")
    if not isinstance(value, (str, bytes, int, float)):
        raise ClientConfigError(
            f"{where} only accepts str/bytes/int/float; got {type(value).__name__}; use set_json() for objects"
        )


def _json_loads(raw: Any, key: Any) -> Any:
    """解析缓存里的 JSON 文本，失败时转成客户端异常.

    设计逻辑：缓存内容可能被其它写入方污染或版本不兼容，`orjson` 抛出的
    类型/值错误统一映射为 `ClientOperationError`，调用方只需捕获客户端异常；
    错误消息带上 `key`，但不展开原文，避免大对象或敏感内容进入日志.

    Args:
        raw (Any): 缓存原文，`orjson.loads()` 支持 `str`/`bytes`.
        key (Any): 缓存 `key`，只用于报错定位.

    Returns:
        Any: 反序列化后的对象.

    Raises:
        ClientOperationError: 原文不是合法 JSON.
        ClientConfigError: 未安装 `orjson`.
    """
    orjson = _load_orjson()
    try:
        return orjson.loads(raw)
    except (TypeError, ValueError) as err:
        raise ClientOperationError(f"Redis cache value {key!r} is not valid JSON: {err}") from err


def _json_dumps(value: Any) -> str:
    """序列化为紧凑 JSON 文本，失败时转成客户端异常.

    设计逻辑：`OPT_NON_STR_KEYS` 保留标准库把 `int`/`float` 键转成字符串的行为，
    避免从 `json.dumps` 迁移后静默改变键类型；输出统一 UTF-8 文本，
    与 `decode_responses=True` 的读取路径保持一致.

    Args:
        value (Any): 待序列化对象.

    Returns:
        str: 紧凑 JSON 文本.

    Raises:
        ClientOperationError: 对象不可 JSON 序列化.
        ClientConfigError: 未安装 `orjson`.
    """
    orjson = _load_orjson()
    try:
        # `OPT_NON_STR_KEYS` 保留标准库把 int/float 键转成字符串的行为，避免静默不兼容.
        encoded: bytes = orjson.dumps(value, option=orjson.OPT_NON_STR_KEYS)
    except (TypeError, ValueError) as err:
        raise ClientOperationError(f"value cannot be serialized to JSON: {err}") from err
    return encoded.decode("utf-8")
