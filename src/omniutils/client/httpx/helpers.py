#!/usr/bin/python3

# @Author : 0xfe
# @File   : helpers.py
# @Time   : 2026/12/05

"""HTTP 客户端共享的驱动加载、URL 脱敏与状态码/重试助手.

职责：集中同步与异步客户端共用的常量、驱动加载和纯函数，避免两端各写一份
导致语义漂移.
依赖方向：只依赖 `omniutils.client.errors` 与 `omniutils.utils.log_safety`，
不反向依赖 `shared` / `client` / `aio`，因此任一端都能单独复用.
关键取舍：`httpx` 延迟导入，未安装依赖时核心包仍可导入，只有真正建连才报错；
所有进入日志或异常的 URL 先脱敏，避免查询串、用户信息与 token 外泄.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

from omniutils.client.errors import (
    ClientConfigError,
    ClientConnectionError,
    ClientServerError,
    ClientTimeoutError,
)
from omniutils.utils.log_safety import redact_urls_in_text

_IDEMPOTENT = frozenset({"GET", "HEAD", "OPTIONS", "TRACE", "PUT", "DELETE"})

_RETRY_STATUS = frozenset({408, 429, 500, 502, 503, 504})

# HTTP 状态码分界：4xx 判为请求侧错误，5xx 判为后端故障.
_HTTP_CLIENT_ERROR_STATUS = 400
_HTTP_SERVER_ERROR_STATUS = 500

# 429 表示后端过载：即使不抛异常也要计为后端失败.
_HTTP_TOO_MANY_REQUESTS_STATUS = 429

_DEFAULT_FAILURE_ON = (ClientConnectionError, ClientTimeoutError, ClientServerError)


def _is_replayable_body_value(value: Any) -> bool:
    """判断一个请求体片段能否被重复发送.

    Args:
        value (Any): `content` / `data` / `files` 的单个值.

    Returns:
        bool: 能安全重放返回 True.

    设计逻辑：文件对象与生成器/迭代器只能消费一次；重试会读到空内容或截断数据，
    服务端甚至可能返回 2xx，形成静默数据损坏.
    字节、字符串、数字与它们的容器（表单映射、files 的
    `(filename, bytes)` 元组）每次发送都会重新编码，可以重放.
    """
    if isinstance(value, (str, bytes, bytearray, memoryview, bool, int, float)):
        return True
    if isinstance(value, Mapping):
        return all(_is_replayable_body_value(item) for item in value.values())
    if isinstance(value, (list, tuple, set, frozenset)):
        return all(_is_replayable_body_value(item) for item in value)
    if hasattr(value, "read") or hasattr(value, "__aiter__"):
        return False
    # 生成器 / 迭代器：第一次发送时已被消费，重试只能发送剩余部分或空体.
    return not isinstance(value, Iterable)


def _replayable_request_body(kwargs: Mapping[str, Any]) -> bool:
    """判断一次请求的请求体是否可安全重试.

    Args:
        kwargs (Mapping[str, Any]): 传给 `httpx` 的关键字参数.

    Returns:
        bool: `content` / `data` / `files` 都可重放时返回 True；
            未使用这些参数（例如 JSON 请求）时也返回 True.

    设计逻辑：PUT/DELETE 默认在幂等集合里，可客户端并不知道请求体是不是
    只能消费一次的文件对象；这里在重试循环开始前统一检查，
    宁可少重试，也不能把截断的请求体发给服务端.
    """
    for name in ("content", "data", "files"):
        value = kwargs.get(name)
        if value is not None and not _is_replayable_body_value(value):
            return False
    return True


def _load_httpx() -> Any:
    """延迟导入 `httpx`，避免导入本模块就要求安装第三方依赖.

    设计逻辑：`httpx` 是可选依赖，若在模块顶层导入，未安装时整个
    `omniutils.client` 都会导入失败；延迟到真正使用再导入，可让配置类型、
    异常体系等能力在无驱动环境下继续可用.
    返回模块对象而不是客户端实例，调用方按需构造 `Client` 或 `AsyncClient`.

    Args:
        无.

    Returns:
        module: `httpx` 模块.

    Raises:
        ClientConfigError: 未安装 `httpx`.
    """
    try:
        import httpx
    except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
        raise ClientConfigError("HttpxClient requires httpx; install httpx>=0.28") from err
    return httpx


_URL_IN_TEXT = re.compile(r"https?://[^\s'\"<>]+")


def _safe_error_text(value: Any) -> str:
    """把异常文本里的 URL 去掉凭据与查询串，避免 token 进入日志或异常.

    设计逻辑：驱动的错误消息完全来自外部，可能带 CR/LF、终端控制序列，
    也可能把完整请求 URL 拼进去；统一走 `redact_urls_in_text`，
    既能脱敏又能转义控制字符，调用方不需要逐处判断.

    Args:
        value (Any): 原始异常或文本，内部会先转成字符串.

    Returns:
        str: 脱敏并转义控制字符后的文本.

    Raises:
        无: 转换与脱敏过程不会抛出可恢复异常.
    """
    return redact_urls_in_text(value, _URL_IN_TEXT)


def _retry_after_seconds(response: Any) -> float | None:
    """读取 `Retry-After`，支持秒数与 HTTP-date 两种形式.

    设计逻辑：RFC 9110 允许秒数或 HTTP-date；服务端时钟可能偏差，
    这里把无时区的时间按 UTC 处理，负值统一夹到 0，避免调用方睡负数.
    返回值只是建议值，是否封顶由调用方结合 `RetryPolicy.max_delay` 决定.

    Args:
        response (Any): `httpx` 响应对象，需要提供 `headers.get()`.

    Returns:
        float | None: 建议等待秒数，没有该头或无法解析时为 `None`.

    Raises:
        无: 解析失败按“没有提示”处理，不让响应头影响重试主流程.
    """
    value = response.headers.get("Retry-After")
    if not value:
        return None
    text = value.strip()
    try:
        return max(0.0, float(text))
    except (TypeError, ValueError):
        pass
    try:
        when = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - datetime.now(UTC)).total_seconds())
