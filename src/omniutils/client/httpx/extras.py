#!/usr/bin/python3

# @Author : 0xfe
# @File   : extras.py
# @Time   : 2026/12/05

"""协议无关的 HTTP 辅助工具：分页、Webhook 签名与幂等键.

本模块不导入 `httpx`，也不假设响应类或传输层；输入输出只使用标准库类型，
因此同步、异步客户端以及自研 HTTP 封装都可以复用.
公开能力：`paginate()` 把 `(items, next_cursor)` 协议展开成逐项迭代器，
`verify_webhook_signature()` 做常量时间 HMAC 校验，
`idempotency_key_header()` 生成标准幂等键请求头.
设计取舍：分页不猜测游标语义，只负责推进与有界保护；
Webhook 校验只支持 HMAC 家族，不接受调用方自定义摘要实现，减少误用风险.
"""

from __future__ import annotations

import hmac
import uuid
from collections.abc import Callable, Iterator, Sequence

from omniutils.utils.validation import require_text

# 允许的 Webhook 摘要算法；sha1 仅用于兼容旧服务端，默认仍为 sha256.
_WEBHOOK_ALGORITHMS = frozenset({"sha1", "sha256", "sha384", "sha512"})

_IDEMPOTENCY_HEADER = "Idempotency-Key"


class PaginationError(RuntimeError):
    """分页推进异常.

    用于区分“上游数据损坏”与“本地迭代器误用”：游标没有前进、或页数超过
    `max_pages` 时抛出，避免无限循环或静默截断.
    设计逻辑：不返回部分结果后悄悄结束，让调用方明确知道分页未完整消费.
    """


def paginate[T, Cursor](
    fetch_page: Callable[[Cursor | None], tuple[Sequence[T], Cursor | None]],
    *,
    start: Cursor | None = None,
    max_pages: int = 100,
) -> Iterator[T]:
    """按游标协议逐项迭代分页结果.

    `fetch_page` 接收当前游标（首页为 `start`，通常为 None），
    返回 `(items, next_cursor)`；`next_cursor` 为 None 表示没有下一页.

    Args:
        fetch_page (Callable[[Cursor | None], tuple[Sequence[T], Cursor | None]]):
            拉取一页的回调；同步函数即可，是否走网络由调用方决定.
        start (Cursor | None, optional): 首页游标，默认 None.
        max_pages (int, optional): 最多拉取页数，默认 100，必须 >= 1.

    Yields:
        T: 按页顺序展开后的单个元素.

    Raises:
        ValueError: `max_pages` 不是 >= 1 的整数.
        PaginationError: 游标没有前进，或在仍有下一页时超过 `max_pages`.
        BaseException: `fetch_page` 抛出的异常原样传播.

    设计逻辑：逐项 `yield` 而不是返回整页列表，避免调用方先 `collect` 再处理，
    也让超大分页保持恒定内存；页数上限用于保护上游异常与本地资源，
    超限时报错而不是静默截断，防止调用方误以为数据完整.
    游标相等视为没有前进，直接失败；否则某些服务端在末页返回同一游标时
    会形成无限循环.
    """
    if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages < 1:
        raise ValueError(f"max_pages must be an integer >= 1; got {max_pages!r}")
    cursor = start
    pages = 0
    while True:
        pages += 1
        items, next_cursor = fetch_page(cursor)
        yield from items
        if next_cursor is None:
            return
        if next_cursor == cursor:
            raise PaginationError("pagination cursor did not advance")
        if pages >= max_pages:
            raise PaginationError(f"pagination exceeded max_pages={max_pages}; next_cursor is still set")
        cursor = next_cursor


def verify_webhook_signature(
    secret: str | bytes,
    body: str | bytes,
    signature: str | bytes,
    *,
    algorithm: str = "sha256",
) -> bool:
    """用常量时间比较校验 Webhook HMAC 签名.

    签名格式：十六进制摘要，可带 `<algorithm>=` 前缀（如 `sha256=ab12...`），
    前缀算法必须与 `algorithm` 一致；十六进制大小写不敏感，首尾空白会被忽略.
    不带前缀时按裸十六进制摘要比较.

    Args:
        secret (str | bytes): 共享密钥；`str` 按 UTF-8 编码.
        body (str | bytes): 原始请求体；`str` 按 UTF-8 编码.
            必须使用收到时的原始字节，不能先用 JSON 解析再序列化.
        signature (str | bytes): 调用方提供的签名文本.
        algorithm (str, optional): HMAC 摘要算法，默认 `sha256`；
            支持 `sha1` / `sha256` / `sha384` / `sha512`.

    Returns:
        bool: 签名匹配返回 True；格式错误、算法前缀不符或摘要不匹配返回 False.

    Raises:
        TypeError: 任一输入既不是 `str` 也不是字节类对象.
        ValueError: `algorithm` 不在支持列表中.

    设计逻辑：先按 `algorithm` 计算期望摘要，再统一转成字节做
    `hmac.compare_digest()`，避免字符串比较的时序泄漏；
    签名格式错误不抛异常而返回 False，便于调用方统一按“验签失败”处理.
    不使用 `body == ...` 或 `hashlib.md5`，也不允许调用方注入摘要实现.
    """
    name = _normalize_algorithm(algorithm)
    secret_bytes = _to_bytes(secret, "secret")
    body_bytes = _to_bytes(body, "body")
    provided = _to_bytes(signature, "signature").strip().lower()

    prefix = name.encode("ascii") + b"="
    if b"=" in provided:
        given_prefix, _, remainder = provided.partition(b"=")
        if given_prefix + b"=" != prefix:
            return False
        provided = remainder

    expected = hmac.new(secret_bytes, body_bytes, name).hexdigest().encode("ascii")
    return hmac.compare_digest(expected, provided)


def idempotency_key_header(value: str | None = None) -> dict[str, str]:
    """生成 `Idempotency-Key` 请求头.

    Args:
        value (str | None, optional): 调用方指定的幂等键；None 时生成 UUID4.

    Returns:
        dict[str, str]: 只包含一个 `Idempotency-Key` 键的新字典.

    Raises:
        TypeError: `value` 不是字符串.
        ValidationError: `value` 为空、纯空白或含控制字符.
        ValueError: `value` 含非 ASCII 字符，不适合直接放进 HTTP 头.

    设计逻辑：使用调用方提供的键可以跨重试复用；未提供时用 UUID4，
    保证同一进程内碰撞概率可忽略. 控制字符会破坏头字段，非 ASCII 在不同
    传输层行为不一致，因此都在入口拒绝.
    """
    if value is None:
        return {_IDEMPOTENCY_HEADER: str(uuid.uuid4())}
    key = require_text(value, _IDEMPOTENCY_HEADER)
    if not key.isascii():
        raise ValueError(f"{_IDEMPOTENCY_HEADER} must be ASCII")
    return {_IDEMPOTENCY_HEADER: key}


def _normalize_algorithm(algorithm: str) -> str:
    """规范化并校验 Webhook 摘要算法名.

    Args:
        algorithm (str): 调用方传入的算法名.

    Returns:
        str: 小写算法名.

    Raises:
        TypeError: 不是字符串.
        ValueError: 不在支持列表内.

    设计逻辑：只允许固定集合，避免传入 `md5` 等弱算法或拼写错误后
    在 `hmac.new()` 处才暴露；大小写不敏感便于兼容配置.
    """
    if not isinstance(algorithm, str):
        raise TypeError(f"algorithm must be a string; got {type(algorithm).__name__}")
    name = algorithm.strip().lower()
    if name not in _WEBHOOK_ALGORITHMS:
        allowed = ", ".join(sorted(_WEBHOOK_ALGORITHMS))
        raise ValueError(f"unsupported webhook algorithm: {algorithm!r}; allowed: {allowed}")
    return name


def _to_bytes(value: str | bytes | bytearray | memoryview, where: str) -> bytes:
    """把文本或字节类对象统一转换为 `bytes`.

    Args:
        value (str | bytes | bytearray | memoryview): 待转换值.
        where (str): 报错里的参数名.

    Returns:
        bytes: UTF-8 文本或原始字节.

    Raises:
        TypeError: 不支持的类型.

    设计逻辑：`str` 固定按 UTF-8 编码；字节类对象保留原内容，
    使调用方可以直接传入响应体 `bytes`，避免多做一次编码.
    """
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, bytes):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    raise TypeError(f"{where} must be str or bytes-like; got {type(value).__name__}")


__all__ = (
    "PaginationError",
    "idempotency_key_header",
    "paginate",
    "verify_webhook_signature",
)
