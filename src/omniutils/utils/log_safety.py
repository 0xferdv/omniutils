#!/usr/bin/python3

# @Author : 0xfe
# @File   : log_safety.py
# @Time   : 2026/12/05

"""日志文本脱敏工具.

驱动的错误消息来自外部服务，可能带 CR/LF、终端控制序列或含凭据的 URL.
直接写进日志会让攻击者伪造日志行、篡改终端显示或窃取 token，
因此记录前统一转义控制字符并去掉 URL 中的用户信息、查询串与片段.
本模块只依赖标准库；URL 正则由调用方按协议提供，
避免把具体驱动细节带进通用层.
取舍：脱敏优先保证“不泄露”，无法解析的 URL 会返回固定占位符，
宁可少显示信息，也不原样回显可能含凭据的文本.
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlsplit

# C0 控制字符的编码上限（0x00-0x1F）、DEL（0x7F）与 C1 控制字符（0x80-0x9F）.
# C1 里的 U+0085（NEL）会被部分日志采集器当作换行，U+009B 是 8 位 CSI，
# 两者都能伪造日志行或注入终端序列，必须与 C0 一样转义.
_C0_LIMIT = 32
_DEL = 127
_C1_MAX = 0x9F
# Unicode 行/段分隔符：部分日志采集器会把它们当作换行，同样需要转义.
_LINE_SEPARATORS = frozenset({0x2028, 0x2029})


def escape_log_text(value: Any) -> str:
    """把文本中的不可见控制字符转义成可见形式.

    处理 C0 控制字符、DEL、C1 控制字符（0x80-0x9F）与 Unicode 行/段分隔符；
    中文、空格与其它可见字符原样保留.
    `\\r` / `\\n` / `\\t` 有常见简写，其余写成 `\\xNN` / `\\uNNNN`.
    设计逻辑：先调用 `str.isprintable()` 做整串快路径，
    常见正常文本在 C 层一次扫描后直接返回；
    只有含控制字符时才逐字符构造，避免为少数异常消息拖慢日志路径.
    转义而不是删除：保留字符存在的信息，便于定位注入尝试.
    输出中的反斜杠本身是可见字符，重复调用不会继续膨胀.

    Args:
        value (Any): 原始值，先经 `str()` 转换；`None` 会变成 `"None"`.

    Returns:
        str: 不含裸控制字符的文本.
    """
    text = str(value)
    # `isprintable()` 在 C 层完成扫描，常见错误文本直接返回；
    # 逐字符 `any(...)` 的 Python 生成器在长文本上要慢一个数量级.
    if text.isprintable():
        return text
    parts: list[str] = []
    for char in text:
        code = ord(char)
        if char == "\n":
            parts.append("\\n")
        elif char == "\r":
            parts.append("\\r")
        elif char == "\t":
            parts.append("\\t")
        elif code < _C0_LIMIT or _DEL <= code <= _C1_MAX:
            parts.append(f"\\x{code:02x}")
        elif code in _LINE_SEPARATORS:
            parts.append(f"\\u{code:04x}")
        else:
            parts.append(char)
    return "".join(parts)


def redact_url(value: Any) -> str:
    """去掉 URL 里的用户信息、查询串与片段，避免凭据或 token 进入日志.

    设计逻辑：日志排障通常只需要“访问了哪个主机与路径”，
    userinfo、query 与 fragment 才是 token 的高发位置，因此只保留
    scheme、host 与 path；相对地址保留 path，避免把整段原文带出.
    `urlsplit` 会把 `scheme:user:pass@host` 这类没有 `//` 的穷举写法
    解析成“scheme + opaque path”，凭据仍在 path 里，因此带 scheme 的
    opaque 形式与含 `@` 的相对形式都要先去掉 `@` 之前的部分.
    解析失败时返回固定占位符：
    非法 URL 的凭据边界无法可靠判断，回显任何原文都可能泄露密码.

    Args:
        value (Any): URL 或类似对象，先经 `str()` 转换.

    Returns:
        str: 只保留 scheme/host/path 的地址；
            只有查询串或片段的相对地址不回显原文，返回 `<relative-url>`；
            解析失败返回 `<invalid-url>`.
    """
    text = str(value)
    try:
        parsed = urlsplit(text)
        # urlsplit 不校验端口；非法端口可能来自被 ?/# 截断的 userinfo，
        # 主动读取 port 以触发校验，避免把密码片段当成主机回显.
        _ = parsed.port
        if parsed.scheme and parsed.netloc and "@" in text and "@" not in parsed.netloc:
            # @ 落在 query/fragment 中而 netloc 没有 userinfo，可能是被截断的凭据.
            return "<invalid-url>"
    except ValueError:
        # 非法 URL 无法可靠区分 userinfo、query 与 path，任何原文回显都可能泄露密码.
        return "<invalid-url>"
    if parsed.scheme and parsed.netloc:
        netloc = parsed.netloc.rsplit("@", 1)[-1]
        return f"{parsed.scheme}://{netloc}{parsed.path}"
    if parsed.scheme:
        # `postgres:secret@dbhost/db` 会被解析成 scheme + opaque path；
        # 与正常 URL 一样删掉 `@` 前的 userinfo，保留其余部分便于排障.
        return f"{parsed.scheme}:{parsed.path.rsplit('@', 1)[-1]}"
    if parsed.path:
        # 无 scheme 的相对形式同样可能含 `user:pass@host`；
        # 宁可少显示 `@` 前的路径片段，也不把可能的凭据写进日志.
        return parsed.path.rsplit("@", 1)[-1]
    # 原文可能只有 `?token=...`，回显整体等于泄露 token.
    return "<relative-url>"


def redact_urls_in_text(value: Any, pattern: re.Pattern[str]) -> str:
    """把文本中所有匹配 `pattern` 的 URL 逐个脱敏，再转义控制字符.

    设计逻辑：先替换 URL 再整体转义，避免先转义后正则无法识别含转义字符的地址；
    `pattern` 由调用方按协议提供，本模块不猜测 DSN / HTTP URL 的边界.
    替换函数只处理匹配片段，URL 周围的普通文本保持不变.

    Args:
        value (Any): 原始异常或文本，先经 `str()` 转换.
        pattern (re.Pattern[str]): 识别 URL 的正则，由调用方按协议定义.

    Returns:
        str: 脱敏并转义后的文本.
    """
    return escape_log_text(pattern.sub(lambda match: redact_url(match.group(0)), str(value)))


__all__ = ("escape_log_text", "redact_url", "redact_urls_in_text")
