"""日志文本转义：外部错误消息不能拆出额外日志行或注入终端控制序列."""

from __future__ import annotations

import logging
import re
from collections.abc import Callable
from typing import Any

import pytest

from omniutils.client.errors import ClientConnectionError
from omniutils.client.httpx.helpers import _safe_error_text as httpx_error_text
from omniutils.client.resilience import RetryPolicy, retry_sync
from omniutils.client.rmq.helpers import _safe_error_text as rmq_error_text
from omniutils.utils.log_safety import escape_log_text, redact_url, redact_urls_in_text


def test_escape_log_text_keeps_visible_text() -> None:
    """可见字符原样保留，常见空白转成短转义."""
    assert escape_log_text("连接失败") == "连接失败"
    assert escape_log_text("bad\tvalue") == "bad\\tvalue"


def test_escape_log_text_neutralizes_control_characters() -> None:
    """CR/LF/ESC/DEL 都不能以裸字符形式进入日志."""
    text = escape_log_text("ok\r\nforged: yes\x1b[31m\x7f")
    assert "\r" not in text
    assert "\n" not in text
    assert "\x1b" not in text
    assert "\\r\\n" in text
    assert "\\x1b" in text
    assert "\\x7f" in text


def test_escape_log_text_neutralizes_c1_controls() -> None:
    """C1 控制字符（NEL / 8 位 CSI）同样能伪造换行与终端序列，必须转义."""
    text = escape_log_text("a\x85b\x9bc")
    assert "\x85" not in text
    assert "\x9b" not in text
    assert "\\x85" in text
    assert "\\x9b" in text


def test_escape_log_text_neutralizes_unicode_line_separators() -> None:
    """U+2028/U+2029 在部分采集器里等同换行，同样不能裸写."""
    text = escape_log_text("a b c")
    assert " " not in text
    assert " " not in text
    assert "\\u2028" in text
    assert "\\u2029" in text


def test_escape_log_text_neutralizes_unicode_format_characters() -> None:
    """双向控制与零宽字符会伪造显示顺序或隐藏内容，必须转义."""
    codes = (0x202E, 0x200B, 0x2066, 0x2069)
    hidden = "".join(chr(code) for code in codes)
    text = escape_log_text(f"safe{hidden}evil")
    for code in codes:
        assert chr(code) not in text
        assert f"\\u{code:04x}" in text


def test_escape_log_text_escapes_non_bmp_format_characters() -> None:
    """非 BMP 的格式化字符（U+E0001 语言标签）按八位十六进制转义."""
    tag = chr(0xE0001)
    text = escape_log_text(f"a{tag}b")
    assert tag not in text
    assert "\\U000e0001" in text


@pytest.mark.parametrize(
    "safe_text",
    [
        pytest.param(httpx_error_text, id="httpx"),
        pytest.param(rmq_error_text, id="rmq"),
    ],
)
def test_driver_error_text_escapes_control_characters(safe_text: Callable[[Any], str]) -> None:
    """驱动异常文本在脱敏 URL 后还要转义控制字符."""
    text = safe_text("boom\r\nforged: yes")
    assert "\r" not in text
    assert "\n" not in text
    assert "\\r\\n" in text


def test_redact_url_removes_credentials_and_query() -> None:
    """URL 只保留 scheme/host/path，用户信息、查询串与片段都丢弃."""
    assert (
        redact_url("https://user:secret@api.example.com/v1/items?token=abc#frag") == "https://api.example.com/v1/items"
    )
    assert redact_url("https://api.example.com/v1/items?token=abc") == "https://api.example.com/v1/items"


def test_redact_url_handles_relative_and_invalid_urls() -> None:
    """相对地址保留路径但不回显查询串；非法 URL 仍要去掉 userinfo."""
    assert redact_url("/v1/items?token=abc") == "/v1/items"
    assert redact_url("?token=abc") == "<relative-url>"
    invalid = redact_url("https://user:secret@[::1/path")
    assert "secret" not in invalid
    assert "user" not in invalid


def test_redact_url_keeps_at_sign_in_path() -> None:
    """path 里的 @（如 /users/@me）不是 userinfo，合法地址不能被误判为无效."""
    assert redact_url("https://api.github.com/users/@me") == "https://api.github.com/users/@me"
    assert redact_url("/users/@me") == "/users/@me"
    assert redact_url("/users/@me?token=abc") == "/users/@me"


def test_redact_url_hides_scheme_only_credentials() -> None:
    """没有 `//` 的 `scheme:user:pass@host` 形态同样不能回显凭据."""
    assert redact_url("postgres:secret@dbhost:5432/db") == "postgres:dbhost:5432/db"
    assert "secret" not in redact_url("postgres:secret@dbhost:5432/db")
    assert redact_url("secret@dbhost/db") == "dbhost/db"


def test_redact_url_invalid_input_never_echoes_credentials() -> None:
    """非法 URL 固定返回占位符，截断符与多个 @ 也不能泄露密码片段."""
    for raw in (
        "https://user:sec?ret@[::1/path",
        "https://user:sec#ret@[::1/path",
        "https://user:p@ssword@[::1/path",
        "https://user:123?ret@host/path",
    ):
        assert redact_url(raw) == "<invalid-url>"


def test_redact_urls_in_text_rewrites_each_url() -> None:
    """文本中的多个 URL 单独脱敏，其余文本与转义保持不变."""
    text = "GET https://u:p@a.example/x?q=1 failed; fallback http://b.example:8080/y\nnext"
    result = redact_urls_in_text(text, re.compile(r"https?://[^\s'\"]+"))
    assert "u:p@" not in result
    assert "?q=1" not in result
    assert "https://a.example/x" in result
    assert "http://b.example:8080/y" in result
    assert "\n" not in result


@pytest.mark.parametrize(
    ("safe_text", "raw"),
    [
        pytest.param(
            httpx_error_text,
            "https://user:secret@host.example/v1?token=abc",
            id="httpx",
        ),
        pytest.param(
            rmq_error_text,
            "amqp://user:secret@host.example:5672/vhost?token=abc",
            id="rmq",
        ),
    ],
)
def test_driver_error_text_removes_url_credentials(safe_text: Callable[[Any], str], raw: str) -> None:
    """驱动异常文本里的 URL 凭据不会进入日志."""
    text = safe_text(f"connect failed: {raw}")
    assert "secret" not in text
    assert "token=abc" not in text
    assert "host.example" in text


def test_retry_log_escapes_driver_error_text(caplog: pytest.LogCaptureFixture) -> None:
    """重试日志里的换行被转义，不能伪造额外日志行."""
    logger = logging.getLogger("test.logs.retry")

    def boom() -> None:
        raise ClientConnectionError("refused\r\nforged: yes")

    policy = RetryPolicy(attempts=2, base_delay=0, backoff=1, jitter=0)
    with caplog.at_level(logging.WARNING, logger=logger.name), pytest.raises(ClientConnectionError):
        retry_sync(boom, policy=policy, logger=logger, operation="op")
    messages = [record.getMessage() for record in caplog.records if record.name == logger.name]
    assert messages
    for message in messages:
        assert "\r" not in message
        assert "\\r\\n" in message
