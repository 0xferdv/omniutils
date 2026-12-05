"""HTTP 辅助工具：分页、Webhook 验签与幂等键."""

from __future__ import annotations

import uuid
from typing import cast

import pytest

from omniutils.client.httpx.extras import (
    PaginationError,
    idempotency_key_header,
    paginate,
    verify_webhook_signature,
)
from omniutils.utils import ValidationError

# RFC 4231 测试向量：key = 0x0b * 20，data = b"Hi There".
_HMAC_KEY = bytes([0x0B]) * 20
_HMAC_BODY = b"Hi There"
_HMAC_SHA256 = "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"


def test_verify_webhook_signature_matches_known_vector() -> None:
    """已知 HMAC-SHA256 向量验签通过."""
    assert verify_webhook_signature(_HMAC_KEY, _HMAC_BODY, _HMAC_SHA256) is True


def test_verify_webhook_signature_accepts_text_and_prefix() -> None:
    """文本按 UTF-8 编码，支持 algorithm=hex 前缀与大小写混合十六进制."""
    body = '{"a":1}'
    signature = "aa9e2e3575f5d7098b6caccd790888c36d5fdb63342a73bada2d6a51747a8494"

    assert verify_webhook_signature("secret", body, signature)
    assert verify_webhook_signature(b"secret", body.encode(), f"sha256={signature}")
    assert verify_webhook_signature(b"secret", body.encode(), signature.upper())


def test_verify_webhook_signature_rejects_mismatches() -> None:
    """错误密钥、错误摘要与错误前缀都返回 False."""
    assert verify_webhook_signature(b"other", _HMAC_BODY, _HMAC_SHA256) is False
    assert verify_webhook_signature(_HMAC_KEY, b"tampered", _HMAC_SHA256) is False
    assert verify_webhook_signature(_HMAC_KEY, _HMAC_BODY, "sha1=" + _HMAC_SHA256) is False
    assert verify_webhook_signature(_HMAC_KEY, _HMAC_BODY, "") is False


def test_verify_webhook_signature_rejects_unsupported_algorithm() -> None:
    """弱算法与未知算法直接报错."""
    with pytest.raises(ValueError, match="unsupported webhook algorithm"):
        verify_webhook_signature(_HMAC_KEY, _HMAC_BODY, _HMAC_SHA256, algorithm="md5")


def test_verify_webhook_signature_rejects_wrong_input_type() -> None:
    """非文本、非字节输入报 TypeError."""
    with pytest.raises(TypeError, match="signature must be str or bytes-like"):
        verify_webhook_signature(_HMAC_KEY, _HMAC_BODY, cast("str", 123))


def test_paginate_flattens_pages_in_order() -> None:
    """按游标依次拉取并展开所有页."""
    pages: dict[str | None, tuple[list[int], str | None]] = {
        None: ([1, 2], "c1"),
        "c1": ([3], "c2"),
        "c2": ([4], None),
    }

    def fetch_page(cursor: str | None) -> tuple[list[int], str | None]:
        return pages[cursor]

    assert list(paginate(fetch_page)) == [1, 2, 3, 4]


def test_paginate_uses_start_cursor() -> None:
    """首页游标由 start 传入."""
    seen: list[str | None] = []
    pages: dict[str | None, tuple[list[int], str | None]] = {
        "start": ([1], None),
    }

    def fetch_page(cursor: str | None) -> tuple[list[int], str | None]:
        seen.append(cursor)
        return pages[cursor]

    assert list(paginate(fetch_page, start="start")) == [1]
    assert seen == ["start"]


def test_paginate_allows_empty_page_with_next_cursor() -> None:
    """空页但仍有下一页时继续推进，不提前结束."""
    pages: dict[str | None, tuple[list[int], str | None]] = {
        None: ([], "c1"),
        "c1": ([7], None),
    }

    def fetch_page(cursor: str | None) -> tuple[list[int], str | None]:
        return pages[cursor]

    assert list(paginate(fetch_page)) == [7]


def test_paginate_rejects_non_advancing_cursor() -> None:
    """游标未前进时抛错，避免无限循环."""
    pages: dict[str | None, tuple[list[int], str | None]] = {
        "same": ([1], "same"),
    }

    def fetch_page(cursor: str | None) -> tuple[list[int], str | None]:
        return pages[cursor]

    with pytest.raises(PaginationError, match="cursor did not advance"):
        list(paginate(fetch_page, start="same"))


def test_paginate_enforces_max_pages() -> None:
    """仍有下一页时超过页数上限报错，而不是静默截断."""
    calls = 0

    def fetch_page(cursor: int | None) -> tuple[list[int], int | None]:
        nonlocal calls
        calls += 1
        return ([calls], calls)

    with pytest.raises(PaginationError, match="max_pages=2"):
        list(paginate(fetch_page, max_pages=2))
    assert calls == 2


@pytest.mark.parametrize("value", [0, -1, True, 1.5])
def test_paginate_rejects_invalid_max_pages(value: object) -> None:
    """页数上限必须是 >= 1 的整数."""

    def fetch_page(cursor: str | None) -> tuple[list[int], str | None]:
        return ([], None)

    with pytest.raises(ValueError, match="max_pages"):
        list(paginate(fetch_page, max_pages=cast("int", value)))


def test_idempotency_header_uses_provided_value() -> None:
    """调用方提供的键原样放入请求头."""
    assert idempotency_key_header("order-123") == {"Idempotency-Key": "order-123"}


def test_idempotency_header_generates_uuid4() -> None:
    """未提供键时生成可解析的 UUID4."""
    header = idempotency_key_header()

    assert set(header) == {"Idempotency-Key"}
    parsed = uuid.UUID(header["Idempotency-Key"])
    assert parsed.version == 4


def test_idempotency_header_returns_new_dict() -> None:
    """每次调用返回新字典，调用方修改不会污染后续结果."""
    first = idempotency_key_header("key")
    first["Idempotency-Key"] = "changed"

    assert idempotency_key_header("key") == {"Idempotency-Key": "key"}


def test_idempotency_header_rejects_invalid_values() -> None:
    """空串、控制字符与非 ASCII 值都拒绝."""
    with pytest.raises(ValidationError):
        idempotency_key_header("")
    with pytest.raises(ValidationError):
        idempotency_key_header("a\nb")
    with pytest.raises(ValueError, match="ASCII"):
        idempotency_key_header("订单-1")
