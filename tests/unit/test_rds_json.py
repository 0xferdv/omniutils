"""Redis JSON 编解码基于 orjson 的紧凑输出与错误包装."""

from __future__ import annotations

import pytest

from omniutils.client.errors import ClientOperationError
from omniutils.client.rds.helpers import _json_dumps, _json_loads


def test_json_dumps_is_compact_utf8() -> None:
    """输出紧凑 UTF-8 文本，中文不转义."""
    assert _json_dumps({"a": "中文", "b": [1, 2]}) == '{"a":"中文","b":[1,2]}'


def test_json_dumps_keeps_non_str_key_behavior() -> None:
    """int 键仍按标准库语义转成字符串键."""
    assert _json_dumps({1: "a"}) == '{"1":"a"}'


def test_json_dumps_rejects_unserializable_values() -> None:
    """不可序列化对象转成客户端异常."""
    with pytest.raises(ClientOperationError, match="serialized"):
        _json_dumps(object())


def test_json_loads_accepts_bytes_and_text() -> None:
    """Redis 返回的 bytes 与普通 str 都能解析."""
    assert _json_loads(b'{"a":1}', "k") == {"a": 1}
    assert _json_loads('["x"]', "k") == ["x"]


def test_json_loads_wraps_invalid_payload() -> None:
    """非法 JSON 转成携带 key 的客户端异常."""
    with pytest.raises(ClientOperationError, match="not valid JSON"):
        _json_loads(b"{broken", "cache:key")
