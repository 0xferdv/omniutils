"""utils 层参数校验的回归测试."""

from __future__ import annotations

import pytest

from omniutils.client.errors import ClientConfigError
from omniutils.client.meta import require_text as client_require_text
from omniutils.utils import (
    ValidationError,
    require_bool,
    require_int,
    require_number,
    require_text,
)


def test_require_text_rejects_empty_and_control_characters() -> None:
    """空串与 CR/LF 都不能作为配置文本."""
    assert require_text(" value ", "field") == " value "
    assert require_text("", "field", allow_empty=True) == ""
    with pytest.raises(ValidationError):
        require_text("  ", "field")
    with pytest.raises(ValidationError):
        require_text("a\nb", "field")
    with pytest.raises(ValidationError):
        require_text("a\x85b", "field")


def test_require_text_rejects_invisible_unicode_format_characters() -> None:
    """双向控制、零宽与行分隔字符会伪造日志显示，配置值里一律拒绝."""
    for code in (0x202E, 0x200B, 0x2066, 0x2069, 0x2028, 0xFEFF):
        with pytest.raises(ValidationError):
            require_text(f"a{chr(code)}b", "field")
    # 正常中文与可见符号不受影响.
    assert require_text("队列-名称_1", "field") == "队列-名称_1"


def test_require_int_rejects_bool_and_bounds() -> None:
    """bool 不算整数，越界值直接拒绝."""
    assert require_int(3, "field", minimum=1, maximum=5) == 3
    with pytest.raises(ValidationError):
        require_int(True, "field")
    with pytest.raises(ValidationError):
        require_int(0, "field", minimum=1)


def test_require_number_rejects_non_finite_values() -> None:
    """nan / inf 会绕过区间比较，必须显式拒绝."""
    assert require_number(1, "field", minimum=0) == 1.0
    with pytest.raises(ValidationError):
        require_number(float("nan"), "field")
    with pytest.raises(ValidationError):
        require_number(float("inf"), "field")


def test_require_bool_rejects_non_bool() -> None:
    """只接受真正的 bool."""
    assert require_bool(True, "field") is True
    with pytest.raises(ValidationError):
        require_bool(1, "field")


def test_client_meta_keeps_client_config_error() -> None:
    """兼容层把底层 ValidationError 转回 ClientConfigError."""
    with pytest.raises(ClientConfigError):
        client_require_text("", "field")
