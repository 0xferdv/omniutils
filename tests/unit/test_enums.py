"""枚举基类的查询、校验与序列化语义."""

from __future__ import annotations

from typing import Any

import pytest

from omniutils.enums import BaseIntEnum, BaseStrEnum


class Status(BaseStrEnum):
    """测试用字符串枚举."""

    ACTIVE = "active", "激活", "账号正常"
    BANNED = "banned", "封禁", "违规被封"


class Code(BaseIntEnum):
    """测试用整数枚举."""

    OK = 0, "成功"
    FAIL = 1, "失败"


def test_str_enum_lookup_and_label() -> None:
    """名称/取值查询与标签优先级符合约定."""
    assert Status.ACTIVE.val == "active"
    assert Status.ACTIVE.phrase == "激活"
    assert Status.ACTIVE.label == "账号正常"
    assert Status.fetch_member("ACTIVE") is Status.ACTIVE
    assert Status.of_name("ACTIVE") is Status.ACTIVE
    assert Status.from_val("banned") is Status.BANNED
    assert Status.of("unknown") is None
    assert Status.of("unknown", Status.ACTIVE) is Status.ACTIVE


def test_enum_maps_and_choices() -> None:
    """映射表与下拉选项支持排除取值."""
    assert Status.to_maps() == {"active": "账号正常", "banned": "违规被封"}
    assert Status.to_maps(exclude_vals=["active"]) == {"banned": "违规被封"}
    assert Status.to_choices(exclude_vals=["banned"], with_label=False) == [
        {"value": "active", "name": "ACTIVE"},
    ]
    assert Status.to_desc_map() == Status.to_maps()


def test_enum_str_format_and_validation() -> None:
    """str()/格式化返回枚举值, 校验与集合查询一致."""
    assert str(Status.ACTIVE) == "active"
    assert f"{Code.FAIL}" == "1"
    assert Status.is_valid("active")
    assert not Status.is_valid("gone")
    assert Code.values() == [0, 1]
    assert Code.names() == ["OK", "FAIL"]
    assert Code.from_name_to_val("FAIL") == 1
    assert Code.from_name_to_val("missing") is None


def test_int_enum_keeps_int_format_specs() -> None:
    """整数格式说明符（零填充/对齐）应作用于底层 int 而不是字符串."""
    assert format(Code.FAIL, "03d") == "001"
    assert f"{Code.OK:>3d}" == "  0"
    assert format(Code.FAIL, "04x") == "0001"


def test_enum_rejects_wrong_value_types() -> None:
    """值与短语类型错误在类定义时报错，避免生成混型枚举."""
    with pytest.raises(TypeError, match="str"):

        class BadStr(BaseStrEnum):
            X = 1, "x"

    with pytest.raises(TypeError, match="int"):

        class BadBool(BaseIntEnum):
            X = True, "x"

    with pytest.raises(TypeError, match="phrase"):

        class BadPhrase(BaseStrEnum):
            X = "x", 1


def test_unhashable_lookup_inputs_fall_back_to_default() -> None:
    """不可哈希的查询值按“不存在”处理，不向调用方抛 TypeError."""
    unhashable: Any = []
    assert Status.from_val(unhashable) is None
    assert Status.of(unhashable, Status.ACTIVE) is Status.ACTIVE
    assert Status.fetch_member(unhashable) is None
    assert Status.of_name(unhashable, Status.BANNED) is Status.BANNED
    assert not Status.is_valid(unhashable)


def test_to_choices_accepts_unhashable_exclusions() -> None:
    """排除列表允许包含不可哈希值，内部不能再转成 set."""
    assert Status.to_choices(exclude_vals=[[], "active"], with_label=False) == [
        {"value": "banned", "name": "BANNED"},
    ]
