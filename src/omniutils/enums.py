#!/usr/bin/python3

# @Author : 0xfe
# @File   : enums.py
# @Time   : 2026/9/23

"""枚举基础设施：带描述文本的 str / int 枚举与统一查询接口.

本模块只依赖标准库，供业务层定义状态码、类型码等低基数枚举复用.
成员信息在定义期一次性校验，查询接口对未知输入返回 None 而不抛异常：
调用方多来自请求参数或数据库，异常成本高，None 与“值不存在”语义一致.
设计逻辑：查询接口直接读枚举内部映射而不是 `cls[...]`，
把缺失键从异常改成可判定的 None，调用方无需为每次查表写 try/except.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import Enum
from typing import Any, Self, TypeVar, cast

EnumValue = TypeVar("EnumValue", str, int)


def _safe_get(mapping: Any, key: Any, default: Any) -> Any:
    """按 key 查表，不可哈希的输入回落为默认值而不是抛 TypeError.

    Args:
        mapping (Any): 枚举内部映射（`_member_map_` / `_value2member_map_`）.
        key (Any): 调用方传入的名称或值，可能是 list/dict 等不可哈希对象.
        default (Any): 查不到时的返回值.

    Returns:
        Any: 命中的成员或 `default`.
    """
    try:
        return mapping.get(key, default)
    except TypeError:
        return default


def _rejects_loose_number(value: Any) -> bool:
    """查询期拒绝 bool 与 float 形式的取值.

    参数：`value` 是调用方传入的待查询值.
    返回：需要按“不存在”处理时返回 True.
    原因：`True == 1`、`1.0 == 1` 且哈希相同，字典查找会命中成员，
          绕过定义期对 bool/float 值的拒绝（`EnumValue` 只允许 str 与 int）.
    """
    return isinstance(value, (bool, float))


def _member_map(cls: type[Any]) -> Mapping[str, Any]:
    """读取枚举的名称到成员映射.

    参数：`cls` 是枚举类；在合成方法里表现为 `type[Self]`.
    返回：名称到成员的映射，定义顺序与枚举一致，别名名称指向同一成员.
    原因：`_member_map_` 属于 EnumMeta，不在 `type[Self]` 的静态视图里，
          只能经 `getattr` 读取并以 `cast` 恢复类型.
    """
    return cast("Mapping[str, Any]", getattr(cls, "_member_map_", {}))


def _value_map(cls: type[Any]) -> Mapping[Any, Any]:
    """读取枚举的值到成员映射，值唯一，别名值与规范值指向同一成员."""
    return cast("Mapping[Any, Any]", getattr(cls, "_value2member_map_", {}))


class _EnumMixin:
    """枚举混合类.

    提供统一的查询、校验、序列化与表单联动能力，但必须与 `Enum` 一起被继承，不能单独使用.
    """

    # 成员名称，由 Enum 写入；别名名称与规范名称都指向同一成员.
    name: str
    # 详细描述，`label` 的首选来源，缺省空串.
    desc: str
    # 简短短语，描述为空时的回退文本，缺省空串.
    phrase: str
    # 成员的原始值，与 `_value_` 相同，供按值序列化与比较使用.
    val: Any

    @classmethod
    def fetch_member(cls, name: str) -> Self | None:
        """根据枚举名称获取内部成员.

        名称不存在、不可哈希或不是字符串时都返回 None，不抛 KeyError / TypeError：
        调用方多来自请求参数，缺失名称属于可恢复错误.
        查找走 `_member_map_`，因此别名名称也能命中其规范成员.

        Args:
            name (str): 枚举成员名称，区分大小写；运行时不强制类型.

        Returns:
            Self | None: 对应成员；名称不存在时为 None.
        """
        return cast("Self | None", _safe_get(_member_map(cls), name, None))

    @classmethod
    def from_val(cls, val: EnumValue) -> Self | None:
        """根据枚举值获取成员.

        值不存在或不可哈希时返回 None，而不是抛异常.
        查找走 `_value2member_map_`：别名值与规范值指向同一成员，
        因此按别名值查询也能拿到规范成员.
        这样调用方无需先判断值是否来自合法定义.

        Args:
            val (EnumValue): 枚举值，`str` 或 `int`；运行时不强制类型.

        Returns:
            Self | None: 对应成员；值不存在时为 None.
        """
        if _rejects_loose_number(val):
            return None
        return cast("Self | None", _safe_get(_value_map(cls), val, None))

    @classmethod
    def from_name_to_val(cls, name: str) -> Any | None:
        """根据枚举名称获取枚举值.

        与 `from_val` 方向相反：用于把配置里的成员名转成持久化值.
        命中成员后读取其 `value`，名称不存在时返回 None；
        别名名称返回的也是规范成员的 `value`.

        Args:
            name (str): 枚举成员名称.

        Returns:
            Any | None: 成员的 `value`；名称不存在时为 None.
        """
        member = _safe_get(_member_map(cls), name, None)
        # 成员值可以是 falsy（0、空串），只能用 None 判断“名称不存在”.
        return member.value if member is not None else None

    @classmethod
    def to_maps(cls, exclude_vals: list[Any] | None = None) -> dict[Any, str]:
        """导出值到展示标签的映射表，可选排除部分取值.

        标签按 `label` 的优先级取 `desc`、`phrase`、`name`；
        需要完整描述时改用 `to_desc_map`.
        以 `val` 而不是 `value` 作为键：两者在构造期被设为相同值，
        但 `val` 是显式字段，读取不依赖 Enum 的内部协议.
        数据来自 `_value2member_map_`，别名值不会产生重复条目.

        Args:
            exclude_vals (list[Any] | None): 需要排除的取值列表；
                None 或空列表表示不排除，空列表因此与 None 等价.

        Returns:
            dict[Any, str]: 值到标签的映射，保持首次定义顺序.
        """
        if not exclude_vals:
            return {v.val: v.label for v in _value_map(cls).values()}
        return {v.val: v.label for v in _value_map(cls).values() if v.val not in exclude_vals}

    @classmethod
    def is_valid(cls, val: EnumValue) -> bool:
        """判断给定值是否为合法枚举（不抛出异常）.

        用于把外部输入与内部枚举比对；不可哈希输入同样返回 False，
        因此可以直接放在参数校验分支里，不必先做类型判断.
        内部只做一次映射查询，适合在请求入口反复调用.

        Args:
            val (EnumValue): 待判断的枚举值.

        Returns:
            bool: 值存在于 `_value2member_map_` 时返回 True.
        """
        if _rejects_loose_number(val):
            return False
        return _safe_get(_value_map(cls), val, None) is not None

    @classmethod
    def of(cls, val: EnumValue, default: Self | None = None) -> Self | None:
        """根据枚举值获取成员，不存在时返回默认值.

        与 `from_val` 的区别只在缺失分支：本方法允许调用方给出兜底成员，
        适合“未知值降级为默认枚举”的配置解析.
        默认值按引用原样返回，不会复制或校验它是否属于当前枚举.

        Args:
            val (EnumValue): 枚举值.
            default (Self | None): 值不存在时的返回值，默认 None.

        Returns:
            Self | None: 对应成员；值不存在时原样返回 `default`.
        """
        if _rejects_loose_number(val):
            return default
        return cast("Self | None", _safe_get(_value_map(cls), val, default))

    @classmethod
    def of_name(cls, name: str, default: Self | None = None) -> Self | None:
        """根据枚举名称获取成员，不存在时返回默认值.

        名称来自配置或请求字段时用本方法；默认值通常用于未知配置降级.
        与 `of` 共用同一套查表逻辑，只是查找键从值换成名称（含别名名称）.

        Args:
            name (str): 枚举成员名称.
            default (Self | None): 名称不存在时的返回值，默认 None.

        Returns:
            Self | None: 对应成员；名称不存在时原样返回 `default`.
        """
        return cast("Self | None", _safe_get(_member_map(cls), name, default))

    @classmethod
    def values(cls) -> list[Any]:
        """获取所有枚举值.

        按 `_member_map_` 的定义顺序返回；同一成员有多个别名时会重复出现，
        因为每个名称都对应一条映射.
        只读取 `val` 字段，返回新列表，调用方修改它不影响枚举定义.

        Returns:
            list[Any]: 全部枚举值（含别名重复项）.
        """
        return [m.val for m in _member_map(cls).values()]

    @classmethod
    def names(cls) -> list[str]:
        """获取所有枚举名称.

        顺序与枚举定义一致；别名名称也在 `_member_map_` 中，
        因此返回值包含别名，而不只是 `_member_names_` 里的规范名称.
        需要去重后的规范名称时应改用 `_member_names_`.

        Returns:
            list[str]: 全部枚举名称（含别名）.
        """
        return list(_member_map(cls).keys())

    @classmethod
    def to_choices(
        cls,
        exclude_vals: list[Any] | None = None,
        with_label: bool = True,
    ) -> list[dict[str, Any]]:
        """获取所有枚举值与描述.

        供前端下拉框或配置表单直接消费，`value` 用于提交、`name` 用于程序判断，
        `label` 是给人看的展示文本.
        按名称遍历 `_member_map_`，别名会生成与规范成员重复的行；
        按值排除时，别名行会一并被移除.
        列表顺序保持枚举定义顺序，前端无需再次排序.

        Args:
            exclude_vals (list[Any] | None): 需要排除的取值列表；
                None 或空列表表示不排除.
            with_label (bool): 是否附带 `label` 字段，默认 True；
                只需要值与名称时可关闭以减少传输量.

        Returns:
            list[dict[str, Any]]: 每项包含 `value`、`name`，
                以及可选的 `label`.
        """
        exclude = list(exclude_vals or ())
        result: list[dict[str, Any]] = []
        for name, m in _member_map(cls).items():
            if m.val in exclude:
                continue
            item: dict[str, Any] = {"value": m.val, "name": name}
            if with_label:
                item["label"] = m.label
            result.append(item)
        return result

    @classmethod
    def to_desc_map(cls, exclude_vals: list[Any] | None = None) -> dict[Any, str]:
        """获取所有枚举值与描述字符串.

        与 `to_maps`（值到 label）区分：这里只导出 `desc` 字段，
        适合需要“完整描述”而不是“展示标签”的场景.
        值唯一，因此别名不会造成重复键.

        Args:
            exclude_vals (list[Any] | None): 需要排除的取值列表；
                None 或空列表表示不排除.

        Returns:
            dict[Any, str]: 值到描述的映射.
        """
        values = _value_map(cls).values()
        if not exclude_vals:
            return {v.val: v.desc for v in values}
        return {v.val: v.desc for v in values if v.val not in exclude_vals}

    @property
    def label(self) -> str:
        """获取枚举标签，依次取 `desc`、`phrase`、`name`.

        设计为回退链而不是固定字段：业务定义枚举时通常只填描述，
        简单场景可能只填短语；回退到名称保证任何成员都有可展示文本.
        三者都为空串时仍返回名称，因此调用方不必处理空标签.

        Returns:
            str: 首个非空展示文本，最终回退为成员名称.
        """
        return self.desc or self.phrase or self.name

    def __str__(self) -> str:
        """`str(Enum.A)` 返回枚举值，便于日志与模板渲染.

        不返回 `BaseStrEnum.A` 这类调试文本：值才是持久化与日志里需要的部分，
        调试时可显式使用 `repr()`.
        返回值始终是 `str(self.val)`，因此 `int` 枚举也会得到字符串.

        Returns:
            str: 成员值的字符串表示.
        """
        return str(self.val)

    def __format__(self, format_spec: str) -> str:
        """格式化枚举值，保留底层 `str` / `int` 的格式符语义.

        直接委托给 `self.val`，使 `f"{enum:>5}"`、`f"{enum:04d}"` 等写法
        与对应基础类型一致，而不是把枚举当成普通字符串.
        空格式符等价于 `str()`，与 Python 默认行为一致.

        Args:
            format_spec (str): 标准格式说明符，语义由成员值的类型决定.

        Returns:
            str: 按 `format_spec` 格式化后的值.
        """
        return format(self.val, format_spec)


# UP042 建议改用 StrEnum.
# 这里需要组合 _EnumMixin 与自定义 __new__ 才能保留字段语义.
class BaseStrEnum(_EnumMixin, str, Enum):  # noqa: UP042
    """基于 `str` 的自定义枚举基类（`BaseStrEnum`）.

    继承 `str` 后成员可直接参与字符串比较与 JSON 序列化，
    `__new__` 同时接收 `(值, 短语, 描述)` 三元信息.
    值相同的后定义名称会成为别名，不产生新成员，也不会覆盖首个成员的短语与描述.
    这样状态码既能按字符串落库，又能携带展示文本.
    设计逻辑：把描述信息作为成员构造参数，而不是另建一张元数据表，
    避免值、名称与描述在维护时分叉.

    Examples:
        >>> class Status(BaseStrEnum):
        ...     ACTIVE = "active", "激活", "账号正常"
        ...     BANNED = "banned", "封禁", "违规被封"
        >>> Status.ACTIVE.label
        '账号正常'
        >>> Status.of("unknown")
        None
    """

    def __new__(cls, val: str, phrase: str = "", desc: str = "") -> Self:
        """构建 `str` 枚举实例.

        Enum 在创建成员时调用本方法，因此值、短语与描述必须在定义期一次性写入.
        `_value_` 同步设为 `val`，Enum 的查找与别名判定都依赖它.
        类型检查放在最前：非字符串值若混入成员，
        比较与序列化行为会在运行期才暴露，定位成本更高.

        Args:
            val (str): 成员值，同时写入 `val` 与 `_value_`.
            phrase (str): 简短短语，默认空串，供 `label` 回退使用.
            desc (str): 详细描述，默认空串，优先作为 `label`.

        Returns:
            Self: 构建完成的 `str` 枚举实例.

        Raises:
            TypeError: 值不是 `str`，或短语/描述不是 `str` 时.
        """
        if not isinstance(val, str):
            raise TypeError(f"{cls.__name__} values must be str; got {type(val).__name__}")
        if not isinstance(phrase, str) or not isinstance(desc, str):
            raise TypeError(f"{cls.__name__} phrase and description must be str")
        obj = str.__new__(cls, val)
        obj.val = val
        obj._value_ = val
        obj.phrase = phrase
        obj.desc = desc
        return obj


class BaseIntEnum(_EnumMixin, int, Enum):
    """基于 `int` 的自定义枚举基类（`BaseIntEnum`）.

    继承 `int` 后成员可直接参与数值比较与整型序列化，
    `__new__` 同时接收 `(值, 短语, 描述)` 三元信息.
    `bool` 会被拒绝：它是 `int` 的子类，但把 `True` 当状态码通常意味着配置写错.
    值相同的后定义名称会成为别名，不会产生新成员.
    设计逻辑：与 `BaseStrEnum` 保持相同的三元构造方式，
    让 str / int 两类状态码共享查询、校验与表单导出逻辑.

    Examples:
        >>> class Code(BaseIntEnum):
        ...     OK = 0, "成功"
        ...     FAIL = 1, "失败"
        >>> Code.of(999)
        None
        >>> Code.OK.is_valid(0)
        True
    """

    def __new__(cls, val: int, phrase: str = "", desc: str = "") -> Self:
        """构建 `int` 枚举实例.

        Enum 在创建成员时调用本方法，因此值、短语与描述必须在定义期一次性写入.
        `_value_` 同步设为 `val`，Enum 的查找与别名判定都依赖它.
        `bool` 单独排除：`True == 1`，若不拦截，布尔配置会与数值状态混淆.

        Args:
            val (int): 成员值，同时写入 `val` 与 `_value_`；`bool` 不被接受.
            phrase (str): 简短短语，默认空串，供 `label` 回退使用.
            desc (str): 详细描述，默认空串，优先作为 `label`.

        Returns:
            Self: 构建完成的 `int` 枚举实例.

        Raises:
            TypeError: 值不是 `int`（或为 `bool`），或短语/描述不是 `str` 时.
        """
        if isinstance(val, bool) or not isinstance(val, int):
            raise TypeError(f"{cls.__name__} values must be int; got {type(val).__name__}")
        if not isinstance(phrase, str) or not isinstance(desc, str):
            raise TypeError(f"{cls.__name__} phrase and description must be str")
        obj = int.__new__(cls, val)
        obj.val = val
        obj._value_ = val
        obj.phrase = phrase
        obj.desc = desc
        return obj
