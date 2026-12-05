#!/usr/bin/python3

# @Author : 0xfe
# @File   : options.py
# @Time   : 2026/12/05

"""profiler 的配置校验、不可变结果与排序别名.

选项在创建会话或装饰器时一次性校验并归一化，
把配置错误提前到装饰期，避免首次调用才失败.
依赖方向：本模块依赖 `omniutils.utils.protocols` 的日志协议，
不导入 session / report，避免循环依赖.
排序别名集中在一张表里，未知字段直接报错，不允许静默回落到默认顺序.
设计逻辑：配置错误越早暴露，修复成本越低；
校验失败发生在装饰期，运行期不再重复判断，调用路径保持轻量.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Final

from omniutils.utils.protocols import LoggerLike

# 调用方未注入 logger 时的默认通道；用包级名称，便于统一过滤 profiler 的全部日志.
_LOGGER: Final = logging.getLogger("omniutils.profiler")

# 未知排序字段直接报错，避免静默按默认顺序输出.
_SORT_ALIASES: Final[dict[str, str]] = {
    "calls": "calls",
    "cum": "cumulative",
    "cumtime": "cumulative",
    "cumulative": "cumulative",
    "filename": "filename",
    "line": "line",
    "name": "name",
    "nfl": "nfl",
    "pcalls": "pcalls",
    "stdname": "stdname",
    "time": "time",
    "total": "tottime",
    "tottime": "tottime",
}


class ProfilingError(RuntimeError):
    """分析状态不合法（通常是同一线程嵌套分析）.

    继承 `RuntimeError`：这不是参数错误，而是运行时的分析器状态冲突；
    调用方通常应移除嵌套或改用 `profiled` 的让位语义，而不是重试同一调用.
    已在 Python 层启用其它 profile 钩子时也抛本异常，避免覆盖第三方分析器.
    设计逻辑：分析器是全局/线程级单例资源，状态冲突属于程序结构错误；
    单独的异常类型让调用方能区分“配置非法”与“运行状态冲突”.
    """


@dataclass(frozen=True, slots=True)
class ProfileResult:
    """一次分析的产物.

    设计逻辑：产物字段全部可空或带空值，
    落盘失败不应让被分析代码的返回值或异常被覆盖，因此失败只记录到 `errors`，
    由调用方按需读取.
    `frozen` 保证回调拿到结果后无法改写，`slots` 避免为一次性结果增加实例字典.
    业务异常不进入 `errors`：它仍由 `with` 语句原样传播.

    Attributes:
        func_name (str | None): 被分析对象的名字，上下文管理器未指定 `name` 时为 None.
        prof_path (Path | None): `.prof` 路径，未写或写入失败时为 None.
        report_text (str): 人类可读的统计报告，生成失败时为空串.
        report_path (Path | None): `.txt` 报告路径，未要求或写入失败时为 None.
        elapsed (float): 被分析代码的墙钟耗时（秒，使用单调时钟）.
        errors (tuple[str, ...]): 落盘或报告失败信息，业务异常不在这里.
    """

    func_name: str | None
    prof_path: Path | None
    report_text: str
    report_path: Path | None
    elapsed: float
    errors: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _Options:
    """已校验的分析选项."""

    output_dir: Path
    name: str | None
    dump: bool
    report: bool
    sort_by: str
    limit: int | None
    logger: LoggerLike


def _make_options(
    *,
    output_dir: str | Path,
    name: str | None,
    dump: bool,
    report: bool,
    sort_by: str,
    limit: int | None,
    logger: LoggerLike | None,
) -> _Options:
    """校验并归一化选项，非法值在创建会话或装饰器时就报错."""
    folder = _check_output_dir(output_dir)
    if name is None:
        normalized_name = None
    else:
        normalized_name = str(name).strip()
        if not normalized_name:
            raise ValueError("name must not be an empty string; pass None to leave it unset")
    target_log = _LOGGER if logger is None else logger
    for method in ("info", "warning"):
        if not callable(getattr(target_log, method, None)):
            raise TypeError(f"logger must provide a {method} method; got {type(target_log).__name__}")
    # 不用 bool() 强转：`dump="false"` 这类字符串会被当成 True，静默改变产物行为.
    if not isinstance(dump, bool):
        raise TypeError(f"dump must be a bool; got {type(dump).__name__}")
    if not isinstance(report, bool):
        raise TypeError(f"report must be a bool; got {type(report).__name__}")
    return _Options(
        output_dir=folder,
        name=normalized_name,
        dump=dump,
        report=report,
        sort_by=_resolve_sort(sort_by),
        limit=_check_limit(limit),
        logger=target_log,
    )


def _replace_name(options: _Options, name: str) -> _Options:
    """装饰器按被装饰函数名生成产物名（不改动调用方传入的其它选项）."""
    return replace(options, name=name)


def _check_output_dir(value: str | Path) -> Path:
    """校验产物目录参数."""
    try:
        text = os.fspath(value)
    except TypeError:
        raise TypeError(f"output_dir must be str or Path; got {type(value).__name__}") from None
    if not isinstance(text, str):
        raise TypeError("output_dir does not support bytes")
    if not text.strip():
        raise ValueError("output_dir must not be empty")
    if "\x00" in text:
        raise ValueError("output_dir must not contain NUL")
    return Path(text)


def _resolve_sort(sort_by: str) -> str:
    """把排序字段（含别名）归一成 `pstats` 认识的写法."""
    key = str(sort_by).strip().lower()
    resolved = _SORT_ALIASES.get(key)
    if resolved is None:
        options = sorted(set(_SORT_ALIASES))
        raise ValueError(f"unsupported sort field: {sort_by!r}; options: {options}")
    return resolved


def _check_limit(limit: int | None) -> int | None:
    """校验报告条数上限."""
    if limit is None:
        return None
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError(f"limit must be a positive integer or None; got {limit!r}")
    return limit
