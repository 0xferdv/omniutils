#!/usr/bin/python3

# @Author : 0xfe
# @File   : report.py
# @Time   : 2026/12/05

"""profiler 的报告生成、落盘与文件名清洗.

依赖方向：只依赖标准库与 options 的校验助手；session 与 decorators 调用本模块.
关键取舍：所有写文件都先写临时文件再原子替换，
避免进程中断留下半个 `.prof` / `.txt`；文件名清洗按跨平台规则，
标签里的路径分隔符、Windows 设备名都不会变成实际路径或占位文件.
"""

from __future__ import annotations

import cProfile
import io
import os
import pstats
import re
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Final

from omniutils.profiler.options import _check_limit, _resolve_sort

# 保留 Unicode 字母、数字、点与连字符，其余字符压成下划线（含路径分隔符）.
_UNSAFE_NAME: Final[re.Pattern[str]] = re.compile(r"[^\w.-]+", re.UNICODE)

# Windows 设备名不能作为文件主名，加上下划线前缀即可，不为此报错.
# 分析文件名不值得让调用失败.
_WINDOWS_RESERVED: Final[frozenset[str]] = frozenset(
    {
        "AUX",
        "CLOCK$",
        "CON",
        "NUL",
        "PRN",
        *(f"COM{index}" for index in range(1, 10)),
        *(f"LPT{index}" for index in range(1, 10)),
    },
)


def analyze_profile(
    path: str | Path,
    *,
    sort_by: str = "cumulative",
    limit: int | None = 30,
) -> str:
    """读取已有 `.prof` 并返回可读报告（不执行任何被分析代码）.

    设计逻辑：分析结果写入 `io.StringIO` 而不是 `stdout`，
    调用方可以自由决定打印、落盘或返回给接口.
    先校验排序字段与条数，再检查文件类型，
    错误类型因此稳定且可被调用方区分.
    `pstats.Stats` 只读取序列化数据，不会重新执行被分析代码.

    Args:
        path (str | Path): `.prof` 文件路径，必须是已存在的普通文件.
        sort_by (str): 排序字段，默认 `cumulative`；支持 `cumtime` 等别名.
        limit (int | None): 条数上限，默认 30；None 表示输出全部.

    Returns:
        str: 报告文本，列宽与格式由 `pstats` 决定.

    Raises:
        FileNotFoundError: 文件不存在.
        IsADirectoryError: 路径是目录.
        ValueError: 排序字段或 `limit` 非法.
        Exception: `.prof` 内容损坏或与当前 Python 版本不兼容时，
            由 `pstats` 抛出底层解析异常.
    """
    key = _resolve_sort(sort_by)
    cap = _check_limit(limit)
    source = Path(path)
    if source.is_dir():
        raise IsADirectoryError(f"profile path is a directory: {source}")
    if not source.is_file():
        raise FileNotFoundError(f"profile file not found: {source}")
    buffer = io.StringIO()
    stats = pstats.Stats(str(source), stream=buffer)
    stats.sort_stats(key)
    _print_stats(stats, cap)
    return buffer.getvalue()


def _render_report(profiler: cProfile.Profile, sort_by: str, limit: int | None) -> str:
    """把 cProfile 数据渲染成文本（不写入 `stdout`）."""
    buffer = io.StringIO()
    stats = pstats.Stats(profiler, stream=buffer)
    stats.sort_stats(sort_by)
    _print_stats(stats, limit)
    return buffer.getvalue()


def _print_stats(stats: pstats.Stats, limit: int | None) -> None:
    """按条数上限打印统计，None 表示不截断."""
    if limit is None:
        stats.print_stats()
    else:
        stats.print_stats(limit)


def _dump_profile(profiler: cProfile.Profile, directory: Path, base: str) -> Path:
    """原子写 `.prof`：先写临时文件，成功后再换到预留好的唯一目标名."""
    temporary = _reserve(directory, f".{base}", ".prof.tmp")
    target: Path | None = None
    try:
        profiler.dump_stats(str(temporary))
        target = _reserve(directory, base, ".prof")
        temporary.replace(target)
        return target
    except BaseException:
        if target is not None:
            target.unlink(missing_ok=True)
        raise
    finally:
        temporary.unlink(missing_ok=True)


def _write_report(text: str, directory: Path, base: str, target: Path | None) -> Path:
    """原子写文本报告，目标不存在或已被占用时另取一个唯一名."""
    if target is None or target.exists():
        reserved = True
        target = _reserve(directory, base, ".txt")
    else:
        reserved = False
    temporary: Path | None = None
    try:
        temporary = _reserve(directory, f".{base}", ".txt.tmp")
        temporary.write_text(text, encoding="utf-8", newline="")
        temporary.replace(target)
        return target
    except BaseException:
        # 只删除本调用占下的空文件.
        # 由 `.prof` 推导出的目标可能属于其它调用者，不能删除.
        if reserved:
            target.unlink(missing_ok=True)
        raise
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _reserve(directory: Path, prefix: str, suffix: str) -> Path:
    """在目标目录里原子地占下一个唯一文件名（先建空文件，避免并发撞名）."""
    handle, name = tempfile.mkstemp(prefix=f"{prefix}-", suffix=suffix, dir=directory)
    os.close(handle)
    return Path(name)


def _file_base(label: str) -> str:
    """产物文件主名：标签 + 毫秒时间戳 + pid，便于按时间排序与定位进程."""
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")[:-3]
    return f"{_safe_stem(label)}_{stamp}_{os.getpid()}"


def _safe_stem(value: str) -> str:
    """把任意标签转成跨平台可用的文件名主名."""
    text = _UNSAFE_NAME.sub("_", str(value)).strip(" ._-") or "profile"
    if text.split(".", 1)[0].upper() in _WINDOWS_RESERVED:
        text = f"_{text}"
    return text[:40]
