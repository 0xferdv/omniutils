#!/usr/bin/python3

# @Author : 0xfe
# @File   : metrics.py
# @Time   : 2026/12/05

"""把客户端观测快照渲染成 Prometheus 文本格式.

只做渲染，不内置 HTTP 服务器、不依赖 Prometheus SDK；
调用方可以把返回值挂到任意 Web 框架或 sidecar 的 `/metrics` 路径。
依赖方向：只依赖标准库；`StatsObserver` 仅在类型检查时导入，
因此本模块不会把 `client` 包拖进轻量进程。
关键取舍：指标前缀固定为 `omniutils_client_*`，暂不提供完全自定义前缀；
输出按指标名与标签稳定排序，便于黄金样例测试与人工 diff。
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from omniutils.client.observe import StatsObserver

_PREFIX: Final = "omniutils_client"
_LABEL_NAME: Final = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
# 内置标签与直方图保留标签；额外标签不允许覆盖，也不允许使用保留前缀.
_RESERVED_LABELS: Final = frozenset({"client", "operation", "outcome", "error", "le"})
# Prometheus 文本格式不允许直接出现 C0 控制字符与 DEL.
_C0_MAX: Final = 0x1F
_DEL: Final = 0x7F


def render_prometheus(
    snapshot: Mapping[str, object],
    *,
    extra_labels: Mapping[str, str] | None = None,
) -> str:
    """把观测快照渲染成 Prometheus 文本格式.

    Args:
        snapshot (Mapping[str, object]): `StatsObserver.snapshot()` 形状的映射，
            包含 `events`、`errors`、`latency` 与 `dropped` 四个字段.
            缺少的列表按空处理，缺少 `dropped` 时按 0 处理.
        extra_labels (Mapping[str, str] | None, optional): 追加到所有序列的标签，
            如 `{"service": "checkout"}`；与内置标签同名时抛 `ValueError`.

    Returns:
        str: 以换行结尾的 Prometheus 文本格式；空快照也会输出 HELP/TYPE 头.

    Raises:
        ValueError: 计数为负、延迟桶取值非法，或 `extra_labels` 的标签名/取值非法.
        TypeError: 快照或 `extra_labels` 的结构类型不对.

    设计逻辑：先在锁外把快照整理成普通 Python 值并校验，再统一排序后拼接，
    渲染过程不再读取观测器状态，因此不会与并发事件竞态；
    标签值按 Prometheus 规则转义，避免调用方输入破坏文本格式.
    """
    data = _require_mapping(snapshot, "snapshot")
    events = _optional_sequence(data.get("events"), "snapshot.events")
    errors = _optional_sequence(data.get("errors"), "snapshot.errors")
    latency = _optional_sequence(data.get("latency"), "snapshot.latency")
    dropped = _optional_count(data.get("dropped"), "snapshot.dropped")
    extra = _normalize_extra_labels(extra_labels)

    lines: list[str] = [
        f"# HELP {_PREFIX}_requests_total Client operation requests",
        f"# TYPE {_PREFIX}_requests_total counter",
    ]
    event_rows = sorted(
        (_parse_event(item, index) for index, item in enumerate(events)),
        key=lambda row: (row[0], row[1], row[2]),
    )
    for client, operation, outcome, count in event_rows:
        labels = _format_labels(
            {"client": client, "operation": operation, "outcome": outcome},
            extra,
            "events",
        )
        lines.append(f"{_PREFIX}_requests_total{labels} {count}")

    lines.extend(
        [
            f"# HELP {_PREFIX}_duration_seconds Client operation duration in seconds",
            f"# TYPE {_PREFIX}_duration_seconds histogram",
        ]
    )
    latency_rows = sorted(
        (_parse_latency(item, index) for index, item in enumerate(latency)),
        key=lambda row: (row[0], row[1]),
    )
    for client, operation, count, total, buckets in latency_rows:
        labels = _format_labels({"client": client, "operation": operation}, extra, "latency")
        bucket_labels = labels[:-1]
        for bound, bucket_count in buckets:
            lines.append(
                f'{_PREFIX}_duration_seconds_bucket{bucket_labels},le="{bound:g}"}} {bucket_count}',
            )
        lines.append(f'{_PREFIX}_duration_seconds_bucket{bucket_labels},le="+Inf"}} {count}')
        lines.append(f"{_PREFIX}_duration_seconds_sum{labels} {total:g}")
        lines.append(f"{_PREFIX}_duration_seconds_count{labels} {count}")

    lines.extend(
        [
            f"# HELP {_PREFIX}_errors_total Client operation errors",
            f"# TYPE {_PREFIX}_errors_total counter",
        ]
    )
    error_rows = sorted(
        (_parse_error(item, index) for index, item in enumerate(errors)),
        key=lambda row: (row[0], row[1], row[2]),
    )
    for client, operation, error, count in error_rows:
        labels = _format_labels(
            {"client": client, "operation": operation, "error": error},
            extra,
            "errors",
        )
        lines.append(f"{_PREFIX}_errors_total{labels} {count}")

    dropped_labels = _format_labels({}, extra, "dropped")
    lines.extend(
        [
            f"# HELP {_PREFIX}_series_dropped_total Series dropped after hitting the label cardinality limit",
            f"# TYPE {_PREFIX}_series_dropped_total counter",
            f"{_PREFIX}_series_dropped_total{dropped_labels} {dropped}",
        ]
    )
    return "\n".join(lines) + "\n"


def render_observer(observer: StatsObserver) -> str:
    """把 `StatsObserver` 的当前快照渲染成 Prometheus 文本.

    Args:
        observer (StatsObserver): 观测聚合器；只要求实现 `snapshot()`.

    Returns:
        str: 与 `render_prometheus(observer.snapshot())` 相同的文本.

    设计逻辑：快照在调用瞬间生成，后续事件不会改变本次输出；
    调用方需要多次抓取时应在每次请求中重新调用，而不是缓存第一次结果.
    """
    return render_prometheus(observer.snapshot())


def _parse_event(item: object, index: int) -> tuple[str, str, str, int]:
    """解析一条事件计数，返回 `(client, operation, outcome, count)`."""
    row = _require_mapping(item, f"snapshot.events[{index}]")
    return (
        _require_text(row.get("client"), f"snapshot.events[{index}].client"),
        _require_text(row.get("operation"), f"snapshot.events[{index}].operation"),
        _require_text(row.get("outcome"), f"snapshot.events[{index}].outcome"),
        _require_count(row.get("count"), f"snapshot.events[{index}].count"),
    )


def _parse_error(item: object, index: int) -> tuple[str, str, str, int]:
    """解析一条错误计数，返回 `(client, operation, error, count)`."""
    row = _require_mapping(item, f"snapshot.errors[{index}]")
    return (
        _require_text(row.get("client"), f"snapshot.errors[{index}].client"),
        _require_text(row.get("operation"), f"snapshot.errors[{index}].operation"),
        _require_text(row.get("error"), f"snapshot.errors[{index}].error"),
        _require_count(row.get("count"), f"snapshot.errors[{index}].count"),
    )


def _parse_latency(item: object, index: int) -> tuple[str, str, int, float, list[tuple[float, int]]]:
    """解析一条延迟直方图，返回 `(client, operation, count, sum, buckets)`."""
    row = _require_mapping(item, f"snapshot.latency[{index}]")
    client = _require_text(row.get("client"), f"snapshot.latency[{index}].client")
    operation = _require_text(row.get("operation"), f"snapshot.latency[{index}].operation")
    count = _require_count(row.get("count"), f"snapshot.latency[{index}].count")
    total = _require_non_negative_float(row.get("sum"), f"snapshot.latency[{index}].sum")
    raw_buckets = _require_mapping(row.get("buckets"), f"snapshot.latency[{index}].buckets")
    buckets: list[tuple[float, int]] = []
    seen_bounds: set[float] = set()
    for raw_bound, raw_count in raw_buckets.items():
        if not isinstance(raw_bound, str):
            raise TypeError(f"snapshot.latency[{index}].buckets keys must be strings")
        try:
            bound = float(raw_bound)
        except ValueError as err:
            raise ValueError(
                f"snapshot.latency[{index}].buckets has a non-numeric bound: {raw_bound!r}",
            ) from err
        if not math.isfinite(bound) or bound <= 0:
            raise ValueError(
                f"snapshot.latency[{index}].buckets bound must be finite and positive: {raw_bound!r}",
            )
        if bound in seen_bounds:
            raise ValueError(
                f"snapshot.latency[{index}].buckets has duplicate numeric bound: {raw_bound!r}",
            )
        seen_bounds.add(bound)
        buckets.append((bound, _require_count(raw_count, f"snapshot.latency[{index}].buckets[{raw_bound!r}]")))
    buckets.sort(key=lambda pair: pair[0])
    return client, operation, count, total, buckets


def _normalize_extra_labels(extra_labels: Mapping[str, str] | None) -> dict[str, str]:
    """校验并复制额外标签，返回按键排序的普通字典."""
    if extra_labels is None:
        return {}
    if not isinstance(extra_labels, Mapping):
        raise TypeError(f"extra_labels must be a mapping; got {type(extra_labels).__name__}")
    normalized: dict[str, str] = {}
    for key, value in extra_labels.items():
        if not isinstance(key, str):
            raise TypeError(f"extra_labels keys must be strings; got {type(key).__name__}")
        if not _LABEL_NAME.match(key):
            raise ValueError(f"extra_labels has an invalid label name: {key!r}")
        if key in _RESERVED_LABELS or key.startswith("__"):
            raise ValueError(f"extra_labels must not use reserved label name: {key!r}")
        if not isinstance(value, str):
            raise TypeError(f"extra_labels[{key!r}] must be a string; got {type(value).__name__}")
        _escape_label(value)
        normalized[key] = value
    return dict(sorted(normalized.items()))


def _format_labels(base: Mapping[str, str], extra: Mapping[str, str], path: str) -> str:
    """合并内置标签与额外标签，返回 `{k="v",...}`.

    Raises:
        ValueError: 额外标签与内置标签重名.
    """
    overlap = set(base) & set(extra)
    if overlap:
        names = ", ".join(sorted(overlap))
        raise ValueError(f"extra_labels must not override built-in labels ({path}): {names}")
    if not base and not extra:
        return ""
    parts = [f'{key}="{_escape_label(value)}"' for key, value in base.items()]
    parts.extend(f'{key}="{_escape_label(value)}"' for key, value in extra.items())
    return "{" + ",".join(parts) + "}"


def _escape_label(value: str) -> str:
    """转义 Prometheus 标签值中的反斜杠、引号与换行.

    Prometheus 文本格式只定义了 `\\\\`、`\\"`、`\\n` 三种转义，
    `\\r` 与其它 C0 控制字符没有合法写法，会让抓取端解析失败；
    因此这里主动拒绝它们，而不是输出一个看似转义、实际非法的序列.

    Raises:
        ValueError: 标签值含除换行以外的控制字符.
    """
    for char in value:
        if char == "\n":
            continue
        if ord(char) <= _C0_MAX or ord(char) == _DEL:
            raise ValueError(
                f"label value contains an unsupported control character: {char!r}",
            )
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _require_mapping(value: object, path: str) -> Mapping[str, Any]:
    """要求一个字符串键的映射，否则抛 `TypeError`."""
    if not isinstance(value, Mapping):
        raise TypeError(f"{path} must be a mapping; got {type(value).__name__}")
    return value


def _require_sequence(value: object, path: str) -> Sequence[object]:
    """要求一个列表或元组，否则抛 `TypeError`."""
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        raise TypeError(f"{path} must be a sequence; got {type(value).__name__}")
    return value


def _optional_sequence(value: object, path: str) -> Sequence[object]:
    """缺省字段按空序列处理，其余情况交给 `_require_sequence`."""
    if value is None:
        return ()
    return _require_sequence(value, path)


def _require_text(value: object, path: str) -> str:
    """要求非空字符串，否则抛 `TypeError` 或 `ValueError`.

    Raises:
        TypeError: 取值不是字符串.
        ValueError: 字符串为空.
    """
    if not isinstance(value, str):
        raise TypeError(f"{path} must be a string; got {type(value).__name__}")
    if not value:
        raise ValueError(f"{path} must not be empty")
    return value


def _require_count(value: object, path: str) -> int:
    """要求非负整数计数，拒绝 bool 与浮点.

    Raises:
        TypeError: 取值不是整数.
        ValueError: 计数为负.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{path} must be an integer; got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"{path} must be non-negative; got {value!r}")
    return value


def _optional_count(value: object, path: str) -> int:
    """缺省计数按 0 处理，其余情况交给 `_require_count`."""
    if value is None:
        return 0
    return _require_count(value, path)


def _require_non_negative_float(value: object, path: str) -> float:
    """要求有限非负浮点数（接受整数）.

    Raises:
        TypeError: 取值不是数字.
        ValueError: 取值非有限或为负.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{path} must be a number; got {type(value).__name__}")
    result = float(value)
    if not math.isfinite(result) or result < 0:
        raise ValueError(f"{path} must be a finite non-negative number; got {value!r}")
    return result


__all__ = ("render_observer", "render_prometheus")
