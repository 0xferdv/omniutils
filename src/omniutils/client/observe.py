#!/usr/bin/python3

# @Author : 0xfe
# @File   : observe.py
# @Time   : 2026/10/24

"""客户端观测钩子.

不绑定 Prometheus / OpenTelemetry 等具体监控库：调用方把事件接到自己的
指标或链路系统即可，核心包因此不增加运行时依赖.

观测回调在业务线程/事件循环里同步执行，必须快速返回.
回调抛异常只记日志，观测回调的异常不得影响业务调用结果.

依赖方向：本模块只依赖标准库、`errors` 与 `utils.log_safety`，不依赖具体客户端.
设计取舍：事件模型保持最小且可序列化，聚合器只提供标准库实现作为默认选项；
需要更高吞吐或更多维度的调用方可以自行实现 `Observer`，核心路径无需感知.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field

from omniutils.client.errors import ClientCircuitOpenError, ClientConfigError
from omniutils.utils.log_safety import escape_log_text

_OBSERVER_LOGGER = logging.getLogger("omniutils.client.observer")
# Prometheus 文本格式没有定义的 C0 控制字符与 DEL；导出前替换，避免抓取端解析失败.
_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f]")
_DEFAULT_LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
# 单个聚合器允许的最大序列数.
# client / operation / error 都来自调用方，长时间运行且名称动态变化时必须有上限.
_DEFAULT_MAX_SERIES = 10_000


@dataclass(frozen=True)
class ClientEvent:
    """一次客户端操作的结果事件.

    Args:
        client (str): 客户端类名，如 `HttpxClient`.
        operation (str): 操作名，如 `GET` / `SQL execute` / `publish`.
        outcome (str): `success` / `failure` / `retry` / `circuit_open` / `cancelled`.
        duration (float, optional): 本次逻辑调用耗时秒数，重试事件为单次尝试耗时，默认 0.
        attempt (int, optional): 尝试序号，从 1 开始，非重试事件为 0.
        error (str, optional): 失败时的异常类型名，成功时为空串.

    Attributes:
        client (str): 客户端类名，如 `HttpxClient`.
        operation (str): 操作名，如 `GET` / `SQL execute` / `publish`.
        outcome (str): `success` / `failure` / `retry` / `circuit_open` / `cancelled`.
        duration (float): 本次逻辑调用耗时秒数，重试事件为单次尝试耗时.
        attempt (int): 尝试序号，从 1 开始，非重试事件为 0.
        error (str): 失败时的异常类型名，成功时为空串.

    设计逻辑：事件只描述“一次逻辑调用的结果”，重试作为独立事件上报；
    这样消费方既能统计最终成败，也能看到单次尝试耗时，而不必从异常里反推过程.
    """

    client: str
    operation: str
    outcome: str
    duration: float = 0.0
    attempt: int = 0
    error: str = ""


# 观测回调签名：同步接收一个事件，必须快速返回.
# 之所以不提供异步回调，是为了让客户端在同步与异步路径上共用同一套观测调用.
Observer = Callable[[ClientEvent], None]


class _Outcome:
    """`_observed()` 体内可选的显式结果覆盖.

    设计逻辑：正常退出默认记 `success`；语义上是失败但无需抛异常的返回
    （例如 `raise_for_status=False` 的 5xx 响应）可在体内调用
    `mark_failure()`，退出时按 `failure` 计，并带上状态码等错误标签.
    """

    __slots__ = ("error", "failed")

    def __init__(self) -> None:
        self.failed = False
        self.error = ""

    def mark_failure(self, error: str = "") -> None:
        """把本次操作标记为失败.

        Args:
            error (str, optional): 事件里的错误标签，通常是 `HTTP 503` 这类文本.

        Returns:
            None: 无返回值.
        """
        self.failed = True
        self.error = error


class ObserverMixin:
    """给客户端混入 `set_observer()` 与 `_emit()`.

    设计逻辑：观测是可选旁路，默认 `_observer` 为 None，未接线时不产生事件对象；
    单独做成 mixin 而非基类，是为了让客户端自己的继承链保持清晰，也便于按需复用.
    """

    # 当前观测回调；None 表示观测未启用，热路径只做一次空值判断.
    _observer: Observer | None = None

    def set_observer(self, observer: Observer | None) -> None:
        """设置观测回调，传 None 关闭观测.

        Args:
            observer (Observer | None): 回调，必须可调用；传 None 表示关闭.

        Raises:
            ClientConfigError: 传入的不是可调用对象.

        设计逻辑：在设置时校验而非首次调用时校验，让接线错误在启动阶段暴露；
        替换回调不做加锁，因为观测本身是旁路，最后写入者生效即可.
        """
        if observer is not None and not callable(observer):
            raise ClientConfigError(f"observer must be callable; got {type(observer).__name__}")
        self._observer = observer

    def _emit(
        self,
        operation: str,
        outcome: str,
        *,
        duration: float = 0.0,
        attempt: int = 0,
        error: str = "",
    ) -> None:
        """发出一个观测事件，回调异常只记日志.

        Args:
            operation (str): 操作名.
            outcome (str): 结果.
            duration (float, optional): 耗时秒数.
            attempt (int, optional): 尝试序号.
            error (str, optional): 异常类型名.
        """
        observer = getattr(self, "_observer", None)
        if observer is None:
            return
        event = ClientEvent(
            client=type(self).__name__,
            operation=operation,
            outcome=outcome,
            duration=duration,
            attempt=attempt,
            error=error,
        )
        try:
            observer(event)
        except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            _OBSERVER_LOGGER.warning("client observer callback failed: %s", escape_log_text(err))

    @contextmanager
    def _observed(self, operation: str) -> Iterator[_Outcome]:
        """同步上下文：正常退出记 success，异常退出记 failure/circuit_open.

        体内可对返回的响应调用 `mark_failure()` 覆盖默认的成功记账.
        """
        started = time.perf_counter()
        result = "failure"
        error = ""
        note = _Outcome()
        try:
            yield note
        except asyncio.CancelledError as err:
            # 取消不是后端失败：单独归类，避免污染失败率与延迟统计.
            error = type(err).__name__
            result = "cancelled"
            raise
        except BaseException as err:
            error = type(err).__name__
            if isinstance(err, ClientCircuitOpenError):
                result = "circuit_open"
            raise
        else:
            if note.failed:
                error = note.error
            else:
                result = "success"
        finally:
            self._emit(operation, result, duration=time.perf_counter() - started, error=error)

    @asynccontextmanager
    async def _aobserved(self, operation: str) -> AsyncIterator[_Outcome]:
        """异步上下文，语义与 `_observed()` 相同."""
        started = time.perf_counter()
        result = "failure"
        error = ""
        note = _Outcome()
        try:
            yield note
        except asyncio.CancelledError as err:
            error = type(err).__name__
            result = "cancelled"
            raise
        except BaseException as err:
            error = type(err).__name__
            if isinstance(err, ClientCircuitOpenError):
                result = "circuit_open"
            raise
        else:
            if note.failed:
                error = note.error
            else:
                result = "success"
        finally:
            self._emit(operation, result, duration=time.perf_counter() - started, error=error)


@dataclass
class _Latency:
    """单个（客户端，操作）的延迟聚合."""

    count: int = 0
    total: float = 0.0
    maximum: float = 0.0
    buckets: list[int] = field(default_factory=list)


class StatsObserver:
    """线程安全的轻量指标聚合器，可直接作为 `observer` 传入.

    依赖标准库，适合没有 Prometheus SDK 的进程.
    `prometheus_lines()` 输出文本格式，可由 sidecar / pushgateway / 日志采集器抓取.

    Note:
        聚合状态用一把全局锁保护.
        观测是旁路逻辑，单锁换来的是 `snapshot()` 不会读到半更新状态.
        微基准（`benchmarks/client_bench.py`）单线程约 30 万事件/秒、4 线程合计约 16 万/秒，
        远高于客户端调用频率.
        若将来确实需要更高吞吐，再按线程分片，但必须同时处理快照合并与 `reset()` 的代数问题.

    设计逻辑：序列数按 `(client, operation, outcome/error)` 组合计，上限由构造参数控制；
    达到上限后丢弃新组合而不是逐出旧序列，避免热路径反复分配并保证导出结果稳定.
    """

    def __init__(
        self,
        *,
        buckets: Sequence[float] = _DEFAULT_LATENCY_BUCKETS,
        max_series: int = _DEFAULT_MAX_SERIES,
    ) -> None:
        """初始化聚合器.

        Args:
            buckets (Sequence[float], optional): 延迟直方图上界，单位秒.
            max_series (int, optional): 事件 / 错误 / 延迟序列总数上限，默认 10000.
                达到上限后新的标签组合会被丢弃，并计入 `series_dropped`.

        Raises:
            ClientConfigError: 桶为空、非数值或含非正数/非有限值；或 max_series 不是正整数.

        设计逻辑：桶在构造时排序并去重，事件路径只做一次线性扫描即可累加；
        `max_series` 同时约束事件、错误与延迟三类序列，防止动态标签把内存拖垮.
        """
        raw = tuple(buckets)
        if any(isinstance(item, bool) or not isinstance(item, (int, float)) for item in raw):
            raise ClientConfigError("StatsObserver.buckets must be a non-empty sequence of positive numbers")
        values = tuple(sorted({float(item) for item in raw}))
        if not values or any(not math.isfinite(item) or item <= 0 for item in values):
            raise ClientConfigError("StatsObserver.buckets must be a non-empty sequence of positive numbers")
        if isinstance(max_series, bool) or not isinstance(max_series, int) or max_series < 1:
            raise ClientConfigError(f"StatsObserver.max_series must be a positive integer; got {max_series!r}")
        self._buckets = values
        self._max_series = max_series
        self._lock = threading.Lock()
        self._events: dict[tuple[str, str, str], int] = {}
        self._errors: dict[tuple[str, str, str], int] = {}
        self._latency: dict[tuple[str, str], _Latency] = {}
        self._dropped = 0

    def __call__(self, event: ClientEvent) -> None:
        """记录一个事件.

        Args:
            event (ClientEvent): 客户端事件.

        设计逻辑：所有计数在同一把锁内更新，快照不会读到半更新状态；
        事件、错误与延迟共享序列上限，超限时只递增 `dropped`，不会写入半截计数.
        延迟直方图只接收 success/failure 且 duration>0 的事件，重试与取消只计事件数.
        """
        event_key = (event.client, event.operation, event.outcome)
        with self._lock:
            # 已有序列继续累加；新序列超过上限时整条事件丢弃，避免半截计数.
            if event_key not in self._events and self._series_count() >= self._max_series:
                self._dropped += 1
                return
            self._events[event_key] = self._events.get(event_key, 0) + 1
            if event.error:
                error_key = (event.client, event.operation, event.error)
                if error_key in self._errors or self._series_count() < self._max_series:
                    self._errors[error_key] = self._errors.get(error_key, 0) + 1
                else:
                    self._dropped += 1
            # 延迟直方图只统计到达后端的逻辑调用结果.
            # 重试、熔断快速失败与取消都不是一次完整的后端耗时，单独计数即可.
            if event.duration > 0 and event.outcome in {"success", "failure"}:
                latency_key = (event.client, event.operation)
                stats = self._latency.get(latency_key)
                if stats is None:
                    if self._series_count() >= self._max_series:
                        self._dropped += 1
                        return
                    # 不用 setdefault：默认值会被提前求值，热路径每次事件都多分配一个桶数组.
                    stats = _Latency(buckets=[0] * len(self._buckets))
                    self._latency[latency_key] = stats
                stats.count += 1
                stats.total += event.duration
                stats.maximum = max(stats.maximum, event.duration)
                for index, bound in enumerate(self._buckets):
                    if event.duration <= bound:
                        # 直接存累计值，导出时不用再求和.
                        stats.buckets[index] += 1

    def _series_count(self) -> int:
        """返回当前已占用的序列数，调用方必须持有锁."""
        return len(self._events) + len(self._errors) + len(self._latency)

    def snapshot(self) -> dict[str, object]:
        """返回当前指标的深拷贝快照.

        Returns:
            dict[str, object]: 事件、延迟与错误计数，附带被丢弃的序列数.

        设计逻辑：在锁内构造独立字典与列表，调用方拿到后可以慢慢序列化；
        排序输出让测试与人工对比不受字典插入顺序影响.
        """
        with self._lock:
            events = [
                {"client": key[0], "operation": key[1], "outcome": key[2], "count": count}
                for key, count in sorted(self._events.items())
            ]
            errors = [
                {"client": key[0], "operation": key[1], "error": key[2], "count": count}
                for key, count in sorted(self._errors.items())
            ]
            latency = []
            for (client, operation), stats in sorted(self._latency.items()):
                latency.append(
                    {
                        "client": client,
                        "operation": operation,
                        "count": stats.count,
                        "sum": stats.total,
                        "max": stats.maximum,
                        "buckets": {
                            f"{bound:g}": count for bound, count in zip(self._buckets, stats.buckets, strict=True)
                        },
                    }
                )
            dropped = self._dropped
        return {"events": events, "errors": errors, "latency": latency, "dropped": dropped}

    def prometheus_lines(self, prefix: str = "omniutils_client") -> str:
        """输出 Prometheus 文本格式.

        Args:
            prefix (str, optional): 指标名前缀，默认 `omniutils_client`.

        Returns:
            str: 以换行结尾的 Prometheus 文本格式.

        设计逻辑：锁内只做数据复制，字符串拼接放在锁外，缩短观测对热路径的阻塞；
        标签值统一转义反斜杠、引号与换行，避免调用方输入破坏文本格式.
        """
        lines = [
            f"# HELP {prefix}_events_total Client operation events",
            f"# TYPE {prefix}_events_total counter",
        ]
        with self._lock:
            events = sorted(self._events.items())
            errors = sorted(self._errors.items())
            dropped = self._dropped
            # 在锁内复制延迟计数：锁外再读 _Latency 对象会与并发写入竞态，
            # 导出的 sum/count/bucket 可能来自不同瞬间.
            latency = [
                (key, stats.count, stats.total, stats.maximum, tuple(stats.buckets))
                for key, stats in sorted(self._latency.items())
            ]
            buckets = self._buckets

        for (client, operation, outcome), count in events:
            labels = _labels(client=client, operation=operation, outcome=outcome)
            lines.append(f"{prefix}_events_total{labels} {count}")

        lines.extend(
            [
                f"# HELP {prefix}_duration_seconds Client operation duration in seconds",
                f"# TYPE {prefix}_duration_seconds histogram",
            ]
        )
        for (client, operation), count, total, _maximum, bucket_counts in latency:
            labels = _labels(client=client, operation=operation)
            for bound, value in zip(buckets, bucket_counts, strict=True):
                lines.append(f'{prefix}_duration_seconds_bucket{labels[:-1]},le="{bound:g}"}} {value}')
            lines.append(f'{prefix}_duration_seconds_bucket{labels[:-1]},le="+Inf"}} {count}')
            lines.append(f"{prefix}_duration_seconds_sum{labels} {total}")
            lines.append(f"{prefix}_duration_seconds_count{labels} {count}")

        lines.extend(
            [
                f"# HELP {prefix}_errors_total Client operation errors",
                f"# TYPE {prefix}_errors_total counter",
            ]
        )
        for (client, operation, error), count in errors:
            labels = _labels(client=client, operation=operation, error=error)
            lines.append(f"{prefix}_errors_total{labels} {count}")
        lines.extend(
            [
                f"# HELP {prefix}_series_dropped_total Series dropped after hitting the label cardinality limit",
                f"# TYPE {prefix}_series_dropped_total counter",
                f"{prefix}_series_dropped_total {dropped}",
            ]
        )
        return "\n".join(lines) + "\n"

    def reset(self) -> None:
        """清空所有指标与丢弃计数.

        设计逻辑：在锁内一次性清空，避免重置与并发事件交错后留下孤儿序列；
        常用于测试隔离或指标轮转，调用方需自行决定轮转前是否先导出快照.
        """
        with self._lock:
            self._events.clear()
            self._errors.clear()
            self._latency.clear()
            self._dropped = 0


def _labels(**values: str) -> str:
    """生成 Prometheus 标签串，转义反斜杠、引号与换行.

    Args:
        **values: 标签名到值.

    Returns:
        str: `{k="v",...}`.

    设计逻辑：Prometheus 文本格式只定义了 `\\\\`、`\\"`、`\\n` 三种转义，
    `\\r` 及其它 C0 控制字符没有合法写法；导出路径不应因一个异常标签值
    整体失败，因此把无法表示的控制字符替换成 `?`，保证抓取端仍能解析.
    """
    parts = []
    for key, value in values.items():
        text = str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
        text = _CONTROL_CHARS.sub("?", text)
        parts.append(f'{key}="{text}"')
    return "{" + ",".join(parts) + "}"


__all__ = ("ClientEvent", "Observer", "ObserverMixin", "StatsObserver")
