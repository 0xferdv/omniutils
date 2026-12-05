"""观测混合类与指标聚合器."""

from __future__ import annotations

import asyncio
from typing import Any, cast

import pytest

from omniutils.client.errors import ClientCircuitOpenError, ClientConfigError
from omniutils.client.observe import ClientEvent, ObserverMixin, StatsObserver


class Dummy(ObserverMixin):
    """用于测试观测事件的最小客户端."""


def test_stats_observer_snapshot_and_prometheus() -> None:
    """事件/错误/延迟分别聚合, 重试事件不计入延迟直方图."""
    observer = StatsObserver()
    observer(ClientEvent("C", "GET", "success", duration=0.01))
    observer(ClientEvent("C", "GET", "failure", duration=2.0, error="ClientTimeoutError"))
    observer(ClientEvent("C", "GET", "retry", duration=0.5, attempt=1))

    snapshot = cast("dict[str, Any]", observer.snapshot())
    outcomes = {event["outcome"]: event["count"] for event in snapshot["events"]}
    assert outcomes == {"success": 1, "failure": 1, "retry": 1}
    assert snapshot["errors"] == [
        {"client": "C", "operation": "GET", "error": "ClientTimeoutError", "count": 1},
    ]
    latency = snapshot["latency"]
    assert len(latency) == 1
    assert latency[0]["count"] == 2
    assert latency[0]["max"] == 2.0

    text = observer.prometheus_lines()
    assert 'omniutils_client_events_total{client="C",operation="GET",outcome="success"} 1' in text
    assert 'le="+Inf"' in text

    observer.reset()
    assert observer.snapshot() == {"events": [], "errors": [], "latency": [], "dropped": 0}


def test_stats_observer_prometheus_replaces_unsupported_control_characters() -> None:
    """旧导出路径不会输出非法 `\\r` 转义，而是用占位符保证文本可解析."""
    observer = StatsObserver()
    observer(ClientEvent("C\rD", "GE\nT", "success", duration=0.01))

    text = observer.prometheus_lines()

    assert "\r" not in text
    assert 'client="C?D"' in text
    assert 'operation="GE\\nT"' in text


def test_stats_observer_rejects_bad_buckets() -> None:
    with pytest.raises(ClientConfigError):
        StatsObserver(buckets=())
    with pytest.raises(ClientConfigError):
        StatsObserver(buckets=(0.1, -1.0))


def test_stats_observer_rejects_bad_max_series() -> None:
    with pytest.raises(ClientConfigError):
        StatsObserver(max_series=0)


def test_stats_observer_bounds_label_cardinality() -> None:
    """新标签组合超过上限时丢弃并计数, 已有序列继续累加."""
    observer = StatsObserver(max_series=4)
    observer(ClientEvent("C", "A", "success", duration=0.01))
    observer(ClientEvent("C", "B", "success", duration=0.01))
    observer(ClientEvent("C", "C", "success", duration=0.01))
    observer(ClientEvent("C", "A", "success", duration=0.01))

    snapshot = cast("dict[str, Any]", observer.snapshot())
    assert len(snapshot["events"]) == 2
    assert snapshot["dropped"] >= 1
    assert "omniutils_client_series_dropped_total" in observer.prometheus_lines()


def test_observer_mixin_emits_outcomes() -> None:
    """成功、失败与熔断打开分别上报, 回调异常不影响业务."""
    events: list[ClientEvent] = []
    client = Dummy()
    client.set_observer(events.append)

    with client._observed("op"):
        pass
    with pytest.raises(ValueError), client._observed("op"):
        raise ValueError("x")
    with pytest.raises(ClientCircuitOpenError), client._observed("op"):
        raise ClientCircuitOpenError("open")

    assert [event.outcome for event in events] == ["success", "failure", "circuit_open"]

    def broken_observer(event: ClientEvent) -> None:
        raise RuntimeError("observer bug")

    client.set_observer(broken_observer)
    with client._observed("op"):
        pass

    with pytest.raises(ClientConfigError):
        client.set_observer("not callable")  # type: ignore[arg-type]


async def test_async_observed_marks_cancellation() -> None:
    """取消单独归类，不再被记成后端 failure."""
    events: list[ClientEvent] = []
    client = Dummy()
    client.set_observer(events.append)
    entered = asyncio.Event()

    async def work() -> None:
        async with client._aobserved("op"):
            entered.set()
            await asyncio.sleep(10)

    task = asyncio.create_task(work())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert events[-1].outcome == "cancelled"
    assert events[-1].error == "CancelledError"


def test_stats_observer_excludes_non_backend_outcomes_from_latency() -> None:
    """只有成功/失败计入延迟直方图，取消与熔断快速失败不采样."""
    observer = StatsObserver()
    observer(ClientEvent("C", "GET", "success", duration=0.01))
    observer(ClientEvent("C", "GET", "cancelled", duration=5.0))
    observer(ClientEvent("C", "GET", "circuit_open", duration=0.001))

    snapshot = cast("dict[str, Any]", observer.snapshot())
    latency = snapshot["latency"]
    assert len(latency) == 1
    assert latency[0]["count"] == 1
    assert latency[0]["max"] == 0.01
