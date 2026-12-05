"""Prometheus 文本渲染的黄金样例与校验测试."""

from __future__ import annotations

import pytest

from omniutils.client.observe import ClientEvent, StatsObserver
from omniutils.metrics import render_observer, render_prometheus


def test_render_prometheus_golden_snapshot() -> None:
    """稳定排序的完整快照渲染为固定文本."""
    snapshot = {
        "events": [
            {"client": "b", "operation": "get", "outcome": "success", "count": 2},
            {"client": "a", "operation": "post", "outcome": "failure", "count": 1},
        ],
        "errors": [{"client": "a", "operation": "post", "error": "ValueError", "count": 1}],
        "latency": [
            {
                "client": "a",
                "operation": "post",
                "count": 2,
                "sum": 0.25,
                "buckets": {"0.5": 2, "0.1": 1},
            },
        ],
        "dropped": 3,
    }

    expected = "\n".join(
        [
            "# HELP omniutils_client_requests_total Client operation requests",
            "# TYPE omniutils_client_requests_total counter",
            'omniutils_client_requests_total{client="a",operation="post",outcome="failure"} 1',
            'omniutils_client_requests_total{client="b",operation="get",outcome="success"} 2',
            "# HELP omniutils_client_duration_seconds Client operation duration in seconds",
            "# TYPE omniutils_client_duration_seconds histogram",
            'omniutils_client_duration_seconds_bucket{client="a",operation="post",le="0.1"} 1',
            'omniutils_client_duration_seconds_bucket{client="a",operation="post",le="0.5"} 2',
            'omniutils_client_duration_seconds_bucket{client="a",operation="post",le="+Inf"} 2',
            'omniutils_client_duration_seconds_sum{client="a",operation="post"} 0.25',
            'omniutils_client_duration_seconds_count{client="a",operation="post"} 2',
            "# HELP omniutils_client_errors_total Client operation errors",
            "# TYPE omniutils_client_errors_total counter",
            'omniutils_client_errors_total{client="a",operation="post",error="ValueError"} 1',
            "# HELP omniutils_client_series_dropped_total Series dropped after hitting the label cardinality limit",
            "# TYPE omniutils_client_series_dropped_total counter",
            "omniutils_client_series_dropped_total 3",
            "",
        ],
    )

    assert render_prometheus(snapshot) == expected


def test_render_prometheus_merges_extra_labels() -> None:
    """额外标签追加到所有序列，且不覆盖内置标签."""
    snapshot = {
        "events": [{"client": "a", "operation": "get", "outcome": "success", "count": 1}],
        "latency": [
            {
                "client": "a",
                "operation": "get",
                "count": 1,
                "sum": 0.2,
                "buckets": {"0.5": 1},
            },
        ],
    }

    text = render_prometheus(snapshot, extra_labels={"service": "checkout"})

    assert 'omniutils_client_requests_total{client="a",operation="get",outcome="success",service="checkout"} 1' in text
    assert 'omniutils_client_duration_seconds_bucket{client="a",operation="get",service="checkout",le="0.5"} 1' in text
    assert 'omniutils_client_duration_seconds_sum{client="a",operation="get",service="checkout"} 0.2' in text
    assert 'omniutils_client_series_dropped_total{service="checkout"} 0' in text


def test_render_prometheus_escapes_label_values() -> None:
    """反斜杠、引号与换行按 Prometheus 规则转义."""
    snapshot = {
        "events": [{"client": 'a"b\\c\n', "operation": "get", "outcome": "success", "count": 1}],
    }

    text = render_prometheus(snapshot)

    assert 'client="a\\"b\\\\c\\n"' in text


def test_render_prometheus_accepts_empty_snapshot() -> None:
    """空快照仍输出合法的 HELP/TYPE 头与丢弃计数."""
    text = render_prometheus({})

    assert "# TYPE omniutils_client_requests_total counter" in text
    assert "omniutils_client_series_dropped_total 0" in text
    assert text.endswith("\n")


@pytest.mark.parametrize(
    ("snapshot", "message"),
    [
        (
            {"events": [{"client": "a", "operation": "get", "outcome": "success", "count": -1}]},
            "non-negative",
        ),
        (
            {"latency": [{"client": "a", "operation": "get", "count": 1, "sum": 0.1, "buckets": {"x": 1}}]},
            "non-numeric",
        ),
        (
            {"latency": [{"client": "a", "operation": "get", "count": 1, "sum": 0.1, "buckets": {"0": 1}}]},
            "positive",
        ),
        ({"dropped": -1}, "non-negative"),
    ],
)
def test_render_prometheus_rejects_invalid_counts(snapshot: dict[str, object], message: str) -> None:
    """非法计数与桶上界在渲染前拒绝."""
    with pytest.raises(ValueError, match=message):
        render_prometheus(snapshot)


def test_render_prometheus_rejects_extra_label_conflicts() -> None:
    """额外标签不能覆盖内置或保留标签，也不能使用非法标签名."""
    snapshot = {"events": [{"client": "a", "operation": "get", "outcome": "success", "count": 1}]}

    with pytest.raises(ValueError, match="reserved label name"):
        render_prometheus(snapshot, extra_labels={"client": "other"})
    with pytest.raises(ValueError, match="reserved label name"):
        render_prometheus(snapshot, extra_labels={"le": "0.1"})
    with pytest.raises(ValueError, match="invalid label name"):
        render_prometheus(snapshot, extra_labels={"1bad": "x"})
    with pytest.raises(ValueError, match="reserved label name"):
        render_prometheus(snapshot, extra_labels={"__name__": "x"})


def test_render_prometheus_rejects_unsupported_control_characters() -> None:
    """`\\r` 等没有合法 Prometheus 转义的控制字符必须拒绝而不是输出非法文本."""
    snapshot = {"events": [{"client": "a\rb", "operation": "get", "outcome": "success", "count": 1}]}

    with pytest.raises(ValueError, match="control character"):
        render_prometheus(snapshot)
    with pytest.raises(ValueError, match="control character"):
        render_prometheus({}, extra_labels={"service": "line\rbreak"})


def test_render_prometheus_rejects_duplicate_numeric_bounds() -> None:
    """字符串不同但数值相同的桶边界会生成重复时间序列，必须拒绝."""
    snapshot = {
        "latency": [
            {
                "client": "a",
                "operation": "get",
                "count": 1,
                "sum": 0.2,
                "buckets": {"0.1": 1, "0.10": 1},
            }
        ]
    }
    with pytest.raises(ValueError, match="duplicate numeric bound"):
        render_prometheus(snapshot)


def test_render_observer_uses_stats_snapshot() -> None:
    """StatsObserver 快照可以直接渲染."""
    observer = StatsObserver()
    observer(ClientEvent(client="Demo", operation="GET", outcome="success", duration=0.05))

    text = render_observer(observer)

    assert 'omniutils_client_requests_total{client="Demo",operation="GET",outcome="success"} 1' in text
    assert 'omniutils_client_duration_seconds_count{client="Demo",operation="GET"} 1' in text
    assert "omniutils_client_series_dropped_total 0" in text
