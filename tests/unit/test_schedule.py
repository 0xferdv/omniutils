"""时间表达式（Interval / Delay / Cron）的回归测试."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest

from omniutils.scheduler import Cron, Delay, Interval, Schedule


def _ts(year: int, month: int, day: int, hour: int = 0, minute: int = 0) -> float:
    """构造 UTC 时间戳，简化 Cron 断言."""
    return datetime(year, month, day, hour, minute, tzinfo=UTC).timestamp()


def test_interval_without_jitter_is_exact() -> None:
    """无抖动的固定间隔严格等于 now + seconds."""
    interval = Interval(2.5)
    assert interval.next_after(100.0) == pytest.approx(102.5)
    assert interval.seconds == 2.5
    assert interval.jitter == 0.0
    assert isinstance(interval, Schedule)


def test_interval_jitter_stays_within_bounds_and_moves_forward() -> None:
    """抖动落在正负范围内，且始终严格大于当前时刻."""
    interval = Interval(10.0, jitter=1.5)
    now = 1000.0
    for _ in range(200):
        due = interval.next_after(now)
        assert 1008.5 <= due <= 1011.5
        assert due > now


def test_interval_rejects_invalid_bounds() -> None:
    """间隔与抖动必须是有限且满足大小关系的数值."""
    with pytest.raises(ValueError):
        Interval(0)
    with pytest.raises(ValueError):
        Interval(-1)
    with pytest.raises(ValueError):
        Interval(float("nan"))
    with pytest.raises(ValueError):
        Interval(float("inf"))
    with pytest.raises(TypeError):
        Interval(True)
    with pytest.raises(ValueError):
        Interval(1.0, jitter=-0.1)
    with pytest.raises(ValueError):
        Interval(1.0, jitter=1.0)
    with pytest.raises(ValueError):
        Interval(1.0).next_after(float("nan"))


def test_delay_fires_once() -> None:
    """一次性延时只返回一次触发时刻，之后为无穷大."""
    delay = Delay(0.25)
    assert not delay.fired
    assert delay.next_after(10.0) == pytest.approx(10.25)
    assert delay.fired
    assert math.isinf(delay.next_after(10.25))
    assert Delay(0.0).next_after(5.0) == pytest.approx(5.0)


def test_delay_rejects_invalid_bounds() -> None:
    """延时不能为负数或非有限值."""
    with pytest.raises(ValueError):
        Delay(-1)
    with pytest.raises(ValueError):
        Delay(float("nan"))
    with pytest.raises(ValueError):
        Delay(float("inf"))
    with pytest.raises(ValueError):
        Delay(1.0).next_after(float("nan"))


def test_cron_every_minute_is_strictly_after_now() -> None:
    """每分钟表达式返回严格晚于当前时刻的下一分钟."""
    cron = Cron("* * * * *", timezone="UTC")
    base = _ts(2024, 1, 1, 0, 0)
    assert cron.next_after(base) == pytest.approx(_ts(2024, 1, 1, 0, 1))
    assert cron.next_after(base + 30) == pytest.approx(_ts(2024, 1, 1, 0, 1))
    assert cron.expr == "* * * * *"
    assert cron.timezone == "UTC"
    assert isinstance(cron, Schedule)


def test_cron_step_range_and_list() -> None:
    """`*/n`、`a-b/n` 与逗号列表按预期组合."""
    cron = Cron("*/15 9-17/4,23 * * *", timezone="UTC")
    base = _ts(2024, 1, 1, 8, 7)
    assert cron.next_after(base) == pytest.approx(_ts(2024, 1, 1, 9, 0))
    assert cron.next_after(_ts(2024, 1, 1, 9, 0)) == pytest.approx(_ts(2024, 1, 1, 9, 15))
    assert cron.next_after(_ts(2024, 1, 1, 9, 45)) == pytest.approx(_ts(2024, 1, 1, 13, 0))
    assert cron.next_after(_ts(2024, 1, 1, 17, 45)) == pytest.approx(_ts(2024, 1, 1, 23, 0))


def test_cron_star_step_in_day_fields_uses_and_semantics() -> None:
    """日字段的 `*/n` 按 Vixie 视为通配：与受限星期做 AND，而不是 OR."""
    cron = Cron("0 0 */2 * 1", timezone="UTC")
    # 2024-01-08 是周一但日期为偶数，不满足 */2；下一次是 2024-01-15（周一且奇数）.
    assert cron.next_after(_ts(2024, 1, 2)) == pytest.approx(_ts(2024, 1, 15))


def test_cron_finds_feb_29_beyond_five_year_window() -> None:
    """2096 之后的下一个 2/29 在 2104：搜索窗口必须覆盖这种最长闰日间隔."""
    cron = Cron("0 0 29 2 *", timezone="UTC")
    assert cron.next_after(_ts(2096, 3, 1)) == pytest.approx(_ts(2104, 2, 29))


def test_cron_day_of_month_and_month() -> None:
    """跨月计算下一次日与月匹配."""
    cron = Cron("0 0 1 * *", timezone="UTC")
    assert cron.next_after(_ts(2024, 1, 15)) == pytest.approx(_ts(2024, 2, 1))
    cron = Cron("0 0 31 1 *", timezone="UTC")
    assert cron.next_after(_ts(2024, 1, 1)) == pytest.approx(_ts(2024, 1, 31))


def test_cron_sunday_zero_and_seven_are_equivalent() -> None:
    """星期字段 0 与 7 都表示周日."""
    sunday_zero = Cron("0 0 * * 0", timezone="UTC")
    sunday_seven = Cron("0 0 * * 7", timezone="UTC")
    base = _ts(2024, 1, 1)
    expected = _ts(2024, 1, 7)
    assert sunday_zero.next_after(base) == pytest.approx(expected)
    assert sunday_seven.next_after(base) == pytest.approx(expected)


def test_cron_day_of_month_and_weekday_use_or_semantics() -> None:
    """日与星期都受限时，任一字段命中即触发."""
    cron = Cron("0 0 1 * 1", timezone="UTC")
    # 2024-01-02 是周二；下一次周一为 2024-01-08，早于下一次 2 月 1 日.
    assert cron.next_after(_ts(2024, 1, 2)) == pytest.approx(_ts(2024, 1, 8))
    # 只有星期字段受限时只看星期.
    monday_only = Cron("0 0 * * 1", timezone="UTC")
    assert monday_only.next_after(_ts(2024, 1, 2)) == pytest.approx(_ts(2024, 1, 8))


def test_cron_weekday_range_including_seven() -> None:
    """包含 7 的星期范围仍能匹配周日."""
    cron = Cron("0 0 * * 5-7", timezone="UTC")
    # 2024-01-04 是周四，下一次匹配为周五 2024-01-05.
    assert cron.next_after(_ts(2024, 1, 4, 12)) == pytest.approx(_ts(2024, 1, 5))


def test_cron_timezone_changes_wall_clock_midnight() -> None:
    """显式时区按当地墙钟计算，而不是 UTC."""
    base = _ts(2024, 1, 1, 12, 0)
    utc = Cron("0 0 * * *", timezone="UTC")
    shanghai = Cron("0 0 * * *", timezone="Asia/Shanghai")
    assert utc.next_after(base) == pytest.approx(_ts(2024, 1, 2, 0, 0))
    assert shanghai.next_after(base) == pytest.approx(_ts(2024, 1, 1, 16, 0))


def test_cron_local_timezone_uses_system_wall_clock() -> None:
    """local 时区返回的本地墙钟字段为午夜."""
    base = datetime(2024, 6, 1, 12, 0).timestamp()
    due = Cron("0 0 * * *", timezone="local").next_after(base)
    local = datetime.fromtimestamp(due)
    assert (local.hour, local.minute) == (0, 0)
    assert due > base


def test_cron_handles_dst_fold_in_explicit_timezone() -> None:
    """显式时区下 DST 折叠的第二个 01:30 也能被计算到."""
    dst = "America/New_York"
    cron = Cron("30 1 3 11 *", timezone=dst)
    # 2024-11-03 01:30 EDT = 05:30 UTC；01:30 EST = 06:30 UTC.
    first = _ts(2024, 11, 3, 5, 30)
    second = _ts(2024, 11, 3, 6, 30)
    assert cron.next_after(_ts(2024, 11, 3, 5, 0)) == pytest.approx(first)
    assert cron.next_after(first) == pytest.approx(second)


def test_cron_dst_fold_keeps_absolute_time_order() -> None:
    """DST 折叠期间下一分钟仍按绝对时间排序，而不是先取第二个重复墙钟."""
    cron = Cron("* * * * *", timezone="America/New_York")
    # 2024-11-03 01:50 EDT = 05:50 UTC；绝对时间的下一分钟是 05:51 UTC，
    # 不是同一墙钟 01:50 的第二个实例 06:50 UTC.
    now = _ts(2024, 11, 3, 5, 50)
    assert cron.next_after(now) == pytest.approx(_ts(2024, 11, 3, 5, 51))


def test_cron_skips_nonexistent_dst_wall_time() -> None:
    """春季跳变不存在的墙钟时间被跳过."""
    cron = Cron("30 2 * * *", timezone="America/New_York")
    # 2024-03-10 02:30 不存在（直接跳到 03:30），下一次为 2024-03-11 02:30 EDT.
    due = cron.next_after(_ts(2024, 3, 10, 0, 0))
    ny = datetime.fromtimestamp(due, tz=ZoneInfo("America/New_York"))
    assert (ny.month, ny.day, ny.hour, ny.minute) == (3, 11, 2, 30)


def test_cron_returns_infinity_when_never_matches() -> None:
    """不存在的日期组合在搜索窗口内返回无穷大."""
    assert math.isinf(Cron("0 0 30 2 *", timezone="UTC").next_after(_ts(2024, 1, 1)))


@pytest.mark.parametrize(
    "expr",
    [
        "* * * *",
        "* * * * * *",
        "? * * * *",
        "* ? * * *",
        "* * ? * *",
        "* * * ? *",
        "* * * * ?",
        "60 * * * *",
        "* 24 * * *",
        "* * 0 * *",
        "* * 32 * *",
        "* * * 0 *",
        "* * * 13 *",
        "* * * * 8",
        "*/0 * * * *",
        "*/x * * * *",
        "5-1 * * * *",
        "a * * * *",
        "1,,2 * * * *",
    ],
)
def test_cron_rejects_invalid_expressions(expr: str) -> None:
    """非法字段、越界值与不支持的扩展语法在构造期拒绝."""
    with pytest.raises(ValueError):
        Cron(expr, timezone="UTC")


def test_cron_rejects_invalid_timezone_and_now() -> None:
    """未知时区与非有限当前时刻在构造/调用期拒绝."""
    with pytest.raises(ValueError):
        Cron("* * * * *", timezone="Mars/Olympus")
    with pytest.raises(ValueError):
        Cron("* * * * *", timezone="")
    with pytest.raises(ValueError):
        Cron("* * * * *", timezone="UTC").next_after(float("nan"))
