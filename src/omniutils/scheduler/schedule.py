#!/usr/bin/python3

# @Author : 0xfe
# @File   : schedule.py
# @Time   : 2026/12/05

"""任务调度的时间表达式：固定间隔、一次性延时与 5 字段 Cron.

职责：只负责计算“下一次触发时间戳”，不持有线程、不执行任务、不做持久化.
依赖方向：只依赖标准库；调度器与测试都可以直接使用这些对象.
关键取舍：`Interval` / `Delay` 用单调时钟，`Cron` 用墙钟；调度器按类型分别
传入对应的时钟，因此同一个调度器可以混合运行两类任务.
Cron 的星期字段沿用传统协议：`0` 表示周日，`7` 也接受并归一为周日；
不接受 Quartz 风格的 `?`、`L`、`W`、`#` 等扩展语法.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, tzinfo
from typing import Final, Protocol, runtime_checkable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# 抖动使用独立的伪随机源，避免与业务代码共享全局随机状态.
# 抖动只影响触发时间，不用于任何安全用途.
_RNG: Final[random.Random] = random.Random()  # noqa: S311 - jitter only, not security-sensitive

# Cron 向前搜索的上限：9 年.
# 闰日表达式（如 2 月 29 日）在 2096 之后的下一次是 2104，间隔接近 8 年；
# 5 年窗口会把合法表达式误判为永不触发.
_MAX_SEARCH_DAYS: Final[int] = 366 * 9

# Cron 表达式的字段数量与星期归一值.
_CRON_FIELD_COUNT: Final[int] = 5
_SUNDAY_AS_SEVEN: Final[int] = 7

# 调度器用来避免同一时间戳反复触发的最小间隔.
MIN_RESCHEDULE: Final[float] = 1e-6


@runtime_checkable
class Schedule(Protocol):
    """调度时间表达式协议.

    实现方只需提供 `next_after(now)`：给定当前时刻，返回下一次触发的时刻.
    时刻的语义由实现决定：`Interval` / `Delay` 解释为单调时钟，
    `Cron` 解释为 POSIX 墙钟时间戳；调度器通过 `uses_wall_clock` 属性选择时钟.
    """

    def next_after(self, now: float) -> float:
        """计算下一次触发时刻.

        Args:
            now (float): 当前时刻，语义与该实现使用的时钟一致.

        Returns:
            float: 严格大于 `now` 的下一次触发时刻；不支持时返回 `inf`.
        """
        ...


def _require_number(
    value: float,
    where: str,
    *,
    minimum: float = 0.0,
    exclusive_min: bool = False,
) -> float:
    """校验有限数值参数.

    Args:
        value (float): 待校验的值，允许 `int` 或 `float`.
        where (str): 报错里的字段位置.
        minimum (float, optional): 允许的最小值，默认 0.
        exclusive_min (bool, optional): `True` 表示最小值本身不允许取到.

    Returns:
        float: 原值的浮点形式.

    Raises:
        TypeError: 不是数值或为 `bool`.
        ValueError: 非有限值或越界.

    设计逻辑：时间参数会直接参与定时计算，`NaN` / `inf` 会让等待逻辑失控；
    `bool` 是 `int` 的子类，但在时间参数上没有意义，因此一并拒绝.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{where} must be a finite number; got {value!r}")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{where} must be finite; got {result!r}")
    if exclusive_min:
        if result <= minimum:
            raise ValueError(f"{where} must be greater than {minimum:g}; got {result:g}")
    elif result < minimum:
        raise ValueError(f"{where} must be at least {minimum:g}; got {result:g}")
    return result


class Interval:
    """固定间隔调度，可选正负抖动.

    设计逻辑：这是“上一次触发之后再过 N 秒”，不是固定频率；
    调度线程被阻塞或时间跳跃时不会补跑历史触发，下一次从实际时刻重新计算.
    抖动在 `[-jitter, +jitter]` 内均匀取值，并要求 `jitter < seconds`，
    保证返回值始终严格大于 `now`，不会产生零间隔的忙循环.
    """

    uses_wall_clock: bool = False

    __slots__ = ("_jitter", "_seconds")

    def __init__(self, seconds: float, *, jitter: float = 0.0) -> None:
        """构造固定间隔表达式.

        Args:
            seconds (float): 基础间隔秒数，必须大于 0.
            jitter (float, optional): 抖动幅度秒数，默认 0；必须非负且小于 `seconds`.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ValueError: `seconds` 或 `jitter` 非有限值、`seconds <= 0`、
                `jitter < 0`，或 `jitter >= seconds`.
        """
        self._seconds = _require_number(seconds, "Interval seconds", exclusive_min=True)
        self._jitter = _require_number(jitter, "Interval jitter")
        if self._jitter >= self._seconds:
            raise ValueError(
                f"Interval jitter must be smaller than seconds; got jitter={self._jitter:g}, seconds={self._seconds:g}"
            )

    @property
    def seconds(self) -> float:
        """基础间隔秒数.

        Returns:
            float: 构造时传入的 `seconds`.
        """
        return self._seconds

    @property
    def jitter(self) -> float:
        """抖动幅度秒数.

        Returns:
            float: 构造时传入的 `jitter`.
        """
        return self._jitter

    def next_after(self, now: float) -> float:
        """返回 `now` 之后的一个间隔时刻.

        Args:
            now (float): 当前单调时钟读数.

        Returns:
            float: `now + seconds` 加上随机抖动后的时刻，严格大于 `now`.

        Raises:
            ValueError: `now` 不是有限数值.
        """
        current = _require_number(now, "Interval now")
        if self._jitter == 0.0:
            return current + self._seconds
        # 抖动只用于打散触发时间，不用于安全场景.
        offset = _RNG.uniform(-self._jitter, self._jitter)
        return current + self._seconds + offset


class Delay:
    """一次性延时调度.

    设计逻辑：第一次 `next_after` 返回 `now + seconds` 并标记已触发，
    之后一律返回 `inf`；调度器看到 `inf` 会移除任务.
    对象内部有可变状态，设计上只由调度线程或测试单线程调用，
    不应跨线程并发调用同一个 `Delay` 实例.
    """

    uses_wall_clock: bool = False

    __slots__ = ("_fired", "_seconds")

    def __init__(self, seconds: float) -> None:
        """构造一次性延时表达式.

        Args:
            seconds (float): 延时秒数，必须大于等于 0 且有限.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ValueError: `seconds` 非有限值或小于 0.
        """
        self._seconds = _require_number(seconds, "Delay seconds")
        self._fired = False

    @property
    def seconds(self) -> float:
        """延时秒数.

        Returns:
            float: 构造时传入的 `seconds`.
        """
        return self._seconds

    @property
    def fired(self) -> bool:
        """是否已经计算过触发时刻.

        Returns:
            bool: 已触发为 `True`；此时后续 `next_after` 返回 `inf`.
        """
        return self._fired

    def next_after(self, now: float) -> float:
        """返回唯一一次触发时刻.

        Args:
            now (float): 当前单调时钟读数.

        Returns:
            float: 首次调用返回 `now + seconds`；之后返回 `inf`.

        Raises:
            ValueError: `now` 不是有限数值.
        """
        current = _require_number(now, "Delay now")
        if self._fired:
            return math.inf
        self._fired = True
        return current + self._seconds


@dataclass(frozen=True)
class _CronField:
    """解析后的单个 Cron 字段.

    Args:
        allowed (frozenset[int]): 允许的取值集合，星期字段已把 7 归一为 0.
        wildcard (bool): 原始文本是否以 `*` 开头；用于日与星期字段的 OR 语义.
            `*/n` 同样算通配：Vixie cron 以字段首字符是否为 `*` 设置
            DOM_STAR / DOW_STAR，`*/2` 并不参与“两字段都受限”的 OR 判断.

    设计逻辑：只保留调度需要的集合与通配标记；
    解析期完成范围、步长与取值下限校验，运行期只做集合成员判断.
    """

    allowed: frozenset[int]
    wildcard: bool


def _parse_cron_field(
    text: str,
    where: str,
    minimum: int,
    maximum: int,
    *,
    sunday_as_seven: bool = False,
) -> _CronField:
    """解析一个 Cron 字段.

    Args:
        text (str): 字段文本，如 `*`、`*/5`、`1-9/2`、`1,3,5`.
        where (str): 报错里的字段位置.
        minimum (int): 字段允许的最小值.
        maximum (int): 字段允许的最大值.
        sunday_as_seven (bool, optional): 是否把星期字段的 7 归一为 0，默认否.

    Returns:
        _CronField: 允许值集合与通配标记.

    Raises:
        ValueError: 字段为空、含 `?`、步长为 0、范围反向或取值越界.

    设计逻辑：支持 `*`、`*/n`、`a-b`、`a-b/n`、单值与逗号列表；
    `a/n` 按“从 a 到字段上限、步长 n”解释，便于与常见 crontab 迁移.
    非数字扩展（`?`、`L`、`W`、`#`）直接拒绝，避免静默按错误语义运行.
    """
    if not text:
        raise ValueError(f"Cron {where} field is empty")
    if "?" in text:
        raise ValueError(f"Cron {where} field does not accept '?'; use '*' to mean every value")
    wildcard = text.startswith("*")
    values: set[int] = set()
    for part in text.split(","):
        if not part:
            raise ValueError(f"Cron {where} field has an empty list item: {text!r}")
        base, separator, step_text = part.partition("/")
        step = 1
        if separator:
            if not step_text.isdigit():
                raise ValueError(f"Cron {where} field has invalid step: {part!r}")
            step = int(step_text)
            if step <= 0:
                raise ValueError(f"Cron {where} field step must be greater than 0: {part!r}")
        if base == "*":
            start, end = minimum, maximum
        elif "-" in base:
            start_text, _, end_text = base.partition("-")
            if not start_text.isdigit() or not end_text.isdigit():
                raise ValueError(f"Cron {where} field has invalid range: {part!r}")
            start, end = int(start_text), int(end_text)
            if start > end:
                raise ValueError(f"Cron {where} field range is reversed: {part!r}")
        else:
            if not base.isdigit():
                raise ValueError(f"Cron {where} field has unsupported syntax: {part!r}")
            start = int(base)
            end = maximum if separator else start
        if start < minimum or end > maximum or start > end:
            raise ValueError(f"Cron {where} field value out of range [{minimum}, {maximum}]: {part!r}")
        for value in range(start, end + 1, step):
            values.add(0 if sunday_as_seven and value == _SUNDAY_AS_SEVEN else value)
    if not values:
        raise ValueError(f"Cron {where} field matches no value: {text!r}")
    return _CronField(allowed=frozenset(values), wildcard=wildcard)


def _resolve_timezone(name: str) -> tzinfo | None:
    """解析 Cron 时区.

    Args:
        name (str): `local` 或 `zoneinfo` 支持的 IANA 时区名，如 `UTC`、`Asia/Shanghai`.

    Returns:
        tzinfo | None: 显式时区对象；`local` 返回 `None`，表示使用系统本地时间.

    Raises:
        ValueError: 时区名为空、类型不对或无法解析.

    设计逻辑：`local` 返回 `None`，由 `datetime` 使用系统本地时间；
    `UTC` 直接映射到 `datetime.UTC`，不依赖系统是否安装 IANA 数据.
    其他名称交给 `zoneinfo`，未知名称在构造期失败，而不是等到第一次触发.
    """
    if not isinstance(name, str) or not name:
        raise ValueError(f"Cron timezone must be a non-empty string; got {name!r}")
    if name.lower() == "local":
        return None
    if name.upper() == "UTC":
        return UTC
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError) as err:
        raise ValueError(
            f"Cron timezone is unknown: {name!r}; on Windows install the 'tzdata' package for IANA zones"
        ) from err


def _cron_weekday(value: datetime) -> int:
    """把 Python 的星期编号转换为 Cron 编号.

    Args:
        value (datetime): 任意日期时间.

    Returns:
        int: Cron 星期编号，0 表示周日，1 表示周一，…，6 表示周六.
    """
    return (value.weekday() + 1) % 7


class Cron:
    """5 字段 Cron 表达式，支持时区与常用范围/步长语法.

    字段顺序为：分 时 日 月 周.
    星期字段 `0` 与 `7` 都表示周日；日字段与星期字段都受限时按 OR 匹配
    （任一字段命中即触发），与常见 Vixie cron 行为一致.
    时区为 `local` 时使用系统本地时间；否则使用 `zoneinfo` 的 IANA 时区.
    显式时区下会同时检查 DST 折叠的两次墙钟时刻；
    本地时区受标准库限制，只按系统 `mktime` 的默认折叠值计算.
    """

    uses_wall_clock: bool = True

    __slots__ = (
        "_day_of_month",
        "_day_of_week",
        "_expr",
        "_hour",
        "_minute",
        "_month",
        "_timezone_name",
        "_tz",
    )

    def __init__(self, expr: str, *, timezone: str = "local") -> None:
        """解析 Cron 表达式.

        Args:
            expr (str): 5 个空白分隔的字段：分 时 日 月 周.
            timezone (str, optional): `local` 或 IANA 时区名，默认 `local`.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ValueError: 字段数量不是 5、任一字段语法/范围非法、
                或不接受 `?` 扩展语法、时区名无法解析.

        设计逻辑：所有解析与校验在构造期完成；运行期只做整数集合判断，
        因此每次计算下一次触发都不会重新解析文本.
        """
        if not isinstance(expr, str) or not expr.strip():
            raise ValueError("Cron expr must be a non-empty string")
        fields = expr.split()
        if len(fields) != _CRON_FIELD_COUNT:
            raise ValueError(
                f"Cron expr must have exactly {_CRON_FIELD_COUNT} fields "
                f"(minute hour day month weekday); got {len(fields)}"
            )
        minute_text, hour_text, day_text, month_text, weekday_text = fields
        self._minute = _parse_cron_field(minute_text, "minute", 0, 59)
        self._hour = _parse_cron_field(hour_text, "hour", 0, 23)
        self._day_of_month = _parse_cron_field(day_text, "day-of-month", 1, 31)
        self._month = _parse_cron_field(month_text, "month", 1, 12)
        self._day_of_week = _parse_cron_field(
            weekday_text,
            "day-of-week",
            0,
            7,
            sunday_as_seven=True,
        )
        self._expr = expr
        self._timezone_name = timezone
        self._tz = _resolve_timezone(timezone)

    @property
    def expr(self) -> str:
        """构造时传入的原始表达式.

        Returns:
            str: 未经重排的表达式文本.
        """
        return self._expr

    @property
    def timezone(self) -> str:
        """构造时的时区名.

        Returns:
            str: `local` 或 IANA 时区名.
        """
        return self._timezone_name

    def _day_matches(self, value: datetime) -> bool:
        """判断日期是否满足日与星期字段.

        Args:
            value (datetime): 待判断的墙钟时间.

        Returns:
            bool: 是否匹配.

        设计逻辑：两个字段都受限（均不以 `*` 开头）时取 OR；
        任一字段以 `*` 开头（含 `*/n`）时取 AND——`*/n` 的允许集合仍会过滤，
        与 Vixie cron 的 DOM_STAR / DOW_STAR 语义一致.
        """
        day_of_month = value.day in self._day_of_month.allowed
        day_of_week = _cron_weekday(value) in self._day_of_week.allowed
        if self._day_of_month.wildcard or self._day_of_week.wildcard:
            return day_of_month and day_of_week
        return day_of_month or day_of_week

    def _candidate_timestamps(self, value: datetime) -> list[float]:
        """把墙钟候选时间转换为时间戳，处理显式时区的 DST 折叠.

        Args:
            value (datetime): 不带时区的墙钟时间，例如 `2024-01-01 00:00`.

        Returns:
            list[float]: 该墙钟时刻对应的时间戳；DST 折叠时可能有两条，
                按升序去重.

        设计逻辑：显式时区下同时计算 `fold=0` 与 `fold=1`；
        春季跳变导致墙钟时间不存在时，后续 `_is_represented` 会过滤掉.
        `local` 时区只能依赖平台 `mktime`：它的 `fold` 处理不可移植，
        因此折叠的重复墙钟时刻只产生一个候选，由平台选择其中一次触发.
        """
        if self._tz is None:
            return [value.timestamp()]
        first = value.replace(tzinfo=self._tz)
        first_ts = first.timestamp()
        second_ts = first.replace(fold=1).timestamp()
        if second_ts == first_ts:
            return [first_ts]
        return sorted((first_ts, second_ts))

    def _is_represented(self, value: datetime, timestamp: float) -> bool:
        """确认时间戳在对应时区下确实对应该墙钟字段.

        Args:
            value (datetime): 候选墙钟时间.
            timestamp (float): 候选时间戳.

        Returns:
            bool: 往返转换后年月日时分一致为 `True`.

        设计逻辑：DST 春季跳变时某些墙钟时间不存在，`datetime.timestamp()`
        会给出另一个实际时刻；用往返检查把这些候选剔除.
        `local` 时区同样做往返检查，避免平台 `mktime` 把不存在的本地时间
        静默映射成偏移后的时刻；但它不枚举折叠的两个候选.
        """
        if self._tz is None:
            actual = datetime.fromtimestamp(timestamp)
        else:
            actual = datetime.fromtimestamp(timestamp, tz=self._tz)
        return (
            actual.year,
            actual.month,
            actual.day,
            actual.hour,
            actual.minute,
        ) == (value.year, value.month, value.day, value.hour, value.minute)

    def next_after(self, now: float) -> float:
        """计算严格晚于 `now` 的下一次触发时间戳.

        Args:
            now (float): POSIX 墙钟时间戳.

        Returns:
            float: 下一次触发时间戳；搜索窗口（9 年）内没有匹配时返回 `inf`.

        Raises:
            ValueError: `now` 不是有限数值.

        设计逻辑：从 `now` 所在本地日期开始逐日检查，命中日期后再遍历
        小时与分钟集合；这与逐分钟扫描相比把最常见的年/月级表达式
        从数十万次迭代降到数千次. 不补跑 `now` 之前的历史触发.
        """
        current = _require_number(now, "Cron now")
        start = datetime.fromtimestamp(current, tz=self._tz)
        start_date = start.date()
        for day_offset in range(_MAX_SEARCH_DAYS):
            day = start_date + timedelta(days=day_offset)
            probe = datetime(day.year, day.month, day.day)
            if day.month not in self._month.allowed:
                continue
            if not self._day_matches(probe):
                continue
            best: float | None = None
            for hour in sorted(self._hour.allowed):
                for minute in sorted(self._minute.allowed):
                    wall = datetime(day.year, day.month, day.day, hour, minute)
                    for timestamp in self._candidate_timestamps(wall):
                        if timestamp <= current or not self._is_represented(wall, timestamp):
                            continue
                        if best is None or timestamp < best:
                            best = timestamp
            if best is not None:
                return best
        return math.inf


__all__ = ("MIN_RESCHEDULE", "Cron", "Delay", "Interval", "Schedule")
