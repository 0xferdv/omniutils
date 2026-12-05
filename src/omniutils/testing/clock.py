#!/usr/bin/python3

# @Author : 0xfe
# @File   : clock.py
# @Time   : 2026/12/05

"""测试用可控时钟.

`FakeClock` 同时维护单调时钟与墙钟：`sleep()` 只推进数值，不真实等待；
`advance()` 推进两者，`advance_monotonic()` / `advance_wall()` 可单独推进，
便于覆盖“系统时间被校准”或“业务只依赖单调时钟”的场景.
所有读写都在同一把锁内完成，可安全注入多线程被测代码.
设计取舍：不实现 `time` 模块的完整替换，也不依赖 freezegun 等第三方库；
测试通过 `monkeypatch.setattr(time, "sleep", clock.sleep)` 等方式按需注入.
"""

from __future__ import annotations

import math
import threading


class FakeClock:
    """线程安全的可控时钟.

    Args:
        monotonic (float, optional): 初始单调时间，默认 0.0.
        wall (float, optional): 初始墙钟时间（秒级时间戳），默认 0.0.

    Raises:
        ValueError: 初始值不是有限非负数.

    设计逻辑：单调与墙钟分开存储，避免“业务只看 elapsed”的测试被任意墙钟起点污染；
    需要模拟墙钟回拨时，调用方可以只把墙钟往回拨，而单调时钟保持单调.
    """

    def __init__(self, *, monotonic: float = 0.0, wall: float = 0.0) -> None:
        self._lock = threading.Lock()
        self._monotonic = _require_seconds(monotonic, "monotonic")
        self._wall = _require_seconds(wall, "wall")

    def monotonic(self) -> float:
        """返回当前单调时间.

        Returns:
            float: 自创建以来累计推进的单调秒数.

        设计逻辑：读取也走锁，保证多线程看到完整快照，不会读到推进中的中间值.
        """
        with self._lock:
            return self._monotonic

    def wall(self) -> float:
        """返回当前墙钟时间.

        Returns:
            float: 当前墙钟秒数，可被单独推进或回拨.

        设计逻辑：与 `monotonic()` 同样在锁内读取，便于替换 `time.time()`.
        """
        with self._lock:
            return self._wall

    def time(self) -> float:
        """`wall()` 的别名，便于直接替换 `time.time`.

        Returns:
            float: 当前墙钟秒数.

        设计逻辑：`time.time()` 是常见注入点，单独提供同名方法可减少测试样板代码.
        """
        return self.wall()

    def sleep(self, seconds: float) -> None:
        """只推进时钟，不真实等待.

        Args:
            seconds (float): 要“睡眠”的秒数，必须为非负有限数.

        Raises:
            TypeError: 秒数不是数值或为布尔值.
            ValueError: 秒数为负数或非有限数.

        设计逻辑：同时推进单调与墙钟，符合真实 `time.sleep()` 对两种时间的影响；
        不释放 GIL、不调用系统调用，因此测试可以确定性执行.
        """
        amount = _require_seconds(seconds, "sleep")
        with self._lock:
            self._monotonic += amount
            self._wall += amount

    def advance(self, seconds: float) -> None:
        """同时推进单调时钟与墙钟.

        Args:
            seconds (float): 推进秒数，必须为非负有限数.

        Raises:
            TypeError: 秒数不是数值或为布尔值.
            ValueError: 秒数为负数或非有限数.

        设计逻辑：与 `sleep()` 等价，但命名更明确地表达“测试主动推进”的意图.
        """
        self.sleep(seconds)

    def advance_monotonic(self, seconds: float) -> None:
        """只推进单调时钟.

        Args:
            seconds (float): 推进秒数，必须为非负有限数.

        Raises:
            TypeError: 秒数不是数值或为布尔值.
            ValueError: 秒数为负数或非有限数.

        设计逻辑：用于模拟“只观察 elapsed”的超时与退避逻辑，
        不受墙钟变化影响.
        """
        amount = _require_seconds(seconds, "seconds")
        with self._lock:
            self._monotonic += amount

    def advance_wall(self, seconds: float) -> None:
        """只推进墙钟；`seconds` 为负时表示回拨.

        Args:
            seconds (float): 推进秒数，可为负数以模拟系统时间回拨，
                但结果必须保持非负且有限.

        Raises:
            TypeError: 秒数不是数值或为布尔值.
            ValueError: 秒数非有限，或推进后墙钟为负数.

        设计逻辑：允许负值是为了覆盖时间回拨；单调时钟不受影响，
        这样能区分“墙钟回拨”和“真实时间流逝”.
        """
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
            raise TypeError(f"seconds must be a number; got {type(seconds).__name__}")
        amount = float(seconds)
        if not math.isfinite(amount):
            raise ValueError("seconds must be a finite number")
        with self._lock:
            new_wall = self._wall + amount
            if new_wall < 0:
                raise ValueError("wall clock must not become negative")
            self._wall = new_wall


def _require_seconds(value: float, where: str) -> float:
    """校验秒数参数为非负有限数.

    Args:
        value (float): 待校验的秒数.
        where (str): 报错里的参数名.

    Returns:
        float: 转换后的浮点秒数.

    Raises:
        TypeError: 不是数值或为布尔值.
        ValueError: 非有限数或负数.

    设计逻辑：`bool` 是 `int` 子类，但 `True` 作为秒数没有意义，因此显式排除；
    NaN 参与比较会绕过下界判断，也必须单独拒绝.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{where} must be a number; got {type(value).__name__}")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{where} must be a finite number")
    if number < 0:
        raise ValueError(f"{where} must not be negative")
    return number


__all__ = ("FakeClock",)
