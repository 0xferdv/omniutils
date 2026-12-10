#!/usr/bin/python3

# @Author : 0xfe
# @File   : rate_limit.py
# @Time   : 2026/12/05

"""进程内令牌桶限流.

桶状态用 `threading.Lock` 保护，临界区不含 await，
同步与异步装饰器可以共享同一套配额语义.
依赖方向：只依赖标准库；`wraps.resilience` 在其上包装装饰器，
本模块不感知调用方，也不负责分布式配额.
关键取舍：按需惰性补充令牌而不是后台线程定时补充，
没有常驻线程与额外唤醒，空闲桶不消耗 CPU.
"""

from __future__ import annotations

import time
from threading import Lock

from omniutils.infra._fork import register_fork_reset
from omniutils.utils.validation import require_int, require_number


class RateLimitError(RuntimeError):
    """未等待限流（block=False）且超过配额时抛出.

    继承 `RuntimeError`：限流属于运行时流量状态，不是参数错误；
    调用方可捕获它并决定降级、排队或返回 429.
    `block=True` 时不会抛出，而是等待到令牌可用.
    设计逻辑：限流失败不是配置错误，因此不复用 `ValueError`；
    单独的类型让调用方能把“流量超限”与真实业务异常区分开.
    """


class TokenBucket:
    """令牌桶：容量 capacity，以 rate 个/秒的速度补充，线程安全.

    设计逻辑：桶不启动后台补充线程，每次 `acquire` 按距上次访问的时间差
    惰性补充令牌；空闲桶因此不产生任何 CPU 或线程开销.
    容量允许短时突发 `capacity` 次，长期平均速率由 `rate` 约束.
    状态由一把锁保护，临界区只有算术，没有 I/O 或 await.
    """

    def __init__(self, calls: int, period: float) -> None:
        """初始化令牌桶.

        构造时桶是满的：允许调用方在空闲后立即突发 `calls` 次.
        速率由 `calls / period` 推导，不单独接受 rate 参数，
        避免“容量与窗口”和“每秒速率”两套配置互相矛盾.
        设计逻辑：容量与速率在构造期一次性推导，
        运行期不再重新计算，`acquire` 只做增量补充.

        Args:
            calls (int): 桶容量，也是每个 period 允许的调用次数.
            period (float): 从空桶补满所需秒数.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ValueError: `calls` 不是整数、为布尔值或小于 1，或 `period` 不是有限正数.

        设计逻辑：`NaN` 会让区间比较全部为假，`inf` 会让补充速率为 0，
        两者都会让限流静默失效或在取不到令牌时除零；因此在构造期拒绝.
        """
        capacity = require_int(calls, "TokenBucket.calls", minimum=1)
        seconds = require_number(
            period,
            "TokenBucket.period",
            minimum=0,
            exclusive_min=True,
        )
        self._capacity = float(capacity)
        self._rate = capacity / seconds
        self._tokens = float(capacity)
        self._updated = time.monotonic()
        self._lock = Lock()
        register_fork_reset(self)

    def _reset_after_fork(self) -> None:
        """fork 后在子进程里重建锁，令牌状态按写时复制保留.

        Returns:
            None: 无返回值.

        设计逻辑：单调时钟跨 fork 连续，剩余令牌与补充时间点可以继续使用；
        只需替换可能在 fork 瞬间被父进程其它线程持有的锁.
        """
        self._lock = Lock()

    def acquire(self) -> float:
        """尝试取一个令牌.

        设计逻辑：令牌不足时不扣减、不阻塞，而是返回所需等待秒数，
        由调用方决定 sleep 后重试（block=True）或直接失败（block=False）.
        这样桶本身不依赖 asyncio 或线程调度，同步与异步路径可共用.
        返回值大于 0 时令牌数量保持不变，多个等待者不会互相偷取配额.

        Returns:
            float: 0 表示已取到令牌（可立即执行）；
                大于 0 表示还需等待的秒数，此时不会扣减令牌.
        """
        with self._lock:
            now = time.monotonic()
            self._tokens = min(
                self._capacity,
                self._tokens + (now - self._updated) * self._rate,
            )
            self._updated = now
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return 0.0
            return (1.0 - self._tokens) / self._rate


__all__ = ("RateLimitError", "TokenBucket")
