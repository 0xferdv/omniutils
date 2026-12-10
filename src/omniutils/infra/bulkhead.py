#!/usr/bin/python3

# @Author : 0xfe
# @File   : bulkhead.py
# @Time   : 2026/12/05

"""并发隔离（Bulkhead）：限制单个下游的并发与等待者数量.

与熔断互补：熔断看失败率，隔离看并发度。下游变慢时先由隔离挡住无限排队，
避免一个依赖耗尽进程的线程或事件循环名额。
依赖方向：只依赖标准库；`client` 与 `wraps` 可以复用，本模块不感知具体协议。
关键取舍：同步实现用条件变量，异步实现用 `asyncio.Condition`；
等待者数量与并发数都有上限，超过上限立即失败而不是继续堆积。
"""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from threading import Condition

from omniutils.infra._fork import register_fork_reset


class BulkheadFullError(RuntimeError):
    """并发名额不足且等待策略无法继续时抛出.

    继承 `RuntimeError`：这是运行时容量状态，不是参数错误；
    调用方可以捕获后降级、返回 429 或快速失败。
    等待超时与等待者已满都使用该类型，具体原因写在消息与统计计数里。
    设计逻辑：与 `RateLimitError` 保持同类语义，
    让调用方能把“容量不足”与真实业务异常分开处理。
    """


@dataclass(frozen=True)
class BulkheadStats:
    """并发隔离的不可变快照.

    Args:
        active (int): 当前已占用名额.
        waiting (int): 当前等待中的调用数.
        max_concurrency (int): 并发上限.
        max_waiters (int): 等待者上限.
        accepted (int): 创建以来成功获得名额的次数.
        rejected (int): 因等待者已满或不允许等待而拒绝的次数.
        timed_out (int): 等待超时的次数.

    Attributes:
        active (int): 当前已占用名额.
        waiting (int): 当前等待中的调用数.
        max_concurrency (int): 并发上限.
        max_waiters (int): 等待者上限.
        accepted (int): 创建以来成功获得名额的次数.
        rejected (int): 因等待者已满或不允许等待而拒绝的次数.
        timed_out (int): 等待超时的次数.

    设计逻辑：快照在锁内一次性复制，调用方拿到后可以安全跨线程传递；
    `rejected` 与 `timed_out` 分开计数，便于判断是容量配置过小还是下游变慢。
    """

    active: int
    waiting: int
    max_concurrency: int
    max_waiters: int
    accepted: int
    rejected: int
    timed_out: int


def _validate_limits(max_concurrency: int, max_waiters: int, wait_timeout: float) -> None:
    """校验并发、等待者与超时参数.

    Args:
        max_concurrency (int): 并发上限.
        max_waiters (int): 等待者上限.
        wait_timeout (float): 单个等待者的超时秒数.

    Raises:
        ValueError: 任一参数越界或不是有限值.

    设计逻辑：所有上限在构造期固定，运行期不再修改，
    避免改配置与并发调用之间出现不可解释的状态。
    """
    if isinstance(max_concurrency, bool) or not isinstance(max_concurrency, int) or max_concurrency < 1:
        raise ValueError(f"max_concurrency must be a positive integer; got {max_concurrency!r}")
    if isinstance(max_waiters, bool) or not isinstance(max_waiters, int) or max_waiters < 0:
        raise ValueError(f"max_waiters must be a non-negative integer; got {max_waiters!r}")
    if not math.isfinite(wait_timeout) or wait_timeout < 0:
        raise ValueError(f"wait_timeout must be a finite non-negative number; got {wait_timeout!r}")


class Bulkhead:
    """同步并发隔离.

    设计逻辑：用一把条件变量同时保护并发数、等待者数与计数器；
    等待者只在条件变量上阻塞，不持有业务锁，也不在锁内执行用户代码。
    拿到名额后立即释放锁，业务代码在锁外运行，退出时由 `finally` 归还名额。
    """

    def __init__(
        self,
        max_concurrency: int,
        *,
        max_waiters: int = 0,
        wait_timeout: float = 0.0,
    ) -> None:
        """初始化同步并发隔离.

        Args:
            max_concurrency (int): 同时执行的上限，必须 >= 1.
            max_waiters (int, optional): 允许排队的等待者上限，默认 0 表示不排队.
            wait_timeout (float, optional): 单个等待者最长等待秒数，默认 0 表示不等待.
                只有 `max_waiters > 0` 且 `wait_timeout > 0` 时才会真正排队.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ValueError: 并发数为非正整数、等待者数为负，或超时为负/非有限值.

        设计逻辑：默认“不排队、立即失败”，让过载尽早暴露；
        需要平滑突发时显式设置等待者与超时，避免默认配置悄悄把请求堆在内存里.
        """
        _validate_limits(max_concurrency, max_waiters, wait_timeout)
        self._max_concurrency = max_concurrency
        self._max_waiters = max_waiters
        self._wait_timeout = wait_timeout
        self._condition = Condition()
        self._active = 0
        self._waiting = 0
        self._accepted = 0
        self._rejected = 0
        self._timed_out = 0
        register_fork_reset(self)

    def _reset_after_fork(self) -> None:
        """fork 后在子进程里重建条件变量并归还继承的并发名额.

        Returns:
            None: 无返回值.

        设计逻辑：父进程其它线程持有的名额不会随 fork 进入子进程的等待队列，
        继续保留计数会让子进程永久少掉这些名额；累计计数属于历史统计，保留.
        """
        self._condition = Condition()
        self._active = 0
        self._waiting = 0

    @contextmanager
    def acquire(self) -> Iterator[None]:
        """占用一个并发名额，离开上下文时自动归还.

        设计逻辑：名额在 `yield` 前获取，业务代码在锁外执行；
        `finally` 保证异常、取消或提前返回都会归还名额。
        等待超时与等待者已满都抛 `BulkheadFullError`，由调用方决定降级方式.

        Returns:
            Iterator[None]: 上下文管理器，进入后持有名额.

        Raises:
            BulkheadFullError: 等待者已满、未配置等待，或等待超时.
        """
        self._acquire_slot()
        try:
            yield
        finally:
            with self._condition:
                self._active -= 1
                # 用 notify_all 而不是 notify：被唤醒的等待者可能刚好超时，
                # 单个通知会被“用掉”而其它等待者继续睡，导致空闲名额无人接手.
                self._condition.notify_all()

    def _acquire_slot(self) -> None:
        """在条件变量内获取名额，调用方不应在持锁状态执行用户代码."""
        with self._condition:
            if self._active < self._max_concurrency:
                self._active += 1
                self._accepted += 1
                return
            if self._max_waiters == 0 or self._waiting >= self._max_waiters:
                self._rejected += 1
                raise BulkheadFullError(
                    f"bulkhead is full: {self._active}/{self._max_concurrency} active, "
                    f"{self._waiting}/{self._max_waiters} waiting",
                )
            self._waiting += 1
            try:
                if self._wait_timeout <= 0:
                    # 从未等待过的调用属于“不允许等待”的拒绝，不是等待超时.
                    self._rejected += 1
                    raise BulkheadFullError("bulkhead has no free slot and wait_timeout is 0")
                deadline = time.monotonic() + self._wait_timeout
                while self._active >= self._max_concurrency:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._timed_out += 1
                        # 本次 wait 可能刚好消费了一个通知后才超时；把机会转发给
                        # 其它等待者，避免空闲名额在所有人睡着时被搁置.
                        self._condition.notify_all()
                        raise BulkheadFullError(
                            f"bulkhead wait timed out after {self._wait_timeout:g}s",
                        )
                    self._condition.wait(remaining)
                self._active += 1
                self._accepted += 1
            finally:
                self._waiting -= 1

    def stats(self) -> BulkheadStats:
        """返回当前并发隔离快照.

        Returns:
            BulkheadStats: 同一时刻的并发数、等待数与累计计数.

        设计逻辑：所有字段在同一把锁内读取，快照内部自洽；
        `accepted`、`rejected`、`timed_out` 从创建起累计，不随空闲归零.
        """
        with self._condition:
            return BulkheadStats(
                active=self._active,
                waiting=self._waiting,
                max_concurrency=self._max_concurrency,
                max_waiters=self._max_waiters,
                accepted=self._accepted,
                rejected=self._rejected,
                timed_out=self._timed_out,
            )


class AsyncBulkhead:
    """异步并发隔离.

    设计逻辑：用 `asyncio.Condition` 保护并发数与等待者数；
    等待通过 `asyncio.wait_for` 施加超时，取消等待不会占用名额。
    实例与 `asyncio.Condition` 一样绑定单个事件循环，不应跨循环复用.
    """

    def __init__(
        self,
        max_concurrency: int,
        *,
        max_waiters: int = 0,
        wait_timeout: float = 0.0,
    ) -> None:
        """初始化异步并发隔离.

        Args:
            max_concurrency (int): 同时执行的上限，必须 >= 1.
            max_waiters (int, optional): 允许排队的等待者上限，默认 0 表示不排队.
            wait_timeout (float, optional): 单个等待者最长等待秒数，默认 0 表示不等待.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ValueError: 并发数为非正整数、等待者数为负，或超时为负/非有限值.

        设计逻辑：参数语义与同步版本完全一致，便于同一套配置在两种运行模式间迁移.
        """
        _validate_limits(max_concurrency, max_waiters, wait_timeout)
        self._max_concurrency = max_concurrency
        self._max_waiters = max_waiters
        self._wait_timeout = wait_timeout
        self._condition = asyncio.Condition()
        self._active = 0
        self._waiting = 0
        self._accepted = 0
        self._rejected = 0
        self._timed_out = 0

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[None]:
        """异步占用一个并发名额，离开上下文时自动归还.

        设计逻辑：名额在 `yield` 前获取，业务代码在锁外执行；
        `finally` 保证异常与取消都会归还名额。
        等待被取消时只减少等待者计数，不会误增并发数.

        Returns:
            AsyncIterator[None]: 异步上下文管理器，进入后持有名额.

        Raises:
            BulkheadFullError: 等待者已满、未配置等待，或等待超时.
        """
        await self._acquire_slot()
        try:
            yield
        finally:
            async with self._condition:
                self._active -= 1
                # 与同步实现一致：通知所有等待者，避免单个被唤醒者超时后通知丢失.
                self._condition.notify_all()

    async def _acquire_slot(self) -> None:
        """在条件变量内获取名额，调用方不应在持锁状态执行用户代码."""
        async with self._condition:
            if self._active < self._max_concurrency:
                self._active += 1
                self._accepted += 1
                return
            if self._max_waiters == 0 or self._waiting >= self._max_waiters:
                self._rejected += 1
                raise BulkheadFullError(
                    f"bulkhead is full: {self._active}/{self._max_concurrency} active, "
                    f"{self._waiting}/{self._max_waiters} waiting",
                )
            self._waiting += 1
            try:
                if self._wait_timeout <= 0:
                    # 从未等待过的调用属于“不允许等待”的拒绝，不是等待超时.
                    self._rejected += 1
                    raise BulkheadFullError("bulkhead has no free slot and wait_timeout is 0")
                try:
                    await asyncio.wait_for(self._wait_for_slot(), timeout=self._wait_timeout)
                except TimeoutError:
                    self._timed_out += 1
                    # 超时的 waiter 可能已经消费了一次通知；转发给其它等待者，
                    # 否则活跃数已下降而剩余 waiter 仍停在条件变量上.
                    self._condition.notify_all()
                    raise BulkheadFullError(
                        f"bulkhead wait timed out after {self._wait_timeout:g}s",
                    ) from None
                except asyncio.CancelledError:
                    # 取消同样可能发生在通知之后；转发通知再传播取消.
                    self._condition.notify_all()
                    raise
                self._active += 1
                self._accepted += 1
            finally:
                self._waiting -= 1

    async def _wait_for_slot(self) -> None:
        """等待并发数降到上限以下；返回时仍持有条件变量锁."""
        while self._active >= self._max_concurrency:
            await self._condition.wait()

    def stats(self) -> BulkheadStats:
        """返回当前并发隔离快照.

        Returns:
            BulkheadStats: 当前并发数、等待数与累计计数.

        设计逻辑：异步实例的状态只在事件循环线程内修改，
        这里直接读取整数，得到的是调用时刻的一致快照；不应跨线程调用.
        """
        return BulkheadStats(
            active=self._active,
            waiting=self._waiting,
            max_concurrency=self._max_concurrency,
            max_waiters=self._max_waiters,
            accepted=self._accepted,
            rejected=self._rejected,
            timed_out=self._timed_out,
        )


__all__ = ("AsyncBulkhead", "Bulkhead", "BulkheadFullError", "BulkheadStats")
