#!/usr/bin/python3

# @Author : 0xfe
# @File   : faults.py
# @Time   : 2026/12/05

"""测试用故障注入与重试策略助手.

`FaultInjector` 在前 N 次调用抛异常，之后恢复成功；异常由工厂现场创建，
避免多个测试共享同一个异常实例导致 traceback 串味.
`no_sleep_policy()` 构造等待为 0 的 `RetryPolicy`；
`RetryHarness` 允许注入 sleep，测试重试分支时既不真实等待，也能对账每次等待.
本模块不访问网络、Redis 或任何真实 I/O；对 `omniutils.client` 的依赖延迟到
具体函数调用时导入，`import omniutils.testing` 本身不会拉起整个客户端栈或注册
fork 钩子.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from omniutils.client.resilience import RetryPolicy


# 默认 sleep 实现：只丢弃等待时间，不真实阻塞.
def _noop_sleep(_seconds: float) -> None:
    """丢弃等待时间，用于测试中的零延迟重试."""


class FaultInjector:
    """线程安全的前 N 次故障注入器.

    Args:
        failures (int): 连续注入失败的次数，必须 >= 0；0 表示永不失败.
        error_factory (Callable[[], BaseException]): 每次失败时调用的异常工厂，
            必须返回异常实例；工厂在锁外调用，避免与内部计数锁互相影响.

    Raises:
        TypeError: `failures` 不是整数或为布尔值，或 `error_factory` 不可调用.
        ValueError: `failures` 为负数.

    设计逻辑：计数在锁内一次性完成“是否失败、扣减剩余次数、累加调用次数”，
    保证并发调用下恰好只有前 `failures` 次失败；
    异常对象在锁外创建，避免工厂内部再次调用本注入器时死锁.
    工厂在构造期就校验可调用性，避免第一次注入失败时才暴露配置错误.
    """

    def __init__(self, failures: int, error_factory: Callable[[], BaseException]) -> None:
        if not callable(error_factory):
            raise TypeError(f"error_factory must be callable; got {type(error_factory).__name__}")
        self._lock = threading.Lock()
        self._initial = _require_failures(failures)
        self._remaining = self._initial
        self._calls = 0
        self._errors = 0
        self._error_factory = error_factory

    @property
    def remaining(self) -> int:
        """剩余失败次数.

        Returns:
            int: 尚未注入的失败次数.

        设计逻辑：在锁内读取，便于并发测试在结束后对账.
        """
        with self._lock:
            return self._remaining

    @property
    def calls(self) -> int:
        """已调用次数.

        Returns:
            int: 包含失败与成功的总调用次数.
        """
        with self._lock:
            return self._calls

    @property
    def injected_failures(self) -> int:
        """已注入的失败次数.

        Returns:
            int: 实际抛出的异常数量，不超过初始 `failures`.
        """
        with self._lock:
            return self._errors

    def __call__(self) -> None:
        """调用注入器：前 N 次抛异常，之后正常返回.

        Raises:
            BaseException: 由 `error_factory` 创建的异常；类型由调用方决定.

        设计逻辑：先决定是否失败再调用工厂；未命中失败时立即返回，
        适合直接作为被测函数的依赖或回调.
        """
        with self._lock:
            self._calls += 1
            should_fail = self._remaining > 0
            if should_fail:
                self._remaining -= 1
                self._errors += 1
        if should_fail:
            raise self._error_factory()

    def reset(self, failures: int | None = None) -> None:
        """重置调用计数，并可重新设置失败次数.

        Args:
            failures (int | None, optional): 新的失败次数；None 表示沿用初始值.

        Raises:
            TypeError: 新的失败次数不是整数或为布尔值.
            ValueError: 新的失败次数为负数.

        设计逻辑：同一测试内复用注入器时，先 `reset()` 再断言计数，
        避免为每种场景反复构造对象.
        """
        new_failures = self._initial if failures is None else _require_failures(failures)
        with self._lock:
            self._initial = new_failures
            self._remaining = new_failures
            self._calls = 0
            self._errors = 0


def no_sleep_policy(
    *,
    attempts: int = 3,
    backoff: float = 1.0,
    max_delay: float = 0.0,
) -> RetryPolicy:
    """构造等待时间恒为 0 的 `RetryPolicy`.

    Args:
        attempts (int, optional): 总尝试次数，默认 3，必须 >= 1.
        backoff (float, optional): 退避倍数，默认 1.0，必须 >= 1.
        max_delay (float, optional): 等待上限，默认 0.0，必须非负.

    Returns:
        RetryPolicy: `base_delay=0`、`jitter=0` 的策略，`delay()` 恒为 0.

    Raises:
        ClientConfigError: 参数不满足 `RetryPolicy` 的构造约束.

    设计逻辑：现有 `retry_sync()` / `retry_async()` 内部直接等待，
    测试通过零延迟策略让 `time.sleep(0)` 立即返回，无需替换全局时钟.
    """
    from omniutils.client.resilience import RetryPolicy

    return RetryPolicy(
        attempts=attempts,
        base_delay=0.0,
        backoff=backoff,
        max_delay=max_delay,
        jitter=0.0,
    )


class RetryHarness:
    """测试用同步重试执行器，等待行为可注入.

    Args:
        policy (RetryPolicy): 重试策略.
        sleep (Callable[[float], None] | None, optional):
            等待函数，默认丢弃等待；传入列表 `append` 可记录每次等待秒数.

    Raises:
        TypeError: `policy` 不是 `RetryPolicy`.

    设计逻辑：语义与 `client.resilience.retry_sync()` 对齐：只重试
    `retry_on` 列出的异常，最后一次失败原样抛出；
    区别是等待交给注入函数，测试既不睡真实时间，也能断言退避序列.
    本类只保存等待记录，不保证线程安全，仅供单线程测试使用.
    """

    def __init__(
        self,
        policy: RetryPolicy,
        *,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        from omniutils.client.resilience import RetryPolicy

        if not isinstance(policy, RetryPolicy):
            raise TypeError(f"policy must be RetryPolicy; got {type(policy).__name__}")
        self._policy = policy
        self._sleep = _noop_sleep if sleep is None else sleep
        self._waits: list[float] = []

    @property
    def policy(self) -> RetryPolicy:
        """返回构造时传入的策略.

        Returns:
            RetryPolicy: 只读引用，策略本身不可变.
        """
        return self._policy

    @property
    def waits(self) -> tuple[float, ...]:
        """已记录的等待序列.

        Returns:
            tuple[float, ...]: 按发生顺序排列的等待秒数，每次重试前追加一项.
        """
        return tuple(self._waits)

    def run[T](
        self,
        func: Callable[[], T],
        *,
        retry_on: tuple[type[BaseException], ...] | None = None,
    ) -> T:
        """执行 `func`，命中可重试异常时按策略等待并重试.

        Args:
            func (Callable[[], T]): 零参可调用对象.
            retry_on (tuple[type[BaseException], ...] | None, optional):
                允许重试的异常类型；`None` 使用与客户端一致的默认值（连接与超时）.

        Returns:
            T: `func()` 的返回值.

        Raises:
            BaseException: 最后一次尝试的原始异常；
                不在 `retry_on` 内的异常立即抛出.

        设计逻辑：不捕获 `BaseException`，取消、键盘中断等控制流异常直接穿透；
        等待时间由 `policy.delay()` 计算并交给注入函数，保持与生产重试一致的退避语义.
        与 `retry_sync()` 一样，`ClientPoolExhaustedError` 表示本地池压力，
        即使它属于 `retry_on` 的子类也不会重试，避免测试与生产行为分叉.
        """
        from omniutils.client.errors import ClientPoolExhaustedError
        from omniutils.client.resilience import DEFAULT_RETRY_ON

        if retry_on is None:
            retry_on = DEFAULT_RETRY_ON
        attempt = 0
        while True:
            attempt += 1
            try:
                return func()
            except ClientPoolExhaustedError:
                raise
            except retry_on:
                if attempt >= self._policy.attempts:
                    raise
                delay = self._policy.delay(attempt)
                self._waits.append(delay)
                self._sleep(delay)


def _require_failures(value: int) -> int:
    """校验失败次数为非负整数.

    Args:
        value (int): 待校验的失败次数.

    Returns:
        int: 原值.

    Raises:
        TypeError: 不是整数或为布尔值.
        ValueError: 为负数.

    设计逻辑：`bool` 是 `int` 子类，但 `True` 作为次数没有意义，显式拒绝.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"failures must be an integer; got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"failures must not be negative; got {value}")
    return value


__all__ = ("FaultInjector", "RetryHarness", "no_sleep_policy")
