"""测试支持工具：假时钟、故障注入与重试助手."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import pytest

from omniutils.client.errors import (
    ClientConfigError,
    ClientPoolExhaustedError,
    ClientTimeoutError,
)
from omniutils.client.resilience import RetryPolicy
from omniutils.testing import FakeClock, FaultInjector, RetryHarness, no_sleep_policy


def test_fake_clock_advances_monotonic_and_wall() -> None:
    """advance() 同时推进单调时钟与墙钟."""
    clock = FakeClock(monotonic=10.0, wall=100.0)

    clock.advance(2.5)

    assert clock.monotonic() == 12.5
    assert clock.wall() == 102.5
    assert clock.time() == 102.5


def test_fake_clock_sleep_only_advances_time() -> None:
    """sleep() 不真实等待，只推进数值."""
    clock = FakeClock()

    clock.sleep(3.0)

    assert clock.monotonic() == 3.0
    assert clock.wall() == 3.0


def test_fake_clock_can_advance_clocks_independently() -> None:
    """单调时钟与墙钟可分开推进，支持模拟墙钟回拨."""
    clock = FakeClock(monotonic=5.0, wall=10.0)

    clock.advance_monotonic(2.0)
    clock.advance_wall(-4.0)

    assert clock.monotonic() == 7.0
    assert clock.wall() == 6.0


@pytest.mark.parametrize("value", [-1.0, float("nan"), float("inf")])
def test_fake_clock_rejects_invalid_advance(value: float) -> None:
    """负数与非有限推进量直接拒绝."""
    clock = FakeClock()

    with pytest.raises(ValueError):
        clock.advance(value)


def test_fake_clock_wall_must_not_become_negative() -> None:
    """墙钟回拨不能越过零点."""
    clock = FakeClock(wall=1.0)

    with pytest.raises(ValueError):
        clock.advance_wall(-2.0)


def test_fake_clock_is_thread_safe() -> None:
    """多线程并发推进后总量精确可对账."""
    clock = FakeClock()

    def worker() -> None:
        for _ in range(100):
            clock.advance_monotonic(1.0)

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda _index: worker(), range(8)))

    assert clock.monotonic() == 800.0


def test_fault_injector_fails_first_n_calls() -> None:
    """前 N 次抛异常，之后成功返回."""
    injector = FaultInjector(2, lambda: RuntimeError("injected"))
    failures = 0

    for _ in range(4):
        try:
            injector()
        except RuntimeError:
            failures += 1

    assert failures == 2
    assert injector.calls == 4
    assert injector.injected_failures == 2
    assert injector.remaining == 0


def test_fault_injector_creates_fresh_exceptions() -> None:
    """每次失败都通过工厂创建新异常对象."""
    injector = FaultInjector(2, lambda: RuntimeError("fresh"))
    errors: list[BaseException] = []

    for _ in range(2):
        try:
            injector()
        except RuntimeError as err:
            errors.append(err)

    assert len(errors) == 2
    assert errors[0] is not errors[1]


def test_fault_injector_is_thread_safe() -> None:
    """并发调用下恰好只有前 N 次失败."""
    injector = FaultInjector(5, lambda: RuntimeError("concurrent"))
    failures: list[RuntimeError] = []

    def worker() -> None:
        try:
            injector()
        except RuntimeError as err:
            failures.append(err)

    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(lambda _index: worker(), range(40)))

    assert len(failures) == 5
    assert injector.calls == 40
    assert injector.remaining == 0


def test_fault_injector_reset_restarts_counter() -> None:
    """reset() 恢复失败次数并清零统计."""
    injector = FaultInjector(1, lambda: RuntimeError("again"))

    with pytest.raises(RuntimeError):
        injector()
    injector.reset()

    assert injector.calls == 0
    assert injector.remaining == 1
    with pytest.raises(RuntimeError):
        injector()


@pytest.mark.parametrize("value", [-1, True, 1.5])
def test_fault_injector_rejects_invalid_failure_count(value: object) -> None:
    """失败次数必须是非负整数."""
    with pytest.raises((TypeError, ValueError)):
        FaultInjector(cast("int", value), lambda: RuntimeError("x"))


def test_fault_injector_rejects_non_callable_factory() -> None:
    """异常工厂在构造期校验，错误配置不会拖到第一次注入才暴露."""
    with pytest.raises(TypeError, match="callable"):
        FaultInjector(1, cast("Any", "not-callable"))


def test_no_sleep_policy_has_zero_delay() -> None:
    """零延迟策略在任何尝试序号下都不等待."""
    policy = no_sleep_policy(attempts=4)

    assert policy.attempts == 4
    assert policy.base_delay == 0.0
    assert policy.jitter == 0.0
    assert [policy.delay(attempt) for attempt in range(1, 4)] == [0.0, 0.0, 0.0]


def test_retry_harness_retries_until_success_without_real_sleep() -> None:
    """默认等待函数丢弃等待，重试逻辑仍完整执行."""
    calls = 0

    def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ClientTimeoutError("slow")
        return "ok"

    harness = RetryHarness(no_sleep_policy(attempts=3))

    assert harness.run(flaky) == "ok"
    assert calls == 3
    assert harness.waits == (0.0, 0.0)


def test_retry_harness_records_injected_waits() -> None:
    """可注入 sleep 记录每次退避，不真实阻塞."""
    calls = 0
    waits: list[float] = []

    def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ClientTimeoutError("slow")
        return "ok"

    policy = RetryPolicy(attempts=3, base_delay=1.0, backoff=1.0, max_delay=1.0, jitter=0.0)
    harness = RetryHarness(policy, sleep=waits.append)

    assert harness.run(flaky) == "ok"
    assert waits == [1.0, 1.0]
    assert harness.waits == (1.0, 1.0)


def test_retry_harness_propagates_non_retryable_errors() -> None:
    """不在 retry_on 内的异常立即抛出，不产生等待."""
    harness = RetryHarness(no_sleep_policy(attempts=3))

    with pytest.raises(ValueError):
        harness.run(_raise_value_error)

    assert harness.waits == ()


def test_retry_harness_never_retries_pool_exhaustion() -> None:
    """本地池压力与生产重试一致，不消耗重试次数."""
    injector = FaultInjector(10, lambda: ClientPoolExhaustedError("pool"))
    harness = RetryHarness(no_sleep_policy(attempts=3))

    with pytest.raises(ClientPoolExhaustedError):
        harness.run(injector)

    assert injector.calls == 1
    assert harness.waits == ()


def test_retry_harness_raises_last_retryable_error() -> None:
    """尝试次数用尽后原样抛出最后一次异常."""
    injector = FaultInjector(10, lambda: ClientTimeoutError("down"))
    harness = RetryHarness(no_sleep_policy(attempts=2))

    with pytest.raises(ClientTimeoutError):
        harness.run(injector)

    assert injector.calls == 2
    assert harness.waits == (0.0,)


def test_retry_harness_requires_retry_policy() -> None:
    """构造期拒绝非 RetryPolicy 对象."""
    with pytest.raises(TypeError):
        RetryHarness(cast("RetryPolicy", object()))


def test_no_sleep_policy_still_validates_attempts() -> None:
    """零延迟策略复用 RetryPolicy 的参数校验."""
    with pytest.raises(ClientConfigError):
        no_sleep_policy(attempts=0)


def _raise_value_error() -> None:
    """辅助函数：抛出不可重试异常."""
    raise ValueError("business")
