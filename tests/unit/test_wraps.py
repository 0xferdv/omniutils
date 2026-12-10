"""装饰器的核心行为: 缓存、重试、限流、超时、异常捕获."""

from __future__ import annotations

import asyncio
import contextvars
import logging
import threading
import time
from functools import partial
from typing import Any, cast

import pytest

from omniutils.wraps import (
    RateLimitError,
    aio_memoize,
    aio_rate_limit,
    aio_retry,
    aio_timeout,
    catcher,
    clear_all_caches,
    deprecated,
    is_await_fun,
    memoize,
    rate_limit,
    retry,
    runtime,
    timeout,
)


def test_memoize_hits_and_clear() -> None:
    """重复参数命中缓存, cache_info/cache_clear 与 lru_cache 一致."""
    calls: list[int] = []

    @memoize(maxsize=2)
    def double(value: int) -> int:
        calls.append(value)
        return value * 2

    assert double(2) == 4
    assert double(2) == 4
    assert calls == [2]
    info = cast("Any", double).cache_info()
    assert (info.hits, info.misses, info.curr_size) == (1, 1, 1)
    cast("Any", double).cache_clear()
    assert cast("Any", double).cache_info().curr_size == 0
    clear_all_caches()


def test_memoize_skips_unhashable_arguments() -> None:
    """参数不可哈希时直接透传, 不缓存也不报错."""
    calls: list[object] = []

    @memoize()
    def echo(value: object) -> object:
        calls.append(value)
        return value

    payload = [1, 2]
    assert echo(payload) is payload
    assert echo(payload) is payload
    assert len(calls) == 2


def test_memoize_purges_expired_entries_without_lookup() -> None:
    """maxsize=None 时，写入达到阈值会清扫过期项，避免 TTL 失效后内存只增不减."""

    @memoize(maxsize=None, ttl=0.01)
    def value(number: int) -> int:
        return number

    try:
        for number in range(63):
            value(number)
        time.sleep(0.02)
        # 第 64 次写入触发全量清扫.
        value(63)
        info = cast("Any", value).cache_info()
        assert info.curr_size == 1
    finally:
        clear_all_caches()


def test_retry_eventually_succeeds() -> None:
    attempts = 0

    @retry(3, delay=0, backoff=1, jitter=0)
    def flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise ConnectionError("boom")
        return "ok"

    assert flaky() == "ok"
    assert attempts == 3


def test_retry_reraises_last_error() -> None:
    @retry(2, delay=0, backoff=1, jitter=0)
    def always_fails() -> None:
        raise ConnectionError("still down")

    with pytest.raises(ConnectionError, match="still down"):
        always_fails()


def test_rate_limit_without_blocking() -> None:
    @rate_limit(1, 60, block=False)
    def limited() -> int:
        return 1

    assert limited() == 1
    with pytest.raises(RateLimitError):
        limited()


def test_timeout_propagates_contextvars() -> None:
    """工作线程必须继承调用点的上下文变量，而不是读默认值."""
    request_id: contextvars.ContextVar[str] = contextvars.ContextVar("request_id", default="missing")

    @timeout(1)
    def current_request() -> str:
        return request_id.get()

    token = request_id.set("request-123")
    try:
        assert current_request() == "request-123"
    finally:
        request_id.reset(token)


def test_timeout_returns_result_that_completes_at_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    """等待超时与结果完成竞争时，已成功完成的结果不能丢失."""

    class RacingFuture:
        """第一次 result() 同时模拟期限到达与结果写入的竞态."""

        def __init__(self) -> None:
            self._done = False
            self._value: Any = None
            self._result_calls = 0

        def done(self) -> bool:
            return self._done

        def set_result(self, value: Any) -> None:
            if not self._done:
                self._value = value
                self._done = True

        def set_exception(self, err: BaseException) -> None:
            self._done = True

        def result(self, timeout: float | None = None) -> Any:
            self._result_calls += 1
            if self._result_calls == 1:
                self._value = "completed"
                self._done = True
                raise TimeoutError
            return self._value

    monkeypatch.setattr("omniutils.wraps.resilience.Future", RacingFuture)

    @timeout(1)
    def job() -> str:
        return "completed"

    assert job() == "completed"


def test_timeout_capacity_is_bounded_and_recovers() -> None:
    """超时调用仍占用名额，满载立即拒绝，结束后允许新调用."""
    entered = threading.Event()
    release = threading.Event()
    calls = 0

    @timeout(0.05, max_workers=1)
    def blocked() -> str:
        nonlocal calls
        calls += 1
        entered.set()
        assert release.wait(2.0)
        return "done"

    try:
        with pytest.raises(TimeoutError):
            blocked()
        assert entered.wait(1.0)
        with pytest.raises(RuntimeError, match="at capacity"):
            blocked()
        assert calls == 1
    finally:
        release.set()

    deadline = time.monotonic() + 2.0
    while True:
        try:
            assert blocked() == "done"
            break
        except RuntimeError as err:
            assert "at capacity" in str(err)
            assert time.monotonic() < deadline
            time.sleep(0.001)
    assert calls == 2


@pytest.mark.parametrize("value", [0, -1, True, 1.5])
def test_timeout_rejects_invalid_max_workers(value: object) -> None:
    """执行上限必须是正整数，非法配置在装饰期失败."""
    with pytest.raises(ValueError):
        timeout(1, max_workers=cast("int", value))


def test_timeout_propagates_slow_call() -> None:
    @timeout(0.01)
    def slow() -> None:
        time.sleep(0.2)

    with pytest.raises(TimeoutError):
        slow()


def test_catcher_default_and_reraise() -> None:
    @catcher(default="fallback")
    def broken() -> str:
        raise ValueError("bad")

    @catcher(reraise=True)
    def broken_again() -> None:
        raise ValueError("bad")

    assert broken() == "fallback"
    with pytest.raises(ValueError):
        broken_again()


def test_deprecated_warns_on_each_call() -> None:
    @deprecated("旧接口", replacement="new_api", version="0.2.0")
    def old() -> str:
        return "ok"

    with pytest.warns(DeprecationWarning, match="old"):
        assert old() == "ok"


def test_is_await_fun() -> None:
    async def coro() -> None: ...

    def sync() -> None: ...

    assert is_await_fun(coro)
    assert is_await_fun(partial(coro))
    assert not is_await_fun(sync)


def test_async_decorators() -> None:
    calls = 0

    @aio_memoize()
    async def fetch(value: int) -> int:
        nonlocal calls
        calls += 1
        return value

    @aio_retry(2, delay=0, backoff=1, jitter=0)
    async def always_fails() -> None:
        raise ConnectionError("nope")

    @aio_timeout(0.01)
    async def slow() -> None:
        await asyncio.sleep(0.2)

    async def run() -> None:
        assert await fetch(1) == 1
        assert await fetch(1) == 1
        assert calls == 1
        with pytest.raises(ConnectionError):
            await always_fails()
        with pytest.raises(TimeoutError):
            await slow()

    asyncio.run(run())


_SYNC_DECORATOR_FACTORIES = (
    pytest.param(catcher(), id="catcher"),
    pytest.param(runtime(), id="runtime"),
    pytest.param(retry(), id="retry"),
    pytest.param(timeout(1), id="timeout"),
    pytest.param(memoize(), id="memoize"),
    pytest.param(rate_limit(1, 60), id="rate_limit"),
)


@pytest.mark.parametrize("decorate", _SYNC_DECORATOR_FACTORIES)
def test_sync_decorators_reject_coroutine_functions(decorate: Any) -> None:
    """同步装饰器不能包装协程函数：调用时只得到协程对象，函数体并未执行."""

    async def coro() -> None: ...

    with pytest.raises(TypeError, match="coroutine"):
        decorate(coro)


@pytest.mark.parametrize("decorate", _SYNC_DECORATOR_FACTORIES)
def test_sync_decorators_reject_generator_functions(decorate: Any) -> None:
    """同步装饰器不能包装生成器函数：函数体直到迭代时才执行."""

    def gen() -> Any:
        yield 1

    with pytest.raises(TypeError, match="generator"):
        decorate(gen)


def test_catcher_default_factory_returns_fresh_object() -> None:
    """default_factory 每次失败都新建对象，避免多个调用方共享可变默认值."""

    @catcher(default_factory=list)
    def broken() -> list[int]:
        raise ValueError("bad")

    first = broken()
    second = broken()
    assert first == []
    assert second == []
    assert first is not second


def test_catcher_rejects_invalid_defaults() -> None:
    """default 与 default_factory 互斥，factory 必须可调用."""
    with pytest.raises(TypeError):
        catcher(default=[], default_factory=list)
    with pytest.raises(TypeError):
        catcher(default_factory=[])  # type: ignore[arg-type]


def test_retry_rejects_overflowing_backoff_at_decoration() -> None:
    """指数退避会在运行期浮点溢出时，装饰期直接拒绝."""
    with pytest.raises(ValueError, match="overflow"):

        @retry(10000, delay=0.2, backoff=2.0)
        def never() -> None: ...


@pytest.mark.parametrize(
    "kwargs",
    [
        {"attempts": 0},
        {"attempts": True},
        {"delay": float("nan")},
        {"delay": float("inf")},
        {"backoff": float("nan")},
        {"max_delay": float("inf")},
        {"jitter": float("nan")},
        {"jitter": 1.5},
    ],
)
def test_retry_rejects_invalid_numeric_params(kwargs: dict[str, Any]) -> None:
    """非有限值、布尔与越界参数在装饰期拒绝，不能拖到 time.sleep 才报错."""
    with pytest.raises(ValueError):
        retry(**kwargs)


@pytest.mark.parametrize("factory", [timeout, aio_timeout])
@pytest.mark.parametrize("seconds", [0, -1, float("nan"), float("inf"), True])
def test_timeout_rejects_invalid_seconds(factory: Any, seconds: Any) -> None:
    """超时秒数必须有限为正，布尔与非有限值在装饰期拒绝."""
    with pytest.raises(ValueError):
        factory(seconds)


@pytest.mark.parametrize("factory", [rate_limit, aio_rate_limit])
def test_rate_limit_rejects_invalid_parameters(factory: Any) -> None:
    """限流容量必须是正整数，周期必须是有限正数."""
    with pytest.raises(ValueError):
        factory(0, 1.0)
    with pytest.raises(ValueError):
        factory(True, 1.0)
    with pytest.raises(ValueError):
        factory(cast("Any", 1.5), 1.0)
    with pytest.raises(ValueError):
        factory(1, 0)
    with pytest.raises(ValueError):
        factory(1, float("nan"))
    with pytest.raises(ValueError):
        factory(1, float("inf"))


@pytest.mark.parametrize("factory", [memoize, aio_memoize])
def test_memoize_rejects_invalid_bounds(factory: Any) -> None:
    """缓存容量必须是正整数，TTL 必须是有限正数."""
    with pytest.raises(ValueError):
        factory(0)
    with pytest.raises(ValueError):
        factory(True)
    with pytest.raises(ValueError):
        factory(cast("Any", 1.5))
    with pytest.raises(ValueError):
        factory(4, ttl=0)
    with pytest.raises(ValueError):
        factory(4, ttl=float("nan"))
    with pytest.raises(ValueError):
        factory(4, ttl=float("inf"))


def test_timeout_does_not_log_business_timeout_error(caplog: pytest.LogCaptureFixture) -> None:
    """函数自身抛出的 TimeoutError 不是装饰器超时，不应产生误报日志."""
    logger = logging.getLogger("test.wraps.timeout.business")

    @timeout(1, logger=logger)
    def business_timeout() -> None:
        raise TimeoutError("业务超时")

    with caplog.at_level(logging.ERROR, logger=logger.name), pytest.raises(TimeoutError, match="业务超时"):
        business_timeout()
    assert caplog.records == []


def test_timeout_logs_real_timeout(caplog: pytest.LogCaptureFixture) -> None:
    """确实超时的调用仍然记录错误日志."""
    logger = logging.getLogger("test.wraps.timeout.real")

    @timeout(0.01, logger=logger)
    def slow() -> None:
        time.sleep(0.1)

    with caplog.at_level(logging.ERROR, logger=logger.name), pytest.raises(TimeoutError):
        slow()
    assert any("timed out" in record.getMessage() for record in caplog.records)


def test_catcher_escapes_exception_text(caplog: pytest.LogCaptureFixture) -> None:
    """异常日志里的换行与控制字符被转义，不能伪造额外日志行."""
    logger = logging.getLogger("test.wraps.catcher.injection")

    @catcher(logger=logger)
    def boom() -> None:
        raise RuntimeError("bad\r\nforged: yes\x1b[31m")

    with caplog.at_level(logging.ERROR, logger=logger.name):
        assert boom() is None
    messages = [record.getMessage() for record in caplog.records if record.name == logger.name]
    assert len(messages) == 1
    message = messages[0]
    assert "\r" not in message
    assert "\n" not in message
    assert "\x1b" not in message
    assert "\\r\\n" in message


def test_retry_log_escapes_exception_text(caplog: pytest.LogCaptureFixture) -> None:
    """重试日志里的换行被转义，异常文本里的伪造行不会进入日志."""
    logger = logging.getLogger("test.wraps.retry.injection")
    calls = 0

    @retry(attempts=2, delay=0.0, exceptions=(RuntimeError,), logger=logger)
    def boom() -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("bad\r\nforged: yes")

    with caplog.at_level(logging.WARNING, logger=logger.name), pytest.raises(RuntimeError):
        boom()
    assert calls == 2
    messages = [record.getMessage() for record in caplog.records if record.name == logger.name]
    assert messages
    assert all("\r" not in message and "\n" not in message for message in messages)
    assert any("\\r\\n" in message for message in messages)


def test_aio_timeout_distinguishes_business_timeout_from_real_timeout(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """协程超时同样只记录真正的超时，业务 TimeoutError 原样透传且不写日志."""
    logger = logging.getLogger("test.wraps.aio_timeout")

    @aio_timeout(1, logger=logger)
    async def business_timeout() -> None:
        raise TimeoutError("业务超时")

    @aio_timeout(0.01, logger=logger)
    async def slow() -> None:
        await asyncio.sleep(0.1)

    async def run() -> None:
        with caplog.at_level(logging.ERROR, logger=logger.name):
            with pytest.raises(TimeoutError, match="业务超时"):
                await business_timeout()
            assert caplog.records == []
            with pytest.raises(TimeoutError):
                await slow()

    asyncio.run(run())
    assert any("timed out" in record.getMessage() for record in caplog.records)
