"""HTTP 客户端的重试、错误映射、熔断与流式读取 (MockTransport)."""

from __future__ import annotations

import asyncio
import io
import threading
from typing import TYPE_CHECKING, Any, cast

import pytest

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientPoolExhaustedError,
    ClientResponseError,
    ClientServerError,
    ClientStateError,
)
from omniutils.client.httpx import HttpxAsyncClient, HttpxClient, HttpxMeta
from omniutils.client.resilience import CircuitConfig, CircuitState, RetryPolicy

httpx = pytest.importorskip("httpx")

if TYPE_CHECKING:
    from httpx import AsyncByteStream
else:
    # httpx 是可选的测试依赖，运行时再用真实基类；类型检查阶段用上面的导入.
    AsyncByteStream = httpx.AsyncByteStream


def _no_backoff() -> RetryPolicy:
    return RetryPolicy(attempts=3, base_delay=0, backoff=1, jitter=0)


def test_sync_client_retries_idempotent_requests() -> None:
    calls = 0

    def handler(request: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls < 3:
            return httpx.Response(503, text="busy")
        return httpx.Response(200, json={"ok": True})

    meta = HttpxMeta(base_url="https://svc.test", retry=_no_backoff())
    with HttpxClient(meta, transport=httpx.MockTransport(handler)) as client:
        response = client.get("/x")
    assert response.status_code == 200
    assert response.json() == {"ok": True}
    assert calls == 3


def test_sync_client_does_not_retry_post_by_default() -> None:
    calls = 0

    def handler(request: Any) -> Any:
        nonlocal calls
        calls += 1
        return httpx.Response(503, text="busy")

    meta = HttpxMeta(base_url="https://svc.test", retry=_no_backoff())
    with HttpxClient(meta, transport=httpx.MockTransport(handler)) as client, pytest.raises(ClientServerError):
        client.post("/x")
    assert calls == 1


def test_sync_client_does_not_retry_non_replayable_body() -> None:
    """文件对象只能消费一次：PUT 即使幂等也不能用已读空的请求体重试."""
    lengths: list[int] = []

    def handler(request: Any) -> Any:
        lengths.append(len(request.read()))
        return httpx.Response(503, text="busy")

    meta = HttpxMeta(base_url="https://svc.test", retry=_no_backoff())
    with (
        HttpxClient(meta, transport=httpx.MockTransport(handler)) as client,
        pytest.raises(ClientServerError),
    ):
        client.put("/up", content=io.BytesIO(b"abcdefghij"))

    assert lengths == [10]


async def test_async_client_does_not_retry_non_replayable_body() -> None:
    """异步路径同样在请求体不可重放（异步生成器）时禁用重试."""
    calls = 0

    def handler(request: Any) -> Any:
        nonlocal calls
        calls += 1
        return httpx.Response(503, text="busy")

    async def body() -> Any:
        yield b"abcdefghij"

    meta = HttpxMeta(base_url="https://svc.test", retry=_no_backoff())
    client = HttpxAsyncClient(meta, transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ClientServerError):
            await client.put("/up", content=body())
    finally:
        await client.aclose()

    assert calls == 1


def test_sync_stream_error_body_is_captured() -> None:
    """流式错误响应也要带有限响应体，不能因未读取而永远是空串."""

    def handler(request: Any) -> Any:
        return httpx.Response(500, stream=httpx.ByteStream(b"real-error-body"))

    meta = HttpxMeta(base_url="https://svc.test", retry=RetryPolicy(attempts=1))
    with (
        HttpxClient(meta, transport=httpx.MockTransport(handler)) as client,
        pytest.raises(ClientServerError) as info,
        client.stream("GET", "/x"),
    ):
        pass

    assert info.value.body == "real-error-body"


async def test_async_stream_error_body_is_captured() -> None:
    """异步流式错误响应同样读取有限前缀用于诊断."""

    class AsyncBytes(AsyncByteStream):
        """最小异步字节流，满足 httpx Response 的 stream 类型约束."""

        def __init__(self, data: bytes) -> None:
            self._data = data

        async def __aiter__(self) -> Any:
            yield self._data

    def handler(request: Any) -> Any:
        return httpx.Response(500, stream=AsyncBytes(b"async-error-body"))

    meta = HttpxMeta(base_url="https://svc.test", retry=RetryPolicy(attempts=1))
    client = HttpxAsyncClient(meta, transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ClientServerError) as info:
            async with client.stream("GET", "/x"):
                pass
    finally:
        await client.aclose()

    assert info.value.body == "async-error-body"


def test_httpx_meta_error_messages_do_not_leak_credentials() -> None:
    """base_url 校验失败时不能把 DSN 里的口令或 token 写进异常文本."""
    with pytest.raises(ClientConfigError) as info:
        HttpxMeta(base_url="mysql://root:s3cr3t@db/x")
    assert "s3cr3t" not in str(info.value)

    with pytest.raises(ClientConfigError) as info2:
        HttpxMeta(base_url="https://user:s3cr3t@")
    assert "s3cr3t" not in str(info2.value)


def test_sync_stream_rejects_empty_method_without_sending() -> None:
    """流式入口与 request() 一样在校验阶段拒绝空方法，不能把空串交给驱动."""
    calls: list[int] = []

    def handler(request: Any) -> Any:
        calls.append(1)
        return httpx.Response(200, content=b"")

    meta = HttpxMeta(base_url="https://svc.test")
    with (
        HttpxClient(meta, transport=httpx.MockTransport(handler)) as client,
        pytest.raises(ClientConfigError, match="method must not be empty"),
        client.stream("", "/x"),
    ):
        pass
    assert calls == []


async def test_async_stream_rejects_empty_method_without_sending() -> None:
    """异步流式入口同样在发请求前拒绝空方法."""
    calls: list[int] = []

    def handler(request: Any) -> Any:
        calls.append(1)
        return httpx.Response(200, content=b"")

    meta = HttpxMeta(base_url="https://svc.test")
    client = HttpxAsyncClient(meta, transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ClientConfigError, match="method must not be empty"):
            async with client.stream("", "/x"):
                pass
    finally:
        await client.aclose()
    assert calls == []


def test_sync_raise_for_status_false_5xx_counts_as_circuit_failure() -> None:
    """raise_for_status=False 时 5xx 仍必须计入熔断与失败指标."""

    def handler(request: Any) -> Any:
        return httpx.Response(503, text="down")

    events: list[Any] = []
    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=RetryPolicy(attempts=1),
        raise_for_status=False,
        circuit=CircuitConfig(failure_threshold=2),
    )
    with HttpxClient(meta, transport=httpx.MockTransport(handler)) as client:
        client.set_observer(events.append)
        assert client.get("/x").status_code == 503
        assert client.breaker.state is CircuitState.CLOSED
        assert client.get("/x").status_code == 503
        assert client.breaker.snapshot()["state"] == CircuitState.OPEN.value
    assert [event.outcome for event in events] == ["failure", "failure"]
    assert events[0].error == "HTTP 503"


def test_sync_raise_for_status_false_429_counts_as_circuit_failure() -> None:
    """429 表示后端过载, 即使不抛异常也要计入熔断失败."""

    def handler(request: Any) -> Any:
        return httpx.Response(429, text="slow down")

    events: list[Any] = []
    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=RetryPolicy(attempts=1),
        raise_for_status=False,
        circuit=CircuitConfig(failure_threshold=1),
    )
    with HttpxClient(meta, transport=httpx.MockTransport(handler)) as client:
        client.set_observer(events.append)
        assert client.get("/x").status_code == 429
        assert client.breaker.state is CircuitState.OPEN
    assert events[-1].outcome == "failure"
    assert events[-1].error == "HTTP 429"


def test_sync_raise_for_status_false_4xx_is_not_backend_failure() -> None:
    """普通 4xx 说明后端已响应, 不能触发熔断."""

    def handler(request: Any) -> Any:
        return httpx.Response(400, text="bad request")

    events: list[Any] = []
    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=RetryPolicy(attempts=1),
        raise_for_status=False,
        circuit=CircuitConfig(failure_threshold=1),
    )
    with HttpxClient(meta, transport=httpx.MockTransport(handler)) as client:
        client.set_observer(events.append)
        assert client.get("/x").status_code == 400
        assert client.breaker.state is CircuitState.CLOSED
    assert events[-1].outcome == "success"


def test_sync_stream_raise_for_status_false_5xx_counts_as_circuit_failure() -> None:
    """流式 5xx 在 raise_for_status=False 时同样计入熔断与失败指标."""

    def handler(request: Any) -> Any:
        return httpx.Response(502, stream=httpx.ByteStream(b"bad gateway"))

    events: list[Any] = []
    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=RetryPolicy(attempts=1),
        raise_for_status=False,
        circuit=CircuitConfig(failure_threshold=1),
    )
    with HttpxClient(meta, transport=httpx.MockTransport(handler)) as client:
        client.set_observer(events.append)
        with client.stream("GET", "/x") as response:
            assert response.status_code == 502
        assert client.breaker.state is CircuitState.OPEN
    assert events[-1].outcome == "failure"
    assert events[-1].error == "HTTP 502"


async def test_async_raise_for_status_false_5xx_counts_as_circuit_failure() -> None:
    """异步路径与同步一致: 返回的 5xx 计入熔断失败与失败指标."""

    def handler(request: Any) -> Any:
        return httpx.Response(503, text="down")

    events: list[Any] = []
    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=RetryPolicy(attempts=1),
        raise_for_status=False,
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = HttpxAsyncClient(meta, transport=httpx.MockTransport(handler))
    try:
        client.set_observer(events.append)
        assert (await client.get("/x")).status_code == 503
        assert client.breaker.state is CircuitState.OPEN
    finally:
        await client.aclose()
    assert events[-1].outcome == "failure"
    assert events[-1].error == "HTTP 503"


def test_circuit_breaker_opens_after_failures() -> None:
    def handler(request: Any) -> Any:
        return httpx.Response(500, text="boom")

    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=RetryPolicy(attempts=1),
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = HttpxClient(meta, transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ClientServerError):
            client.get("/x")
        assert client.breaker.state is CircuitState.OPEN
        with pytest.raises(ClientCircuitOpenError):
            client.get("/x")
    finally:
        client.close()


def test_response_error_sanitizes_url() -> None:
    def handler(request: Any) -> Any:
        return httpx.Response(404, text="missing")

    meta = HttpxMeta(base_url="https://svc.test")
    with (
        HttpxClient(meta, transport=httpx.MockTransport(handler)) as client,
        pytest.raises(ClientResponseError) as info,
    ):
        client.get("/x?token=secret")
    assert info.value.status_code == 404
    assert info.value.method == "GET"
    assert "token" not in info.value.url


def test_sync_stream_reads_body() -> None:
    def handler(request: Any) -> Any:
        return httpx.Response(200, content=b"abc")

    meta = HttpxMeta(base_url="https://svc.test")
    with (
        HttpxClient(meta, transport=httpx.MockTransport(handler)) as client,
        client.stream("GET", "/s") as response,
    ):
        assert response.read() == b"abc"


async def test_async_client_retries_and_streams() -> None:
    calls = 0

    def handler(request: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, text="busy")
        return httpx.Response(200, content=b"ok")

    meta = HttpxMeta(base_url="https://svc.test", retry=RetryPolicy(attempts=2, base_delay=0, backoff=1, jitter=0))
    client = HttpxAsyncClient(meta, transport=httpx.MockTransport(handler))
    try:
        response = await client.get("/x")
        assert response.status_code == 200
        async with client.stream("GET", "/s") as streamed:
            assert await streamed.aread() == b"ok"
    finally:
        await client.aclose()
        await client.aclose()
    assert calls == 3
    assert client.closed


def test_pool_timeout_is_not_retried_nor_counted_by_circuit() -> None:
    """本地连接池耗尽：只尝试一次，且不打开熔断器."""
    calls = 0

    def handler(request: Any) -> Any:
        nonlocal calls
        calls += 1
        raise httpx.PoolTimeout("connection pool is full")

    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=_no_backoff(),
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = HttpxClient(meta, transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ClientPoolExhaustedError):
            client.get("/x")
        assert client.breaker.state is CircuitState.CLOSED
        assert client.breaker.snapshot()["failures"] == 0
    finally:
        client.close()
    assert calls == 1


async def test_async_pool_timeout_is_not_retried_nor_counted_by_circuit() -> None:
    """异步路径与同步语义一致."""
    calls = 0

    def handler(request: Any) -> Any:
        nonlocal calls
        calls += 1
        raise httpx.PoolTimeout("connection pool is full")

    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=_no_backoff(),
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = HttpxAsyncClient(meta, transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ClientPoolExhaustedError):
            await client.get("/x")
        assert client.breaker.state is CircuitState.CLOSED
        assert client.breaker.snapshot()["failures"] == 0
    finally:
        await client.aclose()
    assert calls == 1


def test_local_url_error_is_not_retried_nor_counted_by_circuit() -> None:
    """本地 URL 构造错误按配置错误上报：不重试，也不计入熔断失败."""
    meta = HttpxMeta(retry=_no_backoff(), circuit=CircuitConfig(failure_threshold=1))
    client = HttpxClient(meta)
    try:
        # base_url 为空时的相对路径由 httpx 在发出请求前拒绝（UnsupportedProtocol）.
        with pytest.raises(ClientConfigError):
            client.get("/relative")
        assert client.breaker.state is CircuitState.CLOSED
        assert client.breaker.snapshot()["failures"] == 0
    finally:
        client.close()


async def test_async_local_url_error_is_not_retried_nor_counted_by_circuit() -> None:
    """异步路径与同步语义一致."""
    meta = HttpxMeta(retry=_no_backoff(), circuit=CircuitConfig(failure_threshold=1))
    client = HttpxAsyncClient(meta)
    try:
        with pytest.raises(ClientConfigError):
            await client.get("/relative")
        assert client.breaker.state is CircuitState.CLOSED
        assert client.breaker.snapshot()["failures"] == 0
    finally:
        await client.aclose()


def test_error_message_hides_query_only_relative_url() -> None:
    """只有查询串的相对 URL 不原样回显, 查询参数可能就是 token."""

    def handler(request: Any) -> Any:
        raise httpx.ConnectError("boom")

    meta = HttpxMeta(base_url="https://svc.test", retry=RetryPolicy(attempts=1))
    with (
        HttpxClient(meta, transport=httpx.MockTransport(handler)) as client,
        pytest.raises(ClientConnectionError) as info,
    ):
        client.get("?token=secret")
    assert "secret" not in str(info.value)


class _FakeHttpx:
    """可注入失败的同步客户端替身."""

    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.calls = 0

    def close(self) -> None:
        self.calls += 1
        if self.fail:
            raise RuntimeError("close failed")


class _FakeAsyncHttpx:
    """可注入失败的异步客户端替身."""

    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.calls = 0

    async def aclose(self) -> None:
        self.calls += 1
        if self.fail:
            raise RuntimeError("close failed")


def test_sync_close_during_request_is_local_state_error_without_retry() -> None:
    """在途请求与关闭重叠时不得重试，也不得污染熔断计数."""
    entered = threading.Event()
    release = threading.Event()

    class ClosingTransport:
        def __init__(self) -> None:
            self.calls = 0

        def handle_request(self, request: Any) -> Any:
            self.calls += 1
            entered.set()
            release.wait(2)
            raise RuntimeError("client closed")

        def close(self) -> None:
            release.set()

    transport = ClosingTransport()
    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=_no_backoff(),
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = HttpxClient(meta, transport=transport)
    errors: list[Exception] = []

    def request() -> None:
        try:
            client.get("/x")
        except ClientStateError as err:
            errors.append(err)

    thread = threading.Thread(target=request)
    thread.start()
    try:
        assert entered.wait(2)
        client.close()
        thread.join(2)
        assert not thread.is_alive()
        assert len(errors) == 1 and isinstance(errors[0], ClientStateError)
        assert transport.calls == 1
        assert client.breaker.state is CircuitState.CLOSED
        assert client.breaker.snapshot()["failures"] == 0
        with pytest.raises(ClientStateError):
            client.get("/x")
        assert transport.calls == 1
    finally:
        release.set()
        thread.join(2)
        client.close()


def test_sync_close_failure_keeps_client_reference() -> None:
    """关闭失败时恢复未关闭状态并保留引用, 调用方可以重试."""
    client = HttpxClient(HttpxMeta(base_url="https://svc.test"))
    fake = _FakeHttpx(fail=True)
    client._client = cast("Any", fake)
    with pytest.raises(RuntimeError):
        client.close()
    assert client.closed is False
    assert client._client is fake
    fake.fail = False
    client.close()
    assert client.closed is True
    assert client._client is None


async def test_async_close_cancellation_keeps_client_reference() -> None:
    """异步关闭失败/取消同样保留引用, 允许再次关闭."""
    client = HttpxAsyncClient(HttpxMeta(base_url="https://svc.test"))
    fake = _FakeAsyncHttpx(fail=True)
    client._client = cast("Any", fake)
    with pytest.raises(RuntimeError):
        await client.aclose()
    assert client.closed is False
    assert client._client is fake
    fake.fail = False
    await client.aclose()
    assert client.closed is True
    assert client._client is None


async def test_async_close_during_request_is_local_state_error_without_retry() -> None:
    """异步在途请求与关闭重叠时与同步语义一致：不重试、不计入熔断."""
    entered = asyncio.Event()
    release = asyncio.Event()

    class AsyncClosingTransport:
        def __init__(self) -> None:
            self.calls = 0

        async def handle_async_request(self, request: Any) -> Any:
            self.calls += 1
            entered.set()
            await release.wait()
            raise RuntimeError("client closed")

        async def aclose(self) -> None:
            release.set()

    transport = AsyncClosingTransport()
    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=_no_backoff(),
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = HttpxAsyncClient(meta, transport=transport)
    task = asyncio.create_task(client.get("/x"))
    try:
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        await client.aclose()
        with pytest.raises(ClientStateError):
            await task
        assert transport.calls == 1
        assert client.breaker.snapshot()["failures"] == 0
        with pytest.raises(ClientStateError):
            await client.get("/x")
        assert transport.calls == 1
    finally:
        release.set()
        await client.aclose()


async def test_async_cancelled_request_is_reported_as_cancelled_not_failure() -> None:
    """调用方取消请求时指标记为 cancelled, 不能污染失败率."""
    entered = asyncio.Event()

    class HangingTransport:
        async def handle_async_request(self, request: Any) -> Any:
            entered.set()
            await asyncio.Event().wait()  # 永不返回，只能被取消
            raise AssertionError("unreachable")

        async def aclose(self) -> None:
            pass

    events: list[Any] = []
    meta = HttpxMeta(base_url="https://svc.test", retry=RetryPolicy(attempts=1))
    client = HttpxAsyncClient(meta, transport=HangingTransport())
    try:
        client.set_observer(events.append)
        task = asyncio.create_task(client.get("/x"))
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        await client.aclose()

    assert events[-1].outcome == "cancelled"
    assert client.breaker.state is CircuitState.CLOSED


class _RaisingLogger:
    """所有日志方法都抛异常，模拟坏 handler；日志必须是旁路."""

    def debug(self, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("log handler failed")

    def info(self, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("log handler failed")

    def warning(self, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("log handler failed")

    def exception(self, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("log handler failed")


def test_sync_logger_failure_does_not_change_request_result() -> None:
    """日志 handler 抛异常不能把 200 响应变成异常."""

    def handler(request: Any) -> Any:
        return httpx.Response(200, json={"ok": True})

    meta = HttpxMeta(base_url="https://svc.test")
    client = HttpxClient(meta, logger=_RaisingLogger(), transport=httpx.MockTransport(handler))
    try:
        response = client.get("/x")
        assert response.status_code == 200
    finally:
        client.close()


def test_sync_logger_failure_does_not_abort_retry() -> None:
    """重试日志抛异常不能中止重试，也不能改变熔断记账."""
    calls = 0

    def handler(request: Any) -> Any:
        nonlocal calls
        calls += 1
        return httpx.Response(503 if calls == 1 else 200)

    meta = HttpxMeta(
        base_url="https://svc.test",
        retry=_no_backoff(),
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = HttpxClient(meta, logger=_RaisingLogger(), transport=httpx.MockTransport(handler))
    try:
        assert client.get("/x").status_code == 200
    finally:
        client.close()
    assert calls == 2


async def test_async_logger_failure_does_not_change_request_result() -> None:
    """异步路径与同步语义一致：日志异常不改变返回结果与重试."""

    def handler(request: Any) -> Any:
        return httpx.Response(200, json={"ok": True})

    meta = HttpxMeta(base_url="https://svc.test")
    client = HttpxAsyncClient(meta, logger=_RaisingLogger(), transport=httpx.MockTransport(handler))
    try:
        response = await client.get("/x")
        assert response.status_code == 200
    finally:
        await client.aclose()
