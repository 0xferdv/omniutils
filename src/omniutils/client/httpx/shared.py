#!/usr/bin/python3

# @Author : 0xfe
# @File   : shared.py
# @Time   : 2026/12/05

"""同步/异步 HTTP 客户端共享的熔断、重试与错误映射.

职责：把两端完全一致的策略与错误语义收敛到一处，具体客户端只保留 I/O 差异，
例如同步用 `time.sleep`、异步用 `asyncio.sleep`.
依赖方向：只依赖 helpers、meta、resilience 与 log_safety，不依赖具体客户端，
避免客户端与共享基类之间形成循环继承.
关键取舍：错误先映射成 `ClientError` 再决定是否重试；本地连接池耗尽不重试、
也不计入熔断失败，因为它表示本地排队压力而不是后端故障，重试只会加剧排队.
"""

from __future__ import annotations

import logging
from contextlib import suppress
from typing import TYPE_CHECKING, Any

from omniutils.client.errors import (
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientOperationError,
    ClientPoolExhaustedError,
    ClientResponseError,
    ClientServerError,
    ClientTimeoutError,
)
from omniutils.client.httpx.helpers import (
    _HTTP_CLIENT_ERROR_STATUS,
    _HTTP_SERVER_ERROR_STATUS,
    _HTTP_TOO_MANY_REQUESTS_STATUS,
    _IDEMPOTENT,
    _load_httpx,
    _retry_after_seconds,
    _safe_error_text,
)
from omniutils.client.httpx.meta import HttpxMeta
from omniutils.client.resilience import CircuitBreaker
from omniutils.utils.log_safety import redact_url

if TYPE_CHECKING:
    import httpx


class _HttpxShared:
    """同步/异步客户端共用的配置、熔断与错误映射.

    设计逻辑：本类不持有任何连接，只持有不可变配置与线程安全熔断器；
    连接池由子类按同步/异步各自管理，避免把线程锁与事件循环锁混在同一个
    生命周期里，也让熔断计数在两端保持一致语义.
    """

    def __init__(self, meta: HttpxMeta, *, logger: Any = None) -> None:
        if not isinstance(meta, HttpxMeta):
            raise ClientConfigError(f"{type(self).__name__} requires HttpxMeta; got {type(meta).__name__}")
        self._meta = meta
        self._logger = logger or logging.getLogger(f"{__name__}.{type(self).__name__}")
        self._breaker = CircuitBreaker(meta.circuit, name=type(self).__name__, logger=self._logger)

    def _client_kwargs(self) -> dict[str, Any]:
        """把 `HttpxMeta` 翻译成 `httpx` 客户端构造参数.

        设计逻辑：延迟到建池时才调用，未安装 `httpx` 时不会在构造配置阶段报错；
        `timeout` 拆成单次尝试的读写/池等待超时与建连超时（每次重试重新计时），
        `limits` 同时约束总连接数与空闲长连接数，保证资源上限来自配置而不是驱动默认值.
        代理为 `None` 时不传该键，避免覆盖 `trust_env` 从环境变量读取到的代理.

        Args:
            无.

        Returns:
            dict[str, Any]: 可直接展开给 `httpx.Client` / `httpx.AsyncClient`
                的关键字参数.

        Raises:
            ClientConfigError: 未安装 `httpx`.
        """
        httpx = _load_httpx()
        kwargs = {
            "base_url": self._meta.base_url,
            "headers": dict(self._meta.headers),
            "timeout": httpx.Timeout(self._meta.timeout, connect=self._meta.connect_timeout),
            "limits": httpx.Limits(
                max_connections=self._meta.max_connections,
                max_keepalive_connections=self._meta.max_keepalive,
            ),
            "verify": self._meta.verify,
            "trust_env": self._meta.trust_env,
            "follow_redirects": self._meta.follow_redirects,
        }
        if self._meta.proxy is not None:
            kwargs["proxy"] = self._meta.proxy
        return kwargs

    def _attempts(self, method: str, retry: bool | None) -> int:
        """计算本次逻辑调用允许的尝试次数.

        设计逻辑：`retry=None` 时只对幂等方法启用重试，避免 POST/PATCH
        在服务端已执行但响应丢失时被重复写入；显式 `retry=True/False`
        由调用方承担幂等责任.
        非重试路径固定为 1 次.

        Args:
            method (str): 已归一为大写的 HTTP 方法.
            retry (bool | None): 调用方显式覆盖；`None` 走幂等集合判断.

        Returns:
            int: 总尝试次数，至少为 1.
        """
        should_retry = method in _IDEMPOTENT if retry is None else bool(retry)
        return self._meta.retry.attempts if should_retry else 1

    def _retry_delay(self, attempt: int, response: Any = None) -> float:
        """计算重试等待，有 `Retry-After` 秒数时取两者较大值，但不超过上限.

        设计逻辑：`Retry-After` 只是服务端建议，仍需受 `max_delay` 约束，
        防止异常响应让调用方长时间阻塞；取较大值保证退避不会比本地策略更激进，
        也不会在服务端明确要求更久时立刻重试.

        Args:
            attempt (int): 失败尝试序号，从 1 开始.
            response (Any, optional): 触发重试的响应，连接错误时为 `None`.

        Returns:
            float: 等待秒数，非负且不超过 `RetryPolicy.max_delay`.

        Raises:
            无: 无 `Retry-After` 或解析失败时退回策略计算的退避时间.
        """
        delay = self._meta.retry.delay(attempt)
        if response is not None:
            hint = _retry_after_seconds(response)
            if hint is not None:
                delay = max(delay, min(hint, self._meta.retry.max_delay))
        return delay

    def _map_error(self, err: Exception, method: str, url: str) -> ClientError:
        """把驱动异常映射成稳定的 `ClientError` 子类.

        设计逻辑：判断顺序从具体到一般，`PoolTimeout` 必须先于
        `TimeoutException`，否则本地池耗尽会被误判为后端超时并进入重试与熔断.
        URL 与异常文本都先脱敏，映射结果可以安全写入日志或向上传递.

        Args:
            err (Exception): `httpx` 抛出的原始异常.
            method (str): 请求方法，用于错误消息.
            url (str): 原始请求地址，写入错误前会脱敏.

        Returns:
            ClientError: 对应的客户端异常；未知异常归为 `ClientOperationError`.

        Raises:
            ClientConfigError: 未安装 `httpx`，无法判断异常类型.
        """
        httpx = _load_httpx()
        where = f"{method} {redact_url(url)}"
        detail = _safe_error_text(err)
        if isinstance(err, httpx.PoolTimeout):
            # 本地连接池排满不是后端故障：不重试，也不计入熔断失败.
            return ClientPoolExhaustedError(f"{where} connection pool exhausted: {detail}")
        if isinstance(err, (httpx.UnsupportedProtocol, httpx.InvalidURL, httpx.LocalProtocolError)):
            # 相对 URL、非法协议/头部等本地请求构造错误与后端无关：
            # 按配置错误上报，既避免重试放大，也避免触发熔断.
            return ClientConfigError(f"{where} invalid request: {detail}")
        if isinstance(err, httpx.TimeoutException):
            return ClientTimeoutError(f"{where} timed out: {detail}")
        if isinstance(err, httpx.TransportError):
            return ClientConnectionError(f"{where} connection failed: {detail}")
        if isinstance(err, httpx.HTTPError):
            return ClientOperationError(f"{where} request failed: {detail}")
        return ClientOperationError(f"{where} unexpected error: {type(err).__name__}: {detail}")

    def _retryable(self, mapped: ClientError) -> bool:
        """判断映射后的错误是否值得重试.

        本地连接池耗尽虽然是超时子类，但重试只会加剧排队，按约定不重试.
        5xx 由状态码分支处理，这里不把 `ClientServerError` 视为可重试，
        避免与响应重试逻辑重复计数.

        Args:
            mapped (ClientError): `_map_error()` 的映射结果.

        Returns:
            bool: 连接失败或真正的操作超时返回 `True`.
        """
        return isinstance(mapped, (ClientConnectionError, ClientTimeoutError)) and not isinstance(
            mapped, ClientPoolExhaustedError
        )

    @staticmethod
    def _status_is_failure(status: int) -> bool:
        """判断已返回的响应是否仍应计为后端失败（5xx 与 429）.

        Args:
            status (int): HTTP 状态码.

        Returns:
            bool: 后端过载或服务端错误返回 `True`.

        设计逻辑：`raise_for_status=False` 时 5xx/429 以返回值形式出现，
        不抛异常就无法被熔断器与指标看到；这里给出统一判定，
        让同步、异步、请求与流式四条路径使用同一条规则.
        普通 4xx 表示后端已响应，调用方请求有问题，不应触发熔断.
        """
        return status >= _HTTP_SERVER_ERROR_STATUS or status == _HTTP_TOO_MANY_REQUESTS_STATUS

    def _response_error(self, response: httpx.Response, method: str, *, body: str | None = None) -> ClientError:
        """把非成功响应转换成带上下文的客户端异常.

        设计逻辑：5xx 归为 `ClientServerError` 以便熔断器把它计为后端故障，
        其余 4xx 归为 `ClientResponseError`，避免客户端参数错误触发熔断.
        响应体只截取前 200 个字符，既保留排障信息又限制异常对象大小.
        流式响应尚未读取时传入 `body`；直接访问 `.text` 会抛 `ResponseNotRead`.

        Args:
            response (httpx.Response): 已收到的响应.
            method (str): 请求方法.
            body (str | None, optional): 已读取的响应体前缀；None 时从
                已缓冲的响应中读取.

        Returns:
            ClientError: `ClientServerError` 或 `ClientResponseError`.

        Raises:
            无: 读取响应体失败时降级为空串，不覆盖状态码错误.
        """
        if body is None:
            try:
                body = (response.text or "")[:200]
            except Exception:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
                body = ""
        message = f"{method} {redact_url(response.url)} returned {response.status_code}"
        url = redact_url(response.url)
        if response.status_code >= _HTTP_SERVER_ERROR_STATUS:
            return ClientServerError(
                message,
                status_code=response.status_code,
                method=method,
                url=url,
                body=body,
            )
        return ClientResponseError(
            message,
            status_code=response.status_code,
            method=method,
            url=url,
            body=body,
        )

    def _stream_error_body(self, response: httpx.Response, limit: int = 2048) -> str:
        """同步读取流式错误响应的有限前缀，用于诊断.

        Args:
            response (httpx.Response): 尚未读取的流式响应.
            limit (int, optional): 最多读取的字节数，默认 2048.

        Returns:
            str: 解码后的前 200 个字符；读取失败时为空串.

        设计逻辑：错误响应体常有诊断价值，但流式响应不能直接 `.text`
        （会抛 `ResponseNotRead`），也不能无界读取；这里只取有限前缀，
        解码失败用替换字符，绝不因为读取诊断信息而覆盖状态码异常.
        """
        try:
            chunks: list[bytes] = []
            size = 0
            for chunk in response.iter_bytes():
                chunks.append(chunk)
                size += len(chunk)
                if size >= limit:
                    break
            encoding = response.encoding or "utf-8"
            return b"".join(chunks)[:limit].decode(encoding, "replace")[:200]
        except Exception:  # noqa: BLE001 - 读取诊断信息失败不应掩盖状态码错误
            return ""

    async def _astream_error_body(self, response: httpx.Response, limit: int = 2048) -> str:
        """异步读取流式错误响应的有限前缀，语义与 `_stream_error_body` 一致.

        Args:
            response (httpx.Response): 异步流式响应.
            limit (int, optional): 最多读取的字节数，默认 2048.

        Returns:
            str: 解码后的前 200 个字符；读取失败时为空串.
        """
        try:
            chunks: list[bytes] = []
            size = 0
            async for chunk in response.aiter_bytes():
                chunks.append(chunk)
                size += len(chunk)
                if size >= limit:
                    break
            encoding = response.encoding or "utf-8"
            return b"".join(chunks)[:limit].decode(encoding, "replace")[:200]
        except Exception:  # noqa: BLE001 - 读取诊断信息失败不应掩盖状态码错误
            return ""

    def _check_response(self, response: httpx.Response, method: str, *, body: str | None = None) -> None:
        """按配置检查状态码，失败时抛出映射后的异常.

        设计逻辑：只有 `raise_for_status=True` 且状态码 `>= 400` 才抛错；
        重定向是否跟随由 `follow_redirects` 控制，这里不把 3xx 当失败.

        Args:
            response (httpx.Response): 待检查的响应.
            method (str): 请求方法，用于异常消息.
            body (str | None, optional): 已读取的响应体前缀；流式响应必须传入.

        Returns:
            无.

        Raises:
            ClientServerError: 状态码 `>= 500`.
            ClientResponseError: 状态码 `400-499`.
        """
        if self._meta.raise_for_status and response.status_code >= _HTTP_CLIENT_ERROR_STATUS:
            raise self._response_error(response, method, body=body)

    def _log_retry(self, method: str, url: str, attempt: int, attempts: int, delay: float, reason: str) -> None:
        """记录一次重试，URL 与原因均做脱敏与转义.

        设计逻辑：重试日志放在真正 sleep 之前，排障时能明确看到等待窗口；
        原因文本可能来自驱动，必须先转义，防止 CR/LF 伪造日志行.
        日志是旁路：handler 异常不能中止重试或改变调用结果.

        Args:
            method (str): HTTP 方法.
            url (str): 请求地址，写入日志前脱敏.
            attempt (int): 当前失败尝试序号，从 1 开始.
            attempts (int): 总尝试次数.
            delay (float): 本次等待秒数.
            reason (str): 失败原因，写入日志前转义控制字符.

        Returns:
            无.
        """
        with suppress(Exception):
            self._logger.warning(
                "%s %s failed on attempt %d/%d; retrying in %.3fs: %s",
                method,
                redact_url(url),
                attempt,
                attempts,
                delay,
                _safe_error_text(reason),
            )
