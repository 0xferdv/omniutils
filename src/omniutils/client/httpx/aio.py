#!/usr/bin/python3

# @Author : 0xfe
# @File   : aio.py
# @Time   : 2026/12/05

"""异步 HTTP 客户端.

职责：提供 `HttpxAsyncClient`，在事件循环内复用异步连接池，并统一处理
重试、熔断、错误映射与观测事件.
依赖方向：依赖 helpers / meta / shared 与异步注册表；不依赖同步实现.
关键取舍：客户端绑定创建时的事件循环，跨 loop/进程直接报错；
重试等待使用 `asyncio.sleep`，不阻塞事件循环.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from typing import TYPE_CHECKING, Any, Self

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientError,
    ClientStateError,
)
from omniutils.client.httpx.helpers import (
    _DEFAULT_FAILURE_ON,
    _HTTP_CLIENT_ERROR_STATUS,
    _RETRY_STATUS,
    _load_httpx,
    _replayable_request_body,
)
from omniutils.client.httpx.meta import HttpxMeta
from omniutils.client.httpx.shared import _HttpxShared
from omniutils.client.registry import AsyncClientRegistry
from omniutils.client.resilience import CircuitBreaker
from omniutils.utils.log_safety import redact_url

if TYPE_CHECKING:
    import httpx


class HttpxAsyncClient(AsyncClientRegistry, _HttpxShared):
    """异步 HTTP 客户端，绑定创建时的事件循环.

    设计逻辑：`httpx.AsyncClient` 的连接池与后台任务都绑定事件循环，
    本类在首次使用时记录 loop 与 pid，跨 loop 或跨进程复用直接报错，
    避免在错误的事件循环里等待永远不会完成的任务.
    建池由 `asyncio.Lock` 单飞；熔断器内部仍用线程锁，保证指标读取安全.

    Args:
        meta (HttpxMeta): 连接与策略配置.
        logger (Any, optional): 注入的 logger；未传时按类名创建.
        transport (Any, optional): 测试或自定义异步 transport，生产路径通常为 `None`.

    Returns:
        HttpxAsyncClient: 构造出的异步客户端实例.

    Raises:
        ClientConfigError: `meta` 不是 `HttpxMeta`.
    """

    def __init__(self, meta: HttpxMeta, *, logger: Any = None, transport: Any = None) -> None:
        """初始化客户端，此时不建立连接.

        设计逻辑：构造只做内存赋值，不绑定事件循环也不创建 `AsyncClient`；
        这样允许在同步启动流程中登记配置，再在目标 loop 里 `start()` / `open()`.
        `transport` 注入点用于测试异步 transport 与自定义连接池.

        Args:
            meta (HttpxMeta): 连接与策略配置，必须是 `HttpxMeta`.
            logger (Any, optional): 注入的 logger；未传时按类名创建.
            transport (Any, optional): `httpx` 异步 transport，测试时可传
                `httpx.MockTransport`.

        Returns:
            无.

        Raises:
            ClientConfigError: `meta` 不是 `HttpxMeta`.
        """
        super().__init__(meta, logger=logger)
        self._transport = transport
        self._lock = asyncio.Lock()
        self._client: httpx.AsyncClient | None = None
        self._closed = False
        self._closing = False
        # 与同步实现一致：关闭动作推进世代，用于识别与关闭重叠的在途请求.
        self._generation = 0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pid: int | None = None
        self._started = False

    @property
    def meta(self) -> HttpxMeta:
        """构造时的配置对象.

        设计逻辑：配置不可变，直接返回同一对象；注册表与健康检查依赖该属性
        读取超时、重试与熔断参数，不需要额外副本.

        Args:
            无.

        Returns:
            HttpxMeta: 构造时传入的配置.
        """
        return self._meta

    @property
    def started(self) -> bool:
        """连接池是否已建立.

        设计逻辑：要求已启动、未关闭，且创建时的 pid 与当前进程一致；
        fork 子进程继承的异步连接池不可用，必须重新初始化.

        Args:
            无.

        Returns:
            bool: 已建立且属于当前进程为 `True`.
        """
        return self._started and not self._closed and (self._pid is None or self._pid == os.getpid())

    @property
    def bound_loop(self) -> asyncio.AbstractEventLoop | None:
        """客户端绑定的事件循环，尚未启动时为 `None`.

        设计逻辑：注册表据此判断实例能否在当前 loop 关闭或复用；
        绑定发生在首次 `_ensure_loop()`，之后不再改变.

        Args:
            无.

        Returns:
            asyncio.AbstractEventLoop | None: 绑定的事件循环.
        """
        return self._loop

    async def start(self) -> Self:
        """建立异步连接池，幂等.

        设计逻辑：首次调用时绑定当前事件循环并在 `asyncio.Lock` 内建池，
        后续并发调用看到已有客户端就直接返回；跨 loop 调用会报错，
        因为连接池不能迁移到另一个事件循环.

        Args:
            无.

        Returns:
            Self: 自身，便于链式调用.

        Raises:
            ClientStateError: 客户端已关闭，或跨事件循环/进程复用.
            ClientConfigError: 缺少 `httpx` 依赖.
        """
        await self._ensure_client()
        return self

    @property
    def closed(self) -> bool:
        """客户端是否已关闭.

        设计逻辑：关闭标记在锁内切换，注册表据此拒绝复用；
        关闭失败时恢复为 `False`，允许调用方重试释放资源.

        Args:
            无.

        Returns:
            bool: 已关闭为 `True`.
        """
        return self._closed

    @property
    def breaker(self) -> CircuitBreaker:
        """当前熔断器，便于观测.

        设计逻辑：返回内部同一实例，健康检查与指标导出读取到的状态
        与请求路径使用的一致，不会出现两套失败计数.

        Args:
            无.

        Returns:
            CircuitBreaker: 构造时创建的熔断器实例.
        """
        return self._breaker

    def _ensure_loop(self) -> None:
        """绑定并校验当前事件循环与进程.

        设计逻辑：首次调用记录 loop 与 pid，之后每次操作都校验；
        异步连接池、锁与后台任务都不能跨 loop 复用，提前报错比在错误
        loop 上等待更安全.
        同 loop 的并发调用无竞争，不需要加锁.

        Args:
            无.

        Returns:
            无.

        Raises:
            ClientStateError: 当前 loop 或进程与绑定值不一致.
        """
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
            self._pid = os.getpid()
            return
        if loop is not self._loop or os.getpid() != self._pid:
            raise ClientStateError("HttpxAsyncClient cannot be reused across event loops or processes")

    async def _ensure_client(self) -> httpx.AsyncClient:
        """返回可用异步连接池，必要时在锁内创建.

        设计逻辑：已注入或已建好的客户端只做关闭检查并标记 `started`，
        避免健康检查误报未启动；未建池时在 `asyncio.Lock` 内二次检查，
        保证同一 loop 上的并发启动只创建一套连接池.
        建池前先校验 loop 绑定，跨 loop 调用不会创建出无法使用的客户端.

        Args:
            无.

        Returns:
            httpx.AsyncClient: 已创建的异步客户端.

        Raises:
            ClientStateError: 客户端已关闭，或跨事件循环/进程复用.
            ClientConfigError: 缺少 `httpx` 依赖.
        """
        self._ensure_loop()
        client = self._client
        if client is not None:
            if self._closed or self._closing:
                raise ClientStateError(f"{type(self).__name__} is closed")
            # 注入或已建好的客户端也要标记 `started`，否则健康检查会误报未启动.
            self._started = True
            return client
        async with self._lock:
            if self._closed or self._closing:
                raise ClientStateError("HttpxAsyncClient is closed")
            if self._client is None:
                httpx = _load_httpx()
                kwargs = self._client_kwargs()
                if self._transport is not None:
                    kwargs["transport"] = self._transport
                self._client = httpx.AsyncClient(**kwargs)
            self._started = True
            return self._client

    def _check_operation(self, generation: int, cause: BaseException | None = None) -> None:
        """若请求期间发生关闭动作，转成不可重试的本地状态错误.

        与同步实现一致：`_generation` 只在事件循环线程内、`_lock` 下修改，
        请求也运行在同一循环，读取计数无需再加锁.

        Args:
            generation (int): 请求开始时记录的关闭世代.
            cause (BaseException | None): 触发检查的原始异常.

        Raises:
            ClientStateError: 请求与关闭动作重叠.
        """
        if self._generation != generation or self._closed or self._closing:
            raise ClientStateError("HttpxAsyncClient was closed during the operation") from cause

    async def request(self, method: str, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送一次异步 HTTP 请求.

        设计逻辑：本方法只做观测包装，异常路径发出 `failure` 或
        `circuit_open` 事件后原样抛出；重试、熔断与错误映射在 `_request()`.
        与同步版的行为差异仅在等待与取消语义：重试等待让出事件循环，
        调用方取消时当前请求与退避都会被取消.

        Args:
            method (str): HTTP 方法，内部统一转大写；空串报配置错误.
            url (str): 相对 `base_url` 的路径或绝对 URL，写入日志前脱敏.
            retry (bool | None, optional): 是否重试；`None` 表示仅幂等方法
                重试，显式 `True` 由调用方承担重复执行风险.
            **kwargs: 原样传给 `httpx`，如 `params` / `json` / `data` / `headers`.

        Returns:
            httpx.Response: 状态码满足 `raise_for_status` 要求的响应.

        Raises:
            ClientTimeoutError: 请求超时.
            ClientPoolExhaustedError: 本地连接池在等待期限内未拿到连接，
                不重试也不计入熔断.
            ClientConnectionError: 建连失败或连接中断.
            ClientResponseError: 4xx，且 `raise_for_status=True`.
            ClientServerError: 5xx，同时计入熔断失败.
            ClientOperationError: 其它驱动错误.
            ClientCircuitOpenError: 熔断器打开或半开探测名额已满.
            ClientStateError: 客户端已关闭或跨事件循环/进程使用.
        """
        operation = str(method).upper()
        started = time.perf_counter()
        try:
            response = await self._request(method, url, retry=retry, **kwargs)
        except BaseException as err:
            if isinstance(err, asyncio.CancelledError):
                # 取消不是后端失败：与 `_observed()` 口径一致，避免污染失败率.
                outcome = "cancelled"
            elif isinstance(err, ClientCircuitOpenError):
                outcome = "circuit_open"
            else:
                outcome = "failure"
            self._emit(operation, outcome, duration=time.perf_counter() - started, error=type(err).__name__)
            raise
        if self._status_is_failure(response.status_code):
            # raise_for_status=False 时 5xx/429 以返回值形式出现，指标仍要如实记为失败.
            self._emit(
                operation,
                "failure",
                duration=time.perf_counter() - started,
                error=f"HTTP {response.status_code}",
            )
        else:
            self._emit(operation, "success", duration=time.perf_counter() - started)
        return response

    async def _request(self, method: str, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送异步 HTTP 请求并处理重试与熔断，不含观测包装.

        设计逻辑：整个重试循环处于同一个 `async_guard()` 内，熔断按逻辑调用
        计数，单次重试失败不会重复累计；等待用 `asyncio.sleep`，不阻塞
        事件循环.
        可重试响应先 `aclose()` 再等待，避免连接泄漏.
        取消异常会穿过重试层，不会把取消误判为可重试错误.

        Args:
            method (str): HTTP 方法，内部统一转大写.
            url (str): 请求地址.
            retry (bool | None, optional): 是否重试；`None` 按方法幂等性判断.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 完成状态码检查后的响应.

        Raises:
            ClientConfigError: 方法为空或缺少 `httpx` 依赖.
            ClientCircuitOpenError: 熔断器打开.
            ClientError: 重试耗尽或不可重试的映射后错误.
            asyncio.CancelledError: 调用方取消，原样传播.
        """
        method = str(method).upper()
        if not method:
            raise ClientConfigError("HTTP method must not be empty")
        attempts = self._attempts(method, retry)
        if attempts > 1 and not _replayable_request_body(kwargs):
            # 文件对象、生成器与异步迭代器只能消费一次；重试会发送截断或空体.
            if retry:
                with suppress(Exception):  # 日志是旁路：handler 异常不能改变请求行为
                    self._logger.warning(
                        "%s %s has a non-replayable body; retries are disabled",
                        method,
                        redact_url(url),
                    )
            attempts = 1
        client = await self._ensure_client()
        async with self._lock:
            if self._closed or self._closing:
                raise ClientStateError("HttpxAsyncClient is closed")
            generation = self._generation
        async with self._breaker.async_guard(failure_on=_DEFAULT_FAILURE_ON) as outcome:
            attempt = 0
            while True:
                attempt += 1
                started = time.perf_counter()
                try:
                    response = await client.request(method, url, **kwargs)
                except ClientError as err:
                    self._check_operation(generation, err)
                    raise
                except Exception as err:
                    self._check_operation(generation, err)
                    mapped = self._map_error(err, method, url)
                    self._check_operation(generation, err)
                    if attempt >= attempts or not self._retryable(mapped):
                        raise mapped from err
                    delay = self._meta.retry.delay(attempt)
                    self._log_retry(method, url, attempt, attempts, delay, f"{type(err).__name__}: {err}")
                    self._emit(
                        method,
                        "retry",
                        duration=time.perf_counter() - started,
                        attempt=attempt,
                        error=type(err).__name__,
                    )
                    await asyncio.sleep(delay)
                    continue
                if response.status_code in _RETRY_STATUS and attempt < attempts:
                    delay = self._retry_delay(attempt, response)
                    self._log_retry(method, url, attempt, attempts, delay, f"HTTP {response.status_code}")
                    self._emit(
                        method,
                        "retry",
                        duration=time.perf_counter() - started,
                        attempt=attempt,
                        error=f"HTTP {response.status_code}",
                    )
                    with suppress(Exception):  # 关闭失败不能掩盖真正的重试原因
                        await response.aclose()
                    await asyncio.sleep(delay)
                    continue
                self._check_response(response, method)
                if self._status_is_failure(response.status_code):
                    # raise_for_status=False 时 5xx/429 不抛异常，仍需让熔断器看到后端失败.
                    outcome.mark_failure()
                with suppress(Exception):  # 日志是旁路：handler 异常不能改变返回结果
                    self._logger.debug(
                        "%s %s -> %d（%.0f ms）",
                        method,
                        redact_url(response.url),
                        response.status_code,
                        (time.perf_counter() - started) * 1000,
                    )
                return response

    async def get(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送异步 GET 请求.

        设计逻辑：GET 是幂等方法，`retry=None` 时按 `RetryPolicy.attempts`
        启用重试；具体条件、退避与错误映射由 `request()` 统一处理.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 使用幂等默认策略.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return await self.request("GET", url, retry=retry, **kwargs)

    async def head(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送异步 HEAD 请求.

        设计逻辑：HEAD 与 GET 同为幂等方法，默认允许重试；
        响应通常没有响应体，仍按统一状态码规则检查.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 使用幂等默认策略.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return await self.request("HEAD", url, retry=retry, **kwargs)

    async def options(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送异步 OPTIONS 请求.

        设计逻辑：OPTIONS 属于幂等方法，默认允许重试；
        常用于能力探测或 CORS 预检，失败语义与其它请求一致.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 使用幂等默认策略.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return await self.request("OPTIONS", url, retry=retry, **kwargs)

    async def post(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送异步 POST 请求，默认不重试.

        设计逻辑：POST 不是幂等方法，`retry=None` 只尝试一次；
        业务确认服务端可去重后可显式传 `retry=True`，重复执行风险由调用方承担.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 表示不重试.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return await self.request("POST", url, retry=retry, **kwargs)

    async def put(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送异步 PUT 请求.

        设计逻辑：PUT 被 RFC 定义为幂等，默认允许重试；
        调用方若把 PUT 用于非幂等语义，应显式传 `retry=False`.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 使用幂等默认策略.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return await self.request("PUT", url, retry=retry, **kwargs)

    async def patch(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送异步 PATCH 请求，默认不重试.

        设计逻辑：PATCH 通常按增量修改，重复执行可能叠加变更，因此
        `retry=None` 只尝试一次；显式 `retry=True` 需要服务端支持幂等处理.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 表示不重试.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return await self.request("PATCH", url, retry=retry, **kwargs)

    async def delete(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送异步 DELETE 请求.

        设计逻辑：DELETE 在 HTTP 语义中幂等，默认允许重试；
        删除不存在的资源通常仍返回成功，具体由服务端契约决定.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 使用幂等默认策略.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return await self.request("DELETE", url, retry=retry, **kwargs)

    @asynccontextmanager
    async def stream(self, method: str, url: str, **kwargs: Any) -> AsyncIterator[httpx.Response]:
        """异步流式请求，不做重试.

        设计逻辑：流式响应一旦开始读取就无法安全重放，因此不纳入重试循环；
        观测覆盖整个 `async with` 体，调用方读取响应体或抛异常都会计入事件.
        进入与退出都经过异步上下文管理器，异常路径同样会释放响应.

        Args:
            method (str): HTTP 方法，内部统一转大写；空串会报配置错误.
            url (str): 相对 `base_url` 的路径或绝对 URL.
            **kwargs: 原样传给 `httpx` 的参数.

        Yields:
            httpx.Response: 尚未读取响应体的响应对象，由调用方负责读取.

        Returns:
            无直接返回值；响应对象通过 `Yields` 产出.

        Raises:
            ClientConfigError: 方法为空或缺少 `httpx` 依赖.
            ClientError: 建立流或检查状态码失败时的映射异常.
            ClientCircuitOpenError: 熔断器打开.
            asyncio.CancelledError: 调用方取消，原样传播.
        """
        method = str(method).upper()
        if not method:
            raise ClientConfigError("HTTP method must not be empty")
        async with self._aobserved(method) as note, self._stream(method, url, **kwargs) as response:
            if self._status_is_failure(response.status_code):
                # raise_for_status=False 时返回的 5xx/429 也要在指标里体现为失败.
                note.mark_failure(f"HTTP {response.status_code}")
            yield response

    @asynccontextmanager
    async def _stream(self, method: str, url: str, **kwargs: Any) -> AsyncIterator[httpx.Response]:
        """异步流式请求实现，不做重试与观测包装.

        异常映射边界与同步 `_stream()` 相同：只映射建立流与检查状态码阶段的错误，
        以及调用方读取响应体时驱动抛出的 `HTTPError`.
        熔断上下文包住整个流生命周期，读取中途断开也按后端失败计数；
        业务代码抛出的非驱动异常保持原类型，避免堆栈失真.

        Args:
            method (str): HTTP 方法，内部统一转大写.
            url (str): 请求地址.
            **kwargs: 原样传给 `httpx`.

        Yields:
            httpx.Response: 尚未读取响应体的响应对象.

        Raises:
            ClientError: 建流、状态码检查或读取时驱动抛出的映射异常.
            ClientCircuitOpenError: 熔断器打开.
            asyncio.CancelledError: 调用方取消，原样传播.
        """
        method = str(method).upper()
        httpx = _load_httpx()
        client = await self._ensure_client()
        async with (
            self._breaker.async_guard(failure_on=_DEFAULT_FAILURE_ON) as outcome,
            AsyncExitStack() as stack,
        ):
            try:
                response = await stack.enter_async_context(client.stream(method, url, **kwargs))
                # 异步流式响应尚未读取，直接访问 `.text` 会抛 ResponseNotRead；
                # 错误状态先读有限前缀，保证异常里带诊断信息.
                body = (
                    await self._astream_error_body(response)
                    if self._meta.raise_for_status and response.status_code >= _HTTP_CLIENT_ERROR_STATUS
                    else None
                )
                self._check_response(response, method, body=body)
                if self._status_is_failure(response.status_code):
                    # raise_for_status=False 时 5xx/429 以返回值形式出现，仍需计入熔断失败.
                    outcome.mark_failure()
            except ClientError:
                raise
            except Exception as err:
                raise self._map_error(err, method, url) from err
            try:
                yield response
            except ClientError:
                raise
            except Exception as err:
                if isinstance(err, httpx.HTTPError):
                    raise self._map_error(err, method, url) from err
                raise

    async def aclose(self) -> None:
        """关闭异步连接池，可重复调用.

        关闭被取消或失败时恢复可重试状态，不在资源尚未释放时清空引用.

        设计逻辑：先校验当前事件循环与进程，跨 loop 关闭会破坏驱动内部任务，
        直接拒绝；关闭在锁外执行，失败时把客户端放回并恢复 `_closed=False`，
        调用方可以重试，成功后才清空引用.

        Args:
            无.

        Returns:
            无.

        Raises:
            ClientStateError: 在当前 loop 之外调用，或实例跨进程使用.
            asyncio.CancelledError: 关闭过程被取消，引用保持可重试.
            Exception: 驱动关闭连接池时抛出的异常.
        """
        self._ensure_loop()
        if self._closed:
            return
        async with self._lock:
            if self._closed or self._closing:
                return
            # 先推进世代并标记关闭中：与本次关闭重叠的在途请求会收到
            # ClientStateError，而不是对已关闭的连接池重试.
            self._closing = True
            self._generation += 1
            client = self._client
        if client is None:
            async with self._lock:
                self._closed = True
                self._closing = False
            return
        try:
            await client.aclose()
        except BaseException:
            async with self._lock:
                if self._client is None:
                    self._client = client
                self._closed = False
                self._closing = False
            raise
        async with self._lock:
            if self._client is client:
                self._client = None
            self._closed = True
            self._closing = False

    async def __aenter__(self) -> Self:
        """进入异步上下文时启动并返回资源.

        设计逻辑：上下文语义等价于显式 `start()`，让连接池生命周期与
        `async with` 语句对齐；退出时必须调用 `aclose()` 释放连接.

        Args:
            无.

        Returns:
            Self: 已启动的自身.

        Raises:
            ClientStateError: 客户端已关闭或跨事件循环复用.
            ClientConfigError: 缺少 `httpx` 依赖.
        """
        await self._ensure_client()
        return self

    async def __aexit__(self, *exc: object) -> None:
        """退出异步上下文时关闭资源.

        设计逻辑：无论 `async with` 体内是否抛异常都关闭连接池；
        取消与关闭异常按 Python 上下文管理器语义传播.

        Args:
            *exc: 上下文管理器协议传入的异常三元组，本实现不区分类型.

        Returns:
            无.

        Raises:
            ClientStateError: 在当前 loop 之外调用，或实例跨进程使用.
            asyncio.CancelledError: 关闭过程被取消，引用保持可重试.
            Exception: 关闭连接池失败时原样抛出.
        """
        await self.aclose()
