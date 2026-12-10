#!/usr/bin/python3

# @Author : 0xfe
# @File   : client.py
# @Time   : 2026/12/05

"""同步 HTTP 客户端.

职责：提供 `HttpxClient`，在同步代码里复用连接池，并统一处理重试、熔断、
错误映射与观测事件.
依赖方向：依赖 helpers / meta / shared 与注册表；不依赖异步实现，
两端共享策略但不共享连接.
关键取舍：构造不建连，首次请求才建池；重试等待阻塞当前线程；
只有幂等方法在 `retry=None` 时自动重试.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, suppress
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
from omniutils.client.registry import SyncClientRegistry
from omniutils.client.resilience import CircuitBreaker
from omniutils.utils.log_safety import redact_url

if TYPE_CHECKING:
    import httpx


class HttpxClient(SyncClientRegistry, _HttpxShared):
    """同步 HTTP 客户端，可在线程间共享.

    设计逻辑：实例只持有不可变配置、线程安全熔断器与一个受 `RLock` 保护的
    `httpx.Client`；连接池在 `start()` 或首次请求时才建立，构造阶段不做 I/O，
    满足注册表在锁内登记实例的约束.
    配置不可变、连接池本身线程安全，因此多个线程可共享同一实例；
    关闭与建池都在锁内切换引用，避免重复建池或使用已关闭连接.

    Args:
        meta (HttpxMeta): 连接与策略配置.
        logger (Any, optional): 注入的 logger；未传时按类名创建.
        transport (Any, optional): 测试或自定义 transport，生产路径通常为 `None`.

    Returns:
        HttpxClient: 构造出的同步客户端实例.

    Raises:
        ClientConfigError: `meta` 不是 `HttpxMeta`.
    """

    def __init__(self, meta: HttpxMeta, *, logger: Any = None, transport: Any = None) -> None:
        """初始化客户端，此时不建立连接.

        设计逻辑：构造只做内存赋值，注册表 `init()` 在持锁期间不会触发网络 I/O；
        `httpx.Client` 延迟到 `start()` 或首次请求才创建，未安装 `httpx` 时仍可
        先登记配置、在统一启动阶段再暴露依赖缺失.
        `transport` 注入点用于测试与自定义连接池，生产路径通常保持 `None`.

        Args:
            meta (HttpxMeta): 连接与策略配置，必须是 `HttpxMeta`.
            logger (Any, optional): 注入的 logger；未传时按类名创建.
            transport (Any, optional): `httpx` transport，测试时可传
                `httpx.MockTransport`.

        Returns:
            无.

        Raises:
            ClientConfigError: `meta` 不是 `HttpxMeta`.
        """
        super().__init__(meta, logger=logger)
        self._transport = transport
        self._lock = threading.RLock()
        self._client: httpx.Client | None = None
        self._closed = False
        self._closing = False
        self._generation = 0
        self._started = False

    @property
    def meta(self) -> HttpxMeta:
        """构造时的配置对象.

        设计逻辑：配置不可变，直接返回同一对象即可；注册表用相等性判断
        同名客户端是否可复用，调用方也可据此读取超时与重试参数做上层决策.

        Args:
            无.

        Returns:
            HttpxMeta: 构造时传入的配置.
        """
        return self._meta

    @property
    def started(self) -> bool:
        """连接池是否已建立.

        设计逻辑：同时要求已启动、未关闭且仍属于当前进程；fork 出的子进程
        继承的是父进程连接池，不能报告为可用，否则会在错误进程里复用连接.

        Args:
            无.

        Returns:
            bool: 已建立且当前进程可用为 `True`.
        """
        return self._started and not self._closed and not self._is_foreign_process()

    def start(self) -> Self:
        """建立连接池，幂等.

        设计逻辑：注册表 `open()` 与上下文入口都走这里；已存在连接池时只返回，
        重复调用不会重新建池.
        建池在实例锁内完成，避免多线程同时创建两套连接.

        Args:
            无.

        Returns:
            Self: 自身，便于链式调用.

        Raises:
            ClientStateError: 客户端已关闭.
            ClientConfigError: 缺少 `httpx` 依赖.
        """
        self._ensure_client()
        return self

    @property
    def closed(self) -> bool:
        """客户端是否已关闭.

        设计逻辑：关闭后实例不可再次启动，注册表据此决定是否允许同名重建；
        该标记在锁内切换，关停失败时会恢复为 `False` 以便重试.

        Args:
            无.

        Returns:
            bool: 已关闭为 `True`.
        """
        return self._closed

    @property
    def breaker(self) -> CircuitBreaker:
        """当前熔断器，便于观测.

        设计逻辑：暴露同一个线程安全实例而不是快照，健康检查与指标导出
        可以直接读取 `state` / `snapshot()`，不会与内部重试逻辑产生第二份计数.

        Args:
            无.

        Returns:
            CircuitBreaker: 构造时创建的熔断器实例.
        """
        return self._breaker

    def _ensure_client(self) -> httpx.Client:
        """返回可用连接池，必要时在锁内创建.

        设计逻辑：先绑定进程再取锁，fork 子进程会在建池前被拒绝，避免复用
        父进程继承的套接字；锁内二次检查 `_closed` 与 `_client`，
        防止并发关闭与并发建池交错.
        建池参数来自 `_client_kwargs()`，注入的 transport 只在测试或自定义
        连接池场景替换默认实现.

        Args:
            无.

        Returns:
            httpx.Client: 已创建的同步客户端.

        Raises:
            ClientStateError: 客户端已关闭，或实例在其它进程使用过.
            ClientConfigError: 缺少 `httpx` 依赖.
        """
        self._bind_process()
        with self._lock:
            if self._closed or self._closing:
                raise ClientStateError("HttpxClient is closed")
            if self._client is None:
                httpx = _load_httpx()
                kwargs = self._client_kwargs()
                if self._transport is not None:
                    kwargs["transport"] = self._transport
                self._client = httpx.Client(**kwargs)
            self._started = True
            return self._client

    @contextmanager
    def _operation(self) -> Iterator[int]:
        """为一次逻辑操作登记生命周期世代.

        Returns:
            Iterator[int]: 操作开始时的世代；关闭动作会递增世代，用于识别在途关闭竞态.

        Raises:
            ClientStateError: 客户端已关闭或正在关闭.
        """
        with self._lock:
            if self._closed or self._closing:
                raise ClientStateError("HttpxClient is closed")
            generation = self._generation
        yield generation

    def _check_operation(self, generation: int, cause: BaseException | None = None) -> None:
        """若操作期间发生关闭动作，转成不可重试的本地状态错误.

        Args:
            generation (int): `_operation()` 返回的世代.
            cause (BaseException | None): 触发检查的原始异常.

        Raises:
            ClientStateError: 操作与关闭动作重叠.
        """
        with self._lock:
            changed = self._generation != generation or self._closed or self._closing
        if changed:
            raise ClientStateError("HttpxClient was closed during the operation") from cause

    def request(self, method: str, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送一次 HTTP 请求.

        设计逻辑：本方法是带观测的外层包装，异常路径统一发出 `failure` 或
        `circuit_open` 事件后原样抛出；真正的重试、熔断与错误映射在 `_request()`.
        观测是旁路逻辑，回调失败只记日志，不改变返回值与异常语义.

        Args:
            method (str): HTTP 方法，内部统一转大写；空串会报配置错误.
            url (str): 相对 `base_url` 的路径或绝对 URL，写入日志前脱敏.
            retry (bool | None, optional): 是否重试；`None` 表示仅幂等方法
                重试，显式 `True` 由调用方承担非幂等请求重复执行的风险.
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
            ClientStateError: 客户端已关闭或跨进程使用.
        """
        operation = str(method).upper()
        started = time.perf_counter()
        try:
            response = self._request(method, url, retry=retry, **kwargs)
        except BaseException as err:
            if isinstance(err, asyncio.CancelledError):
                # 与 `_observed()` 口径一致：取消不是后端失败，不污染失败率.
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

    def _request(self, method: str, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送 HTTP 请求并处理重试与熔断，不含观测包装.

        设计逻辑：一次 `guard()` 包住整个重试循环，熔断按“逻辑调用”计数，
        重试过程中的单次失败不会重复累计，避免一次抖动就打开熔断.
        响应可重试状态码会先关闭旧响应再 sleep，防止连接泄漏；
        本地池耗尽属于 `ClientError`，直接透传，不重试.
        重试等待在同步路径上会阻塞当前线程，这是同步客户端的预期行为.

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
        """
        method = str(method).upper()
        if not method:
            raise ClientConfigError("HTTP method must not be empty")
        attempts = self._attempts(method, retry)
        if attempts > 1 and not _replayable_request_body(kwargs):
            # 文件对象、生成器与迭代器只能消费一次；重试会用已被读空的请求体
            # 再发一次，服务端可能返回 2xx，形成静默数据损坏.
            if retry:
                with suppress(Exception):  # 日志是旁路：handler 异常不能改变请求行为
                    self._logger.warning(
                        "%s %s has a non-replayable body; retries are disabled",
                        method,
                        redact_url(url),
                    )
            attempts = 1
        client = self._ensure_client()
        with self._operation() as generation, self._breaker.guard(failure_on=_DEFAULT_FAILURE_ON) as outcome:
            attempt = 0
            while True:
                attempt += 1
                self._check_operation(generation)
                started = time.perf_counter()
                try:
                    response = client.request(method, url, **kwargs)
                except ClientError as err:
                    self._check_operation(generation, err)
                    raise
                except Exception as err:
                    self._check_operation(generation, err)
                    mapped = self._map_error(err, method, url)
                    self._check_operation(generation, err)
                    if attempt >= attempts or not self._retryable(mapped):
                        raise mapped from err
                    self._check_operation(generation)
                    delay = self._meta.retry.delay(attempt)
                    self._log_retry(method, url, attempt, attempts, delay, f"{type(err).__name__}: {err}")
                    self._emit(
                        method,
                        "retry",
                        duration=time.perf_counter() - started,
                        attempt=attempt,
                        error=type(err).__name__,
                    )
                    time.sleep(delay)
                    continue
                if response.status_code in _RETRY_STATUS and attempt < attempts:
                    self._check_operation(generation)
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
                        response.close()
                    time.sleep(delay)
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

    def get(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送 GET 请求.

        设计逻辑：GET 是幂等方法，`retry=None` 时按 `RetryPolicy.attempts`
        启用重试；重试条件、退避与错误映射由 `request()` 统一处理.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 使用幂等默认策略.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return self.request("GET", url, retry=retry, **kwargs)

    def head(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送 HEAD 请求.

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
        return self.request("HEAD", url, retry=retry, **kwargs)

    def options(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送 OPTIONS 请求.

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
        return self.request("OPTIONS", url, retry=retry, **kwargs)

    def post(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送 POST 请求，默认不重试.

        设计逻辑：POST 不是幂等方法，`retry=None` 只尝试一次；
        若业务确认服务端可去重，可显式传 `retry=True` 启用重试，
        重复执行的风险由调用方承担.

        Args:
            url (str): 相对 `base_url` 的路径或绝对 URL.
            retry (bool | None, optional): 是否重试；`None` 表示不重试.
            **kwargs: 原样传给 `httpx`.

        Returns:
            httpx.Response: 响应对象.

        Raises:
            ClientError: 映射后的请求失败，类型见 `request()`.
        """
        return self.request("POST", url, retry=retry, **kwargs)

    def put(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送 PUT 请求.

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
        return self.request("PUT", url, retry=retry, **kwargs)

    def patch(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送 PATCH 请求，默认不重试.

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
        return self.request("PATCH", url, retry=retry, **kwargs)

    def delete(self, url: str, *, retry: bool | None = None, **kwargs: Any) -> httpx.Response:
        """发送 DELETE 请求.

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
        return self.request("DELETE", url, retry=retry, **kwargs)

    @contextmanager
    def stream(self, method: str, url: str, **kwargs: Any) -> Iterator[httpx.Response]:
        """流式请求，不做重试.

        设计逻辑：流式响应一旦开始读取就无法安全重放，因此不纳入重试循环；
        观测覆盖整个 `with` 体，调用方在体内读取响应体或抛异常都会计入事件.
        进入与退出都经过上下文管理器，确保连接在异常路径上也会释放.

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
        """
        method = str(method).upper()
        if not method:
            raise ClientConfigError("HTTP method must not be empty")
        with self._observed(method) as note, self._stream(method, url, **kwargs) as response:
            if self._status_is_failure(response.status_code):
                # raise_for_status=False 时返回的 5xx/429 也要在指标里体现为失败.
                note.mark_failure(f"HTTP {response.status_code}")
            yield response

    @contextmanager
    def _stream(self, method: str, url: str, **kwargs: Any) -> Iterator[httpx.Response]:
        """流式请求实现，不做重试与观测包装.

        只有建立流与检查状态码阶段的异常才映射成 `ClientError`.
        调用方在 `with` 体里抛出的异常原样抛出，只有驱动自身的 `HTTPError` 继续映射.
        否则业务异常会被换成 `ClientOperationError`，堆栈与类型都会失真.
        熔断上下文包住整个流生命周期，读取中途断开也会按后端失败计数.

        Args:
            method (str): HTTP 方法，内部统一转大写.
            url (str): 请求地址.
            **kwargs: 原样传给 `httpx`.

        Yields:
            httpx.Response: 尚未读取响应体的响应对象.

        Raises:
            ClientError: 建流、状态码检查或读取时驱动抛出的映射异常.
            ClientCircuitOpenError: 熔断器打开.
        """
        method = str(method).upper()
        httpx = _load_httpx()
        client = self._ensure_client()
        with (
            self._operation() as generation,
            self._breaker.guard(failure_on=_DEFAULT_FAILURE_ON) as outcome,
            ExitStack() as stack,
        ):
            try:
                response = stack.enter_context(client.stream(method, url, **kwargs))
                # 流式响应尚未读取，直接访问 `.text` 会抛 ResponseNotRead；
                # 错误状态先读有限前缀，保证异常里带诊断信息.
                body = (
                    self._stream_error_body(response)
                    if self._meta.raise_for_status and response.status_code >= _HTTP_CLIENT_ERROR_STATUS
                    else None
                )
                self._check_response(response, method, body=body)
                if self._status_is_failure(response.status_code):
                    # raise_for_status=False 时 5xx/429 以返回值形式出现，仍需计入熔断失败.
                    outcome.mark_failure()
            except ClientError as err:
                self._check_operation(generation, err)
                raise
            except Exception as err:
                self._check_operation(generation, err)
                raise self._map_error(err, method, url) from err
            try:
                yield response
            except ClientError as err:
                self._check_operation(generation, err)
                raise
            except Exception as err:
                if isinstance(err, httpx.HTTPError):
                    self._check_operation(generation, err)
                    raise self._map_error(err, method, url) from err
                raise

    def close(self) -> None:
        """关闭连接池，可重复调用.

        在 fork 出的子进程里只将引用置空，不关闭继承的客户端.
        该连接由父子进程共享，子进程关闭会影响父进程.
        子进程也不能先获取锁：fork 瞬间锁可能被父进程其它线程持有，
        子进程获取该锁会无限等待.

        设计逻辑：关闭失败时恢复 `_closed` 并把客户端放回，调用方修复外部
        条件后可以重试；只有成功关闭后才清空引用，避免半关闭状态被误用.

        Args:
            无.

        Returns:
            无.

        Raises:
            Exception: 驱动关闭连接池时抛出的异常；引用已恢复，可再次调用.
        """
        if self._is_foreign_process():
            self._closed = True
            self._client = None
            self._logger.debug("forked child detected; discarding inherited HTTP client without closing")
            return
        with self._lock:
            if self._closed or self._closing:
                return
            self._closing = True
            self._generation += 1
            client = self._client
        if client is None:
            with self._lock:
                self._closed = True
                self._closing = False
            return
        try:
            client.close()
        except BaseException:
            with self._lock:
                if self._client is None:
                    self._client = client
                self._closed = False
                self._closing = False
            raise
        with self._lock:
            if self._client is client:
                self._client = None
            self._closed = True
            self._closing = False

    def __enter__(self) -> Self:
        """进入上下文时启动并返回资源.

        设计逻辑：上下文语义等价于显式 `start()`，让连接池生命周期与
        `with` 语句对齐；退出时必须调用 `close()` 释放连接.

        Args:
            无.

        Returns:
            Self: 已启动的自身.

        Raises:
            ClientStateError: 客户端已关闭.
            ClientConfigError: 缺少 `httpx` 依赖.
        """
        self._ensure_client()
        return self

    def __exit__(self, *exc: object) -> None:
        """退出上下文时关闭资源.

        设计逻辑：无论 `with` 体内是否抛异常都关闭连接池；
        关闭异常会替换原始异常，这是上下文管理器的标准语义.

        Args:
            *exc: 上下文管理器协议传入的异常三元组，本实现不区分类型.

        Returns:
            无.

        Raises:
            Exception: 关闭连接池失败时原样抛出.
        """
        self.close()
