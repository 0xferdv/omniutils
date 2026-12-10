#!/usr/bin/python3

# @Author : 0xfe
# @File   : client.py
# @Time   : 2026/12/05

"""同步 RabbitMQ 客户端."""

from __future__ import annotations

import inspect
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any, Self, cast

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientOperationError,
    ClientStateError,
)
from omniutils.client.meta import require_int
from omniutils.client.registry import SyncClientRegistry
from omniutils.client.retry_runner import run_sync
from omniutils.client.rmq.helpers import (
    _EXCHANGE_KINDS,
    _FAILURE_ON,
    _body_bytes,
    _close_connection_quiet,
    _close_quiet,
    _load_pika,
    _map_error,
    _safe_error_text,
    _ssl_context,
    _validate_amqp_name,
)
from omniutils.client.rmq.meta import (
    _PERSISTENT_DELIVERY_MODE,
    RmqMessage,
    RmqMeta,
    _RmqShared,
    check_amqp_properties,
    message_amqp_properties,
    message_text_property,
)
from omniutils.utils.callables import is_await_fun
from omniutils.utils.log_safety import escape_log_text


class RmqClient(SyncClientRegistry, _RmqShared):
    """同步 RabbitMQ 客户端；每个线程各自持有连接与 channel.

    pika 的 `BlockingConnection` 绑定线程，因此连接与 channel 存放在
    `threading.local` 中，同一实例可被多个线程分别使用，彼此不共享 socket.
    这样线程池中的每个工作线程都有自己的连接，避免跨线程操作驱动；
    连接归创建线程所有：推荐用 `connection()` 上下文管理器或 `close_current()`
    在离开线程前释放. 线程退出而未关闭时，连接在下一次新连接登记或 `close()`
    时被回收——没有后台轮询线程，泄漏窗口有界且行为可预期.

    连接复用、重试、熔断与指标都通过内部 `_run` / `_observed` 统一处理，
    公开方法只描述业务语义与失败契约.
    """

    def __init__(self, meta: RmqMeta, *, logger: Any = None) -> None:
        """初始化客户端；此时不建立连接.

        构造阶段只做内存初始化，真正的建连延迟到 `start()`、`open()` 或第一次操作，
        避免在注册表锁内做 I/O.

        Args:
            meta (RmqMeta): 连接与策略配置；必须与实例生命周期内保持一致.
            logger (Any, optional): 注入的 logger；None 时按类名创建，便于按模块过滤.

        设计逻辑：`threading.local` 保证每个线程独立的连接；`_connections` 记录
        连接与创建线程的映射，供新连接登记与 `close()` 清扫已退出线程的连接.
        """
        super().__init__(meta, logger=logger)
        self._local = threading.local()
        # 连接 -> 创建它的线程；用于登记时清扫与关闭时判断拥有者是否还能处理回调.
        self._connections: dict[Any, threading.Thread] = {}
        self._conn_lock = threading.Lock()
        self._closed = False

    @property
    def meta(self) -> RmqMeta:
        """构造时的配置对象.

        返回同一个 `RmqMeta` 实例而不是副本，注册表依赖对象相等性判断同名同配置；
        配置是冻结的，共享不会带来并发修改问题.

        Returns:
            RmqMeta: 客户端持有的配置.
        """
        return self._meta

    @property
    def started(self) -> bool:
        """当前线程是否已建立连接.

        只反映调用方所在线程：其它线程的状态互不影响，因此不能把它当作全局就绪标志.
        进程 fork 后旧实例在子进程中视为未启动.

        Returns:
            bool: 当前线程已有打开的连接，且客户端未关闭时为 True.
        """
        conn = getattr(self._local, "conn", None)
        return bool(conn is not None and conn.is_open) and not self._closed and not self._is_foreign_process()

    def start(self) -> Self:
        """为当前线程建立连接；幂等.

        重复调用会复用当前线程已经打开的连接；若连接已失效则重建.
        失败时按异常类型映射为客户端异常，调用方可在修复外部条件后重试.

        Returns:
            Self: 自身，便于链式调用与 `with` 语法.

        Raises:
            ClientStateError: 客户端已关闭.
            ClientConfigError: 缺少 pika 依赖或连接参数非法.
            ClientConnectionError: 建立连接或 channel 失败.
            ClientTimeoutError: 建连超时.

        设计逻辑：把异常映射集中在公开入口，内部建连函数只负责连接与线程绑定，
        便于同步/异步实现共享同一套错误分类.
        """
        try:
            self._conn()
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "start") from err
        return self

    @property
    def closed(self) -> bool:
        """客户端是否已关闭.

        一旦为 True 就不再接受新连接；已在其它线程建立且仍存活的连接由 `close()`
        的投递机制负责收尾，因此该标志只保证“不再新建”，不保证所有 socket 已释放.

        Returns:
            bool: 已调用过 `close()` 时为 True.
        """
        return self._closed

    def _params(self, pika: Any) -> Any:
        kwargs: dict[str, Any] = {
            "host": self._meta.host,
            "port": self._meta.port,
            "virtual_host": self._meta.vhost,
            "credentials": pika.PlainCredentials(self._meta.user, self._meta.password),
            "heartbeat": self._meta.heartbeat,
            "blocked_connection_timeout": self._meta.connection_timeout,
            "socket_timeout": self._meta.connection_timeout,
            "connection_attempts": 1,
        }
        if self._meta.ssl:
            kwargs["ssl_options"] = pika.SSLOptions(_ssl_context(self._meta), server_hostname=self._meta.host)
        return pika.ConnectionParameters(**kwargs)

    def _conn(self) -> Any:
        self._bind_process()
        with self._conn_lock:
            if self._closed:
                raise ClientStateError("RmqClient is closed")
        conn = getattr(self._local, "conn", None)
        if conn is not None and conn.is_open:
            return conn
        if conn is not None:
            self._local.conn = None
            self._local.channel = None
            with self._conn_lock:
                self._connections.pop(conn, None)
            _close_quiet(conn)
        pika = _load_pika()
        conn = pika.BlockingConnection(self._params(pika))
        with self._conn_lock:
            if self.closed:
                _close_quiet(conn)
                raise ClientStateError("RmqClient is closed")
            gone = self._sweep_dead_owners_locked()
            self._connections[conn] = threading.current_thread()
        for stale, owner in gone:
            # 拥有者线程已经退出，连接不可能再被驱动；未确认消息由 broker 重投.
            _close_connection_quiet(stale, own_thread=False, owner_alive=False)
            self._logger.debug(
                "closed RabbitMQ connection left by exited thread %r without close_current()",
                owner.name,
            )
        self._local.conn = conn
        self._local.channel = None
        return conn

    def _sweep_dead_owners_locked(self) -> list[tuple[Any, threading.Thread]]:
        """摘除创建线程已经退出的连接；调用方必须持有 `_conn_lock`.

        Returns:
            list[tuple[Any, threading.Thread]]: 待关闭的（连接，原线程）对；
            真正的 close 必须在锁外执行.

        设计逻辑：pika 的 `BlockingConnection` 只能由创建线程驱动，线程退出后
        没有线程会再处理它；登记新连接时顺带清扫，维护动作只发生在会新增连接的
        路径上，不需要后台轮询线程. 拥有者已退出的连接不可能正在执行 ack/nack，
        直接关闭不会切断进行中的确认.
        """
        current = threading.current_thread()
        gone = [
            (conn, owner) for conn, owner in self._connections.items() if owner is not current and not owner.is_alive()
        ]
        for conn, _ in gone:
            del self._connections[conn]
        return gone

    def _channel(self) -> Any:
        conn = self._conn()
        channel = getattr(self._local, "channel", None)
        if channel is not None and channel.is_open:
            return channel
        channel = conn.channel()
        channel.confirm_delivery()
        self._local.channel = channel
        return channel

    def _reset_current(self) -> None:
        channel = getattr(self._local, "channel", None)
        conn = getattr(self._local, "conn", None)
        self._local.channel = None
        self._local.conn = None
        if channel is not None:
            _close_quiet(channel)
        if conn is not None:
            with self._conn_lock:
                self._connections.pop(conn, None)
            _close_quiet(conn)

    def _run(self, operation: str, func: Callable[[], Any], *, write: bool, retry: bool | None = None) -> Any:
        attempts = self._attempts(write=write, retry=retry)

        def attempt() -> Any:
            try:
                return func()
            except ClientError:
                raise
            except Exception as err:
                mapped = _map_error(err, operation)
                if isinstance(mapped, ClientConnectionError):
                    self._reset_current()
                raise mapped from err

        started = time.perf_counter()
        outcome = "failure"
        error = ""
        try:
            with self._breaker.guard(failure_on=_FAILURE_ON):
                result = run_sync(
                    attempt,
                    attempts=attempts,
                    policy=self._meta.retry,
                    logger=self._logger,
                    operation=f"RabbitMQ {operation}",
                    retry_on=_FAILURE_ON,
                    on_retry=lambda attempt, err, duration: self._emit(
                        operation, "retry", attempt=attempt, duration=duration, error=type(err).__name__
                    ),
                )
            outcome = "success"
            return result
        except BaseException as err:
            error = type(err).__name__
            if isinstance(err, ClientCircuitOpenError):
                outcome = "circuit_open"
            raise
        finally:
            self._emit(operation, outcome, duration=time.perf_counter() - started, error=error)

    def declare_queue(
        self,
        name: str = "",
        *,
        durable: bool | None = None,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: Mapping[str, Any] | None = None,
        retry: bool | None = True,
    ) -> str:
        """声明队列并返回实际队列名.

        队列名可为空：服务端会生成一个临时名并返回，调用方应使用返回值而不是入参.
        实际队列名可能与入参不同，因此不要假设两者一致.

        Args:
            name (str, optional): 队列名；空串回落到 `RmqMeta.queue`，仍为空则服务端生成.
            durable (bool | None, optional): 是否持久化；None 回落到 `RmqMeta.durable`.
            exclusive (bool, optional): 是否排他；排他队列随声明它的连接关闭而删除.
            auto_delete (bool, optional): 最后一个消费者断开后是否自动删除.
            arguments (Mapping[str, Any] | None, optional): 队列参数，如 DLX、TTL、队列类型.
            retry (bool | None, optional): 是否自动重试；默认 True，声明是幂等操作.

        Returns:
            str: 服务端确认的队列名.

        Raises:
            ClientConfigError: 参数或依赖缺失.
            ClientOperationError: broker 拒绝声明（名称冲突、参数不兼容等）.
            ClientConnectionError: 连接不可用.
            ClientTimeoutError: 操作超时.

        设计逻辑：声明属于写操作但语义幂等，默认允许重试；真正的重试次数与退避由
        `RetryPolicy` 控制，`retry=False` 时只尝试一次.
        """
        queue_name = _validate_amqp_name(name or self._meta.queue, "RmqClient.declare_queue name", allow_empty=True)
        is_durable = self._meta.durable if durable is None else durable

        def action() -> str:
            result = self._channel().queue_declare(
                queue=queue_name,
                durable=is_durable,
                exclusive=exclusive,
                auto_delete=auto_delete,
                arguments=dict(arguments) if arguments else None,
            )
            return str(result.method.queue)

        return str(self._run("declare_queue", action, write=True, retry=retry))

    def declare_exchange(
        self,
        name: str = "",
        *,
        kind: str = "direct",
        durable: bool | None = None,
        auto_delete: bool = False,
        retry: bool | None = True,
    ) -> str:
        """声明交换机并返回名称.

        交换机名必须非空：AMQP 默认交换机不能声明，空名只用于发布时的路由.
        类型限定在 direct / fanout / topic / headers，避免驱动在运行期才报错.

        Args:
            name (str, optional): 交换机名；空串回落到 `RmqMeta.exchange`.
            kind (str, optional): 交换机类型，默认 `direct`.
            durable (bool | None, optional): 是否持久化；None 回落到 `RmqMeta.durable`.
            auto_delete (bool, optional): 最后一个绑定解除后是否自动删除.
            retry (bool | None, optional): 是否自动重试；默认 True.

        Returns:
            str: 声明使用的交换机名.

        Raises:
            ClientConfigError: 交换机名为空或类型未知.
            ClientOperationError: broker 拒绝声明（同名不同类型、参数冲突等）.
            ClientConnectionError: 连接不可用.

        设计逻辑：类型在调用侧校验，是因为 pika 对未知类型的报错信息不统一；
        把错误提前到参数检查阶段，调用方更容易定位配置问题.
        """
        exchange = _validate_amqp_name(name or self._meta.exchange, "RmqClient.declare_exchange name", allow_empty=True)
        if not exchange:
            raise ClientConfigError("declare_exchange requires an explicit exchange or RmqMeta.exchange")
        if kind not in _EXCHANGE_KINDS:
            raise ClientConfigError(f"exchange type must be one of {_EXCHANGE_KINDS}; got {kind!r}")
        is_durable = self._meta.durable if durable is None else durable

        def action() -> str:
            self._channel().exchange_declare(
                exchange=exchange,
                exchange_type=kind,
                durable=is_durable,
                auto_delete=auto_delete,
            )
            return exchange

        return str(self._run("declare_exchange", action, write=True, retry=retry))

    def publish(  # noqa: PLR0913 - 公开 API 需要保留 AMQP 属性参数
        self,
        body: bytes | str,
        *,
        exchange: str | None = None,
        routing_key: str | None = None,
        headers: Mapping[str, Any] | None = None,
        persistent: bool = True,
        content_type: str = "application/octet-stream",
        message_id: str | None = None,
        correlation_id: str | None = None,
        reply_to: str | None = None,
        amqp_properties: Mapping[str, Any] | None = None,
        mandatory: bool = True,
        retry: bool | None = None,
    ) -> None:
        """发布一条消息.

        `mandatory=True` 时，消息无法路由会被 broker 退回或触发异常，
        避免“交换机存在但没有绑定”时消息静默丢失.
        发布通过 confirm 模式确认，未确认的返回码也会被当作失败.

        Args:
            body (bytes | str): 消息体；str 会按 UTF-8 编码.
            exchange (str | None, optional): 交换机；None 回落到 `RmqMeta.exchange`.
            routing_key (str | None, optional): 路由键；None 回落到 `RmqMeta.routing_key`.
            headers (Mapping[str, Any] | None, optional): 消息头，值需可被 AMQP 编码.
            persistent (bool, optional): 是否持久化消息；决定 delivery_mode 为 2 或 1.
            content_type (str, optional): 内容类型，默认 `application/octet-stream`.
            message_id (str | None, optional): 消息 ID；重试拓扑用它保留原始标识.
            correlation_id (str | None, optional): 关联 ID；用于请求-响应链路追踪.
            reply_to (str | None, optional): 回复地址；重试时保留响应链路.
            amqp_properties (Mapping[str, Any] | None, optional): 需要透传的其余 AMQP
                属性（`content_encoding` / `priority` / `expiration` / `type` /
                `user_id` / `app_id` / `timestamp` / `cluster_id`）；
                `content_type` 等已显式建模的字段不能出现在这里.
            mandatory (bool, optional): 无法路由时是否让 broker 退回；默认 True.
            retry (bool | None, optional): 是否重试；None 时读 `RmqMeta.retry_writes`.

        Returns:
            None: 发布成功时无返回值.

        Raises:
            ClientConfigError: 消息体不是 bytes/str、透传属性名非法，或缺少依赖.
            ClientOperationError: broker 拒收、nack 或消息无法路由.
            ClientConnectionError: 连接不可用，需要重建.
            ClientTimeoutError: 等待确认超时.

        设计逻辑：写操作默认不重试（`retry_writes=False`），因为 broker 可能已经收到消息，
        盲目重试会造成重复投递；需要至少一次语义时由调用方显式开启并配合幂等消费.
        """
        pika = _load_pika()
        body_bytes = _body_bytes(body, "RmqClient.publish body")
        exchange_name = _validate_amqp_name(
            self._meta.exchange if exchange is None else exchange,
            "RmqClient.publish exchange",
            allow_empty=True,
        )
        route = _validate_amqp_name(
            self._meta.routing_key if routing_key is None else routing_key,
            "RmqClient.publish routing_key",
            allow_empty=True,
        )
        extra = check_amqp_properties(amqp_properties, "RmqClient.publish amqp_properties")
        properties = pika.BasicProperties(
            content_type=content_type,
            delivery_mode=2 if persistent else 1,
            headers=dict(headers) if headers else None,
            message_id=message_id,
            correlation_id=correlation_id,
            reply_to=reply_to,
            **extra,
        )

        def action() -> None:
            confirmed = self._channel().basic_publish(
                exchange=exchange_name,
                routing_key=route,
                body=body_bytes,
                properties=properties,
                mandatory=mandatory,
            )
            # pika 在 nack 或无法路由时通常直接抛异常；部分版本只返回 False，
            # 这里一并检查返回值，避免把未确认的发布当作成功.
            if confirmed is False:
                raise ClientOperationError(
                    f"RabbitMQ publish was not confirmed: exchange={exchange_name!r} routing_key={route!r}"
                )

        self._run("publish", action, write=True, retry=retry)

    def consume(
        self,
        queue: str = "",
        handler: Callable[[RmqMessage], Any] | None = None,
        *,
        prefetch: int | None = None,
        requeue_on_error: bool = True,
    ) -> None:
        """阻塞消费队列，直到连接关闭或调用 `stop_consuming()`.

        消费线程应独占调用；处理失败的消息按 `requeue_on_error` 决定是否重投.
        回调在 pika 的 I/O 线程中同步执行，handler 内部不应做长时间阻塞，
        否则心跳与其它 channel 操作都会被拖住.

        Args:
            queue (str, optional): 队列名；空串回落到 `RmqMeta.queue`.
            handler (Callable[[RmqMessage], Any] | None, optional): 同步消息处理函数.
            prefetch (int | None, optional): 预取数量；None 回落到 `RmqMeta.prefetch`.
            requeue_on_error (bool, optional): 处理抛异常时是否重投；默认 True，避免消息丢失.
                毒消息应显式设为 False 或配置 DLX，否则会持续重投.

        Returns:
            None: 消费循环结束（正常停止或连接关闭）时返回.

        Raises:
            ClientConfigError: 缺少队列名、handler 不可调用，或传入了协程函数.
            ClientOperationError: broker 拒绝消费或 channel 异常.
            ClientConnectionError: 连接不可用，需要重建.
            KeyboardInterrupt: 收到中断信号时先停止消费再原样抛出.

        设计逻辑：handler 抛异常时 nack 而不是 ack，保证失败消息不会被静默确认；
        handler 返回 awaitable 视为误用同步客户端，直接报错并关闭未等待的协程，
        避免事件循环相关资源泄漏.
        """
        queue_name = _validate_amqp_name(queue or self._meta.queue, "RmqClient.consume queue", allow_empty=True)
        if not queue_name:
            raise ClientConfigError("consume requires an explicit queue or RmqMeta.queue")
        if not callable(handler):
            raise ClientConfigError("consume requires a callable handler")
        if is_await_fun(handler):
            raise ClientConfigError(
                "RmqClient.consume handler must be a sync function; use RmqAsyncClient for coroutines"
            )
        count = self._meta.prefetch if prefetch is None else prefetch
        require_int(count, "RmqClient.consume prefetch", minimum=1)
        try:
            channel = self._channel()
        except Exception as err:
            raise _map_error(err, "consume") from err

        def on_message(ch: Any, method: Any, properties: Any, body: bytes) -> None:
            message = RmqMessage(
                body=body,
                headers=dict(properties.headers or {}),
                routing_key=method.routing_key or "",
                redelivered=bool(method.redelivered),
                delivery_tag=method.delivery_tag,
                content_type=message_text_property(
                    properties,
                    "content_type",
                    "application/octet-stream",
                ),
                message_id=message_text_property(properties, "message_id"),
                correlation_id=message_text_property(properties, "correlation_id"),
                reply_to=message_text_property(properties, "reply_to"),
                persistent=getattr(properties, "delivery_mode", None) == _PERSISTENT_DELIVERY_MODE,
                amqp_properties=message_amqp_properties(properties),
            )
            started = time.perf_counter()
            try:
                result = handler(message)
                if inspect.isawaitable(result):
                    if inspect.iscoroutine(result):
                        result.close()
                    # 就地抛出后由外层统一映射；抽内层函数反而降低可读性.
                    raise TypeError(  # noqa: TRY301
                        "RmqClient.consume handler returned an awaitable; use RmqAsyncClient"
                    )
            except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
                self._emit("consume", "failure", duration=time.perf_counter() - started, error=type(err).__name__)
                self._logger.error(  # noqa: TRY400 - 错误文本已脱敏，栈信息由上层统一记录
                    "RabbitMQ consume failed: queue=%s delivery_tag=%s err=%s",
                    escape_log_text(queue_name),
                    method.delivery_tag,
                    _safe_error_text(err),
                )
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=requeue_on_error)
            else:
                ch.basic_ack(delivery_tag=method.delivery_tag)
                self._emit("consume", "success", duration=time.perf_counter() - started)

        try:
            channel.basic_qos(prefetch_count=count)
            channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)
            channel.start_consuming()
        except KeyboardInterrupt:
            channel.stop_consuming()
            raise
        except Exception as err:
            mapped = _map_error(err, "consume")
            if isinstance(mapped, ClientConnectionError):
                self._reset_current()
            raise mapped from err

    def get(self, queue: str = "", *, auto_ack: bool = False) -> RmqMessage | None:
        """获取一条消息，队列为空时返回 None.

        单条拉取不对消息做自动确认（除非 `auto_ack=True`），调用方必须用返回的
        `delivery_tag` 调用 `ack()` 或 `nack()`.

        Args:
            queue (str, optional): 队列名；空串回落到 `RmqMeta.queue`.
            auto_ack (bool, optional): 是否取到即确认；默认 False，交给调用方显式确认.

        Returns:
            RmqMessage | None: 取到的消息；队列为空时返回 None.

        Raises:
            ClientConfigError: 缺少队列名.
            ClientOperationError: broker 拒绝拉取.
            ClientConnectionError: 连接不可用.

        Note:
            delivery_tag 属于当前线程的连接；
            `ack()` 与 `nack()` 必须在同一线程调用.

        设计逻辑：拉取按写操作处理，`retry` 固定为 None，是否重试由
        `RmqMeta.retry_writes` 决定；basic_get 会改变消息可见性，默认不重试更安全.
        """
        queue_name = _validate_amqp_name(queue or self._meta.queue, "RmqClient.get queue", allow_empty=True)
        if not queue_name:
            raise ClientConfigError("get requires an explicit queue or RmqMeta.queue")

        def action() -> RmqMessage | None:
            method, properties, body = self._channel().basic_get(queue=queue_name, auto_ack=auto_ack)
            if method is None:
                return None
            return RmqMessage(
                body=body,
                headers=dict(properties.headers or {}),
                routing_key=method.routing_key or "",
                redelivered=bool(method.redelivered),
                delivery_tag=method.delivery_tag,
                content_type=message_text_property(
                    properties,
                    "content_type",
                    "application/octet-stream",
                ),
                message_id=message_text_property(properties, "message_id"),
                correlation_id=message_text_property(properties, "correlation_id"),
                reply_to=message_text_property(properties, "reply_to"),
                persistent=getattr(properties, "delivery_mode", None) == _PERSISTENT_DELIVERY_MODE,
                amqp_properties=message_amqp_properties(properties),
            )

        return cast("RmqMessage | None", self._run("get", action, write=True, retry=None))

    def ack(self, message: RmqMessage) -> None:
        """确认一条通过 `get(auto_ack=False)` 取到的消息.

        确认后 broker 才会删除该消息；重复确认会触发 channel 错误.

        Args:
            message (RmqMessage): 带有效 `delivery_tag` 的消息.

        Returns:
            None: 确认请求成功发送时返回.

        Raises:
            ClientConfigError: 传入的不是 `RmqMessage`.
            ClientOperationError: broker 拒绝确认或 tag 无效.
            ClientConnectionError: 连接不可用，需要重建.

        设计逻辑：ack 是非幂等操作，不经过自动重试，只受熔断与观测包裹；
        连接错误时重置线程本地连接，避免后续操作继续使用已损坏的 channel.
        """
        if not isinstance(message, RmqMessage):
            raise ClientConfigError("ack requires an RmqMessage")
        with self._observed("ack"):
            try:
                self._channel().basic_ack(delivery_tag=message.delivery_tag)
            except Exception as err:
                mapped = _map_error(err, "ack")
                if isinstance(mapped, ClientConnectionError):
                    self._reset_current()
                raise mapped from err

    def nack(self, message: RmqMessage, *, requeue: bool = False) -> None:
        """拒绝一条消息.

        `requeue=True` 会让 broker 重新投递，可能造成热点循环；
        `requeue=False` 时消息会被丢弃或进入配置的死信队列.

        Args:
            message (RmqMessage): 带有效 `delivery_tag` 的消息.
            requeue (bool, optional): 是否重新入队；默认 False.

        Returns:
            None: 拒绝请求成功发送时返回.

        Raises:
            ClientConfigError: 传入的不是 `RmqMessage`.
            ClientOperationError: broker 拒绝 nack 或 tag 无效.
            ClientConnectionError: 连接不可用，需要重建.

        设计逻辑：与 `ack()` 一样不自动重试，避免同一条消息被重复拒绝；
        重复 nack 同样会触发 channel 错误.
        """
        if not isinstance(message, RmqMessage):
            raise ClientConfigError("nack requires an RmqMessage")
        with self._observed("nack"):
            try:
                self._channel().basic_nack(delivery_tag=message.delivery_tag, requeue=requeue)
            except Exception as err:
                mapped = _map_error(err, "nack")
                if isinstance(mapped, ClientConnectionError):
                    self._reset_current()
                raise mapped from err

    def ping(self) -> bool:
        """检查连接与当前线程 channel 是否可用.

        会顺便驱动 pika 处理一次待处理事件；已关闭或已损坏的连接/channel 返回
        False 而不抛异常，便于健康检查批量执行.

        Returns:
            bool: 连接打开、事件可处理且当前 channel 未关闭时返回 True.

        设计逻辑：连接还能处理事件不代表可以发布/消费，channel 可能已被服务端关闭；
        因此事件处理后再检查一次 channel，失败时重置当前线程连接，
        下一次操作会重新建连.
        把异常吞成 False 是为了让注册表的 `health_all()` 能继续检查其它名称.
        """
        try:
            conn = self._conn()
            conn.process_data_events(time_limit=0)
            channel = getattr(self._local, "channel", None)
            if channel is not None and not channel.is_open:
                self._reset_current()
                return False
            return True
        except ClientError:
            return False
        except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            self._reset_current()
            self._logger.warning("RabbitMQ ping failed: %s", _safe_error_text(err))
            return False

    def stop_consuming(self) -> None:
        """停止当前线程的消费循环；必须在消费线程中调用.

        从其它线程调用只会操作错误线程的 channel；跨线程停机关闭应使用 `close()`.
        `start_consuming` 之后的资源释放由 pika 在循环退出时完成.

        Returns:
            None: 无返回值.
        """
        channel = getattr(self._local, "channel", None)
        if channel is not None and channel.is_open:
            channel.stop_consuming()

    def close_current(self) -> None:
        """关闭当前线程的连接与 channel，不影响其它线程.

        线程池会回收空闲线程；线程本地的 pika 连接不会随之自动关闭，
        长期运行会累积 broker 连接. 在线程退出前调用本方法可以及时释放；
        线程退出而未关闭时，连接会在下一次新连接登记或 `close()` 时被回收.

        Returns:
            None: 无返回值.

        设计逻辑：只清理本线程，避免把其它线程正在使用的连接误关；
        在 fork 子进程中只丢弃引用，不向父进程共享的连接发送 close 帧.
        """
        if self._is_foreign_process():
            self._local.channel = None
            self._local.conn = None
            return
        self._reset_current()

    @contextmanager
    def connection(self) -> Iterator[Self]:
        """在上下文内使用当前线程的连接，退出时只关闭本线程连接.

        Yields:
            Self: 已完成 `start()` 的客户端自身.

        Raises:
            ClientStateError: 客户端已关闭.
            ClientConfigError: 缺少 pika 依赖或连接参数非法.
            ClientConnectionError: 建立连接或 channel 失败.
            ClientTimeoutError: 建连超时.

        设计逻辑：连接归创建它的线程所有；上下文管理器把这一契约变成可组合的
        写法，退出（含异常路径）时只关闭本线程连接，其它线程不受影响.
        """
        self.start()
        try:
            yield self
        finally:
            self.close_current()

    def close(self) -> None:
        """关闭本客户端创建的连接，可重复调用.

        当前线程的连接直接关闭.
        其它线程的连接在拥有者仍然存活时通过 `add_callback_threadsafe` 投递回它的
        ioloop；拥有者已退出、驱动不支持投递或投递失败时直接关闭.
        投递到存活线程的连接只会在该线程继续处理事件时真正关闭，
        因此每个使用连接的线程应在结束前调用 `connection()` 或 `close_current()`.
        关闭异常不向外传播.
        在 fork 子进程里只丢弃引用，且不先获取锁：锁可能被父进程的其它线程持有.

        Returns:
            None: 无返回值.

        设计逻辑：pika 连接不是线程安全的，跨线程直接关闭可能抛
        `ConnectionWrongStateError` 或使连接状态失效；投递回拥有者线程是唯一安全路径，
        但投递不等于立即关闭，所以调用方仍需按线程管理生命周期.
        """
        if self._is_foreign_process():
            self._closed = True
            self._connections.clear()
            self._local.channel = None
            self._local.conn = None
            self._logger.debug("forked child detected; discarding inherited RabbitMQ connection without closing")
            return
        own_conn = getattr(self._local, "conn", None)
        with self._conn_lock:
            if self._closed:
                return
            self._closed = True
            connections = list(self._connections.items())
            self._connections.clear()
        for conn, owner in connections:
            # 本线程的连接直接关闭；拥有者已退出的连接也直接关闭.
            # 只有拥有者仍存活时才投递回它自己的 ioloop.
            _close_connection_quiet(
                conn,
                own_thread=conn is own_conn,
                owner_alive=owner.is_alive(),
            )
        self._local.channel = None
        self._local.conn = None

    def __enter__(self) -> Self:
        """进入上下文时确保当前线程的连接可用并返回自身.

        Returns:
            Self: 已完成 `start()` 的客户端.

        设计逻辑：`with` 语义把“建连失败”提前到进入阶段，
        避免在业务代码中途才暴露连接问题.
        """
        return self.start()

    def __exit__(self, *exc: object) -> None:
        """退出上下文时关闭本客户端的全部连接.

        Args:
            *exc (object): 上下文异常信息，原样忽略.

        Returns:
            None: 不抑制异常；返回 None 表示异常继续向上传播.
        """
        self.close()
