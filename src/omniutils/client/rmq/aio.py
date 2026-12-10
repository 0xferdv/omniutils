#!/usr/bin/python3

# @Author : 0xfe
# @File   : aio.py
# @Time   : 2026/12/05

"""异步 RabbitMQ 客户端."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Self

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientOperationError,
    ClientStateError,
    ClientTimeoutError,
)
from omniutils.client.meta import require_bool, require_int
from omniutils.client.registry import AsyncClientRegistry
from omniutils.client.registry.helpers import _CLOSE_TIMEOUT, _await_bounded, _DeadlineExceededError
from omniutils.client.retry_runner import run_async
from omniutils.client.rmq.helpers import (
    _CONSUME_REGISTER_ATTEMPTS,
    _EXCHANGE_KINDS,
    _FAILURE_ON,
    _amqp_url,
    _body_bytes,
    _load_aio_pika,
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
from omniutils.utils.log_safety import escape_log_text

if TYPE_CHECKING:
    import aio_pika


# 消费者看护间隔：broker 关闭 channel 后，纯消费者没有操作触发重建，需要低频自检.
_WATCHDOG_INTERVAL: Final[float] = 5.0


async def _bounded(awaitable: Awaitable[Any], timeout: float, operation: str) -> Any:  # noqa: ASYNC109
    """有界等待驱动操作，取消宽限期后不再无限等待.

    Args:
        awaitable (Awaitable[Any]): 待等待操作.
        timeout (float): 正常等待上限秒数.
        operation (str): 超时消息中的操作名.

    Returns:
        Any: 操作结果.

    Raises:
        ClientTimeoutError: 超过正常时限或取消宽限期.
        asyncio.CancelledError: 调用方取消，原样传播.
    """
    try:
        return await _await_bounded(awaitable, timeout)
    except _DeadlineExceededError as err:
        raise ClientTimeoutError(f"RabbitMQ {operation} timed out: {err}") from None


def _is_async_callable(handler: Callable[[RmqMessage], Any]) -> bool:
    """判断 handler 是否应直接在事件循环中调用."""
    return inspect.iscoroutinefunction(handler) or inspect.iscoroutinefunction(type(handler).__call__)


@dataclass
class _AsyncConsumer:
    """一次异步消费者注册，用于 channel 重建后恢复消费者.

    Attributes:
        queue_name (str): 队列名.
        handler (Callable[[RmqMessage], Any]): 用户处理函数.
        prefetch (int): 该消费者的预取数量.
        requeue_on_error (bool): 处理失败是否重投.
        auto_declare (bool): 重建时是否重新声明队列.
        durable (bool): 重新声明时使用的持久化标志；注册时已解析默认值.
        exclusive (bool): 重新声明时是否排他.
        auto_delete (bool): 重新声明时是否自动删除.
        arguments (dict[str, Any] | None): 重新声明时使用的队列参数；
            必须与首次声明一致，否则 broker 返回 406 PRECONDITION_FAILED.
        tag (str): 当前消费者标签；恢复后会更新.
        queue (Any): 当前消费者所属的队列对象.
    """

    queue_name: str
    handler: Callable[[RmqMessage], Any]
    prefetch: int
    requeue_on_error: bool
    auto_declare: bool
    durable: bool = True
    exclusive: bool = False
    auto_delete: bool = False
    arguments: dict[str, Any] | None = None
    tag: str = ""
    queue: Any = None


class RmqAsyncClient(AsyncClientRegistry, _RmqShared):
    """异步 RabbitMQ 客户端，绑定首次使用时的事件循环.

    aio-pika 的 robust 连接与 channel 属于事件循环，因此实例不能在多个 loop 之间复用；
    首次 `start()` 时记录 loop 与进程，跨 loop 或 fork 后复用会直接报
    `ClientStateError`.

    后台不接手消息处理：`consume()` 只注册回调并立即返回标签，
    由 aio-pika 的 I/O 循环驱动回调；注册消费者后会启动低频看护任务，
    broker 关闭 channel 时兜底重建并恢复消费者；
    `aclose()` 统一取消消费者、看护任务与连接.
    """

    def __init__(self, meta: RmqMeta, *, logger: Any = None) -> None:
        """初始化客户端；此时不建立连接.

        构造阶段只分配内存与锁，不触碰事件循环，因此可以在 loop 之外创建实例，
        再由 `open()` / `start()` 在目标 loop 内启动.

        Args:
            meta (RmqMeta): 连接与策略配置.
            logger (Any, optional): 注入的 logger；None 时按类名创建.

        设计逻辑：`_consumers` 保存注册信息用于 channel 重建后的恢复；
        `_started` 与 `_pid` 用于检测跨 loop / 跨进程复用.
        """
        super().__init__(meta, logger=logger)
        self._lock = asyncio.Lock()
        self._connection: aio_pika.RobustConnection | None = None
        self._channel: aio_pika.abc.AbstractRobustChannel | None = None
        self._consumers: list[_AsyncConsumer] = []
        self._closed = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pid: int | None = None
        self._started = False
        # 消费者看护任务：有注册消费者时启动，`aclose()` 取消.
        self._watchdog: asyncio.Task[None] | None = None
        # 后台收尾任务：同步 handler 的线程任务与取消后的 ack/nack 结算任务；
        # `aclose()` 关闭 channel 前会等待它们，避免消息只能等 broker 重投.
        self._background: set[asyncio.Task[Any]] = set()

    @property
    def meta(self) -> RmqMeta:
        """构造时的配置对象.

        返回冻结的共享实例，注册表依赖对象相等性判断同名同配置.

        Returns:
            RmqMeta: 客户端持有的配置.
        """
        return self._meta

    @property
    def started(self) -> bool:
        """Channel 是否已建立.

        只表示当前实例是否完成过启动，且进程未被 fork；连接断开后可能仍为 True，
        真正可用性应通过 `ping()` 或操作结果判断.

        Returns:
            bool: 已启动、未关闭且当前进程与绑定时一致时为 True.
        """
        return self._started and not self._closed and (self._pid is None or self._pid == os.getpid())

    @property
    def bound_loop(self) -> asyncio.AbstractEventLoop | None:
        """客户端绑定的事件循环；尚未启动时为 None.

        注册表用它判断实例是否能在当前 loop 关闭，避免跨 loop 操作驱动.

        Returns:
            asyncio.AbstractEventLoop | None: 绑定的 loop；未启动时为 None.
        """
        return self._loop

    async def start(self) -> Self:
        """建立异步连接与 channel；幂等.

        并发调用由 `_ensure_channel` 内部的锁串行化，先到者建连，后来者复用.
        失败时映射为客户端异常，不会留下半初始化的状态.

        Returns:
            Self: 自身，便于链式调用与 `async with`.

        Raises:
            ClientStateError: 客户端已关闭，或跨事件循环/进程复用.
            ClientConfigError: 缺少 aio-pika 依赖或连接参数非法.
            ClientConnectionError: 建立连接或 channel 失败.
            ClientTimeoutError: 建连超时.

        设计逻辑：连接失败时关闭本次新建的连接，避免每次重试都泄漏一个半开连接；
        已存活连接上的 channel 重建不会关闭连接，否则 robust 自动恢复会失效.
        """
        try:
            await self._ensure_channel()
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "start") from err
        return self

    @property
    def closed(self) -> bool:
        """客户端是否已关闭.

        关闭后不再允许新建连接；已经建立的消费者与 channel 由 `aclose()` 负责取消.

        Returns:
            bool: 已调用过 `aclose()` 时为 True.
        """
        return self._closed

    def _ensure_loop(self) -> None:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
            self._pid = os.getpid()
            return
        if loop is not self._loop or os.getpid() != self._pid:
            raise ClientStateError("RmqAsyncClient cannot be reused across event loops or processes")

    async def _connect(self) -> Any:
        """建立 aio-pika robust 连接（不含 channel）."""
        aio_pika = _load_aio_pika()
        kwargs: dict[str, Any] = {
            "timeout": self._meta.connection_timeout,
            "heartbeat": self._meta.heartbeat,
        }
        if self._meta.ssl:
            kwargs["ssl_context"] = _ssl_context(self._meta)
        return await aio_pika.connect_robust(_amqp_url(self._meta), **kwargs)

    async def _open_channel(self, connection: Any) -> Any:
        """在已有连接上创建 channel 并设置 qos；失败时只关闭本次新建的 channel."""
        # mandatory 发布遇到无路由消息时必须抛 PublishError，不能只返回 Basic.Return.
        channel = await connection.channel(on_return_raises=True)
        try:
            await channel.set_qos(prefetch_count=self._meta.prefetch)
        except BaseException:
            with contextlib.suppress(Exception):
                await channel.close()
            raise
        return channel

    async def _ensure_channel(self) -> Any:
        self._ensure_loop()
        channel = self._channel
        if channel is not None and not channel.is_closed:
            if self._closed:
                raise ClientStateError("RmqAsyncClient is closed")
            self._started = True
            return channel
        async with self._lock:
            if self._closed:
                raise ClientStateError("RmqAsyncClient is closed")
            if self._channel is not None and not self._channel.is_closed:
                self._started = True
                return self._channel
            self._channel = None
            connection = self._connection
            if connection is not None and not connection.is_closed:
                # 复用仍然存活的 robust 连接.
                # aio-pika 用弱引用跟踪 channel，并在重连后恢复 channel 及其消费者.
                # 此处不能关闭连接，否则已注册的消费者不会恢复.
                channel = await _bounded(self._open_channel(connection), self._meta.connection_timeout, "open channel")
                self._channel = channel
                self._started = True
                await self._restore_or_discard_locked(channel)
                return channel
            if connection is not None:
                self._connection = None
                with contextlib.suppress(Exception):
                    await connection.close()
            connection = await _bounded(self._connect(), self._meta.connection_timeout, "connect")
            try:
                channel = await _bounded(self._open_channel(connection), self._meta.connection_timeout, "open channel")
            except BaseException:
                with contextlib.suppress(Exception):
                    await connection.close()
                raise
            self._connection = connection
            self._channel = channel
            self._started = True
            await self._restore_or_discard_locked(channel)
            return channel

    async def _restore_or_discard_locked(self, channel: Any) -> None:
        """在新 channel 上恢复消费者；恢复被中断时丢弃该 channel.

        参数：`channel` 是刚建立并已写入引用的 channel；调用方必须已持有 `_lock`.
        恢复被取消或事件循环关停打断时，新 channel 上只有部分消费者；
        看护任务只检查“channel 未关闭”，若把这种 channel 留在引用里，
        剩余消费者将永远不会恢复，消息会在队列中持续积压.
        因此中断时清空引用并尽力关闭该 channel（其上已恢复的消费者随之失效），
        下一次操作或看护会整体重建并恢复所有注册.
        """
        try:
            await self._restore_consumers_locked(channel)
        except BaseException:
            if self._channel is channel:
                self._channel = None
                self._started = False
            # 清理是尽力而为：取消正在传播时，清理失败不能替换原始异常.
            with contextlib.suppress(BaseException):
                await _bounded(channel.close(), _CLOSE_TIMEOUT, "close channel")
            raise

    def _start_watchdog_locked(self) -> None:
        """确保 channel 看护任务在运行；调用方必须已持有 `_lock`.

        Returns:
            None: 无返回值.

        设计逻辑：只有注册了消费者才需要看护；任务在 channel 被 broker 关闭
        而后续没有任何操作触发重建时兜底恢复，`aclose()` 负责取消.
        """
        if self._watchdog is None or self._watchdog.done():
            self._watchdog = asyncio.create_task(self._channel_watchdog())

    async def _channel_watchdog(self) -> None:
        """低频检查 channel；被 broker 关闭时重建并恢复消费者.

        Returns:
            None: 无返回值；客户端关闭时任务自行退出.

        设计逻辑：aio-pika 的 robust 连接只负责连接级重连；broker 主动关闭
        channel（例如队列被删除）后，纯消费者没有后续操作触发 `_ensure_channel()`，
        会永久停摆并让消息在队列里积压（有 TTL 时最终丢失）.
        这里补上恢复路径：恢复失败只记日志，下一轮继续尝试；
        任务不取消在途消费者，只重建 channel 与注册.
        """
        while not self._closed:
            await asyncio.sleep(_WATCHDOG_INTERVAL)
            if self._closed or not self._consumers:
                continue
            channel = self._channel
            if channel is not None and not channel.is_closed:
                continue
            try:
                await self._ensure_channel()
            except asyncio.CancelledError:
                raise
            except Exception as err:  # noqa: BLE001 - 看护失败不能让后台任务退出
                self._logger.warning(
                    "RabbitMQ channel watchdog recovery failed: %s",
                    _safe_error_text(err),
                )

    async def _ack_message(self, message: Any, started: float) -> None:
        """有界确认消息；确认失败记录事件但不掩盖业务结果."""
        try:
            await _bounded(message.ack(), self._meta.connection_timeout, "ack")
        except Exception as err:  # noqa: BLE001 - 确认失败只记录，不掩盖业务结果
            self._emit("consume", "failure", duration=time.perf_counter() - started, error=type(err).__name__)
            self._logger.warning(
                "RabbitMQ ack failed: delivery_tag=%s err=%s",
                getattr(message, "delivery_tag", 0),
                _safe_error_text(err),
            )
            return
        self._emit("consume", "success", duration=time.perf_counter() - started)

    async def _nack_message(self, message: Any, registration: _AsyncConsumer, started: float, err: Exception) -> None:
        """有界拒绝业务处理失败的消息，并按注册策略决定是否重投."""
        try:
            await _bounded(
                message.nack(requeue=registration.requeue_on_error),
                self._meta.connection_timeout,
                "nack",
            )
        except Exception as cleanup_err:  # noqa: BLE001 - 清理失败不能覆盖原始业务异常
            self._logger.warning(
                "RabbitMQ nack failed: queue=%s delivery_tag=%s err=%s",
                escape_log_text(registration.queue_name),
                getattr(message, "delivery_tag", 0),
                _safe_error_text(cleanup_err),
            )
        self._emit("consume", "failure", duration=time.perf_counter() - started, error=type(err).__name__)

    async def _nack_cancelled_message(self, message: Any, started: float) -> None:
        """取消处理时有界重投消息，清理失败不得覆盖原始取消."""
        try:
            await _bounded(message.nack(requeue=True), self._meta.connection_timeout, "nack")
        except (Exception, asyncio.CancelledError) as err:  # noqa: BLE001 - 必须保留原始取消
            self._logger.warning(
                "RabbitMQ cancelled-handler nack failed: delivery_tag=%s err=%s",
                getattr(message, "delivery_tag", 0),
                _safe_error_text(err),
            )
        self._emit("consume", "cancelled", duration=time.perf_counter() - started, error="CancelledError")

    async def _finish_sync_handler(
        self,
        work: asyncio.Task[Any],
        message: Any,
        registration: _AsyncConsumer,
        started: float,
    ) -> None:
        """在取消调用后继续等待同步线程收尾，并安全确认或重投消息."""
        if work.cancelled():
            # 取消 to_thread 只停止等待，线程仍在执行；此时 handler 结果未知，
            # 立即 nack(requeue=True) 会让重投的消息与仍在运行的线程并发重复处理.
            # 保持未确认，由 broker 在 channel/连接关闭后重投.
            self._logger.warning(
                "RabbitMQ sync handler still running after close timeout; leaving message unacked: "
                "queue=%s delivery_tag=%s",
                escape_log_text(registration.queue_name),
                getattr(message, "delivery_tag", 0),
            )
            self._emit("consume", "cancelled", duration=time.perf_counter() - started, error="CancelledError")
            return
        try:
            result = work.result()
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            await self._nack_cancelled_message(message, started)
        except Exception as err:  # noqa: BLE001 - 后台收尾需要记录任意业务异常
            self._logger.error(  # noqa: TRY400 - 错误文本已脱敏，栈信息由上层统一记录
                "RabbitMQ consume failed: queue=%s delivery_tag=%s err=%s",
                escape_log_text(registration.queue_name),
                getattr(message, "delivery_tag", 0),
                _safe_error_text(err),
            )
            await self._nack_message(message, registration, started, err)
        else:
            await self._ack_message(message, started)

    def _consumer_callback(self, registration: _AsyncConsumer) -> Callable[[Any], Awaitable[None]]:
        """为一次消费者注册生成 aio-pika 回调；恢复后仍复用同一份逻辑."""

        async def on_message(message: Any) -> None:
            item = RmqMessage(
                body=message.body,
                headers=dict(message.headers or {}),
                routing_key=message.routing_key or "",
                redelivered=bool(message.redelivered),
                delivery_tag=message.delivery_tag or 0,
                content_type=message_text_property(
                    message,
                    "content_type",
                    "application/octet-stream",
                ),
                message_id=message_text_property(message, "message_id"),
                correlation_id=message_text_property(message, "correlation_id"),
                reply_to=message_text_property(message, "reply_to"),
                persistent=getattr(getattr(message, "properties", None), "delivery_mode", None)
                == _PERSISTENT_DELIVERY_MODE,
                amqp_properties=message_amqp_properties(getattr(message, "properties", None)),
            )
            started = time.perf_counter()
            settlement_deferred = False
            try:
                if _is_async_callable(registration.handler):
                    result = registration.handler(item)
                    if inspect.isawaitable(result):
                        await result
                else:
                    # to_thread 的取消只能停止等待，不能终止线程；此时不能立即 nack，
                    # 否则旧线程仍在执行时重投会造成并发重复处理.
                    work = asyncio.create_task(asyncio.to_thread(registration.handler, item))
                    # 线程任务与随后的结算任务都要登记：aclose() 关闭 channel 前
                    # 必须等同步 handler 真正结束并完成 ack/nack.
                    self._track_background_task(work)
                    try:
                        result = await asyncio.shield(work)
                    except asyncio.CancelledError:
                        settlement_deferred = True

                        def finish(done: asyncio.Task[Any]) -> None:
                            task = asyncio.create_task(self._finish_sync_handler(done, message, registration, started))
                            self._track_background_task(task)

                        work.add_done_callback(finish)
                        raise
                    if inspect.isawaitable(result):
                        await result
            except asyncio.CancelledError:
                if not settlement_deferred:
                    await self._nack_cancelled_message(message, started)
                raise
            except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
                self._logger.error(  # noqa: TRY400 - 错误文本已脱敏，栈信息由上层统一记录
                    "RabbitMQ consume failed: queue=%s delivery_tag=%s err=%s",
                    escape_log_text(registration.queue_name),
                    item.delivery_tag,
                    _safe_error_text(err),
                )
                await self._nack_message(message, registration, started, err)
            else:
                await self._ack_message(message, started)

        return on_message

    async def _open_consumer_queue(self, channel: Any, registration: _AsyncConsumer) -> Any:
        """按注册信息声明或获取队列对象；RPC 受 `connection_timeout` 约束."""
        timeout = self._meta.connection_timeout
        if registration.auto_declare:
            return await _bounded(
                channel.declare_queue(
                    registration.queue_name,
                    durable=registration.durable,
                    exclusive=registration.exclusive,
                    auto_delete=registration.auto_delete,
                    arguments=registration.arguments,
                ),
                timeout,
                "declare consumer queue",
            )
        return await _bounded(
            channel.get_queue(registration.queue_name),
            timeout,
            "open consumer queue",
        )

    async def _cancel_consumer_quiet(self, registration: _AsyncConsumer) -> None:
        """有界撤销一次消费者注册；清理失败不得覆盖原始异常或取消."""
        if registration.queue is None or not registration.tag:
            return
        try:
            await _bounded(
                registration.queue.cancel(registration.tag),
                self._meta.connection_timeout,
                "cancel consumer",
            )
        except (Exception, asyncio.CancelledError) as err:  # noqa: BLE001 - 必须保留原始取消
            self._logger.debug(
                "RabbitMQ consumer cancel failed: queue=%s tag=%s err=%s",
                escape_log_text(registration.queue_name),
                escape_log_text(registration.tag),
                _safe_error_text(err),
            )

    async def _start_consumer(self, channel: Any, registration: _AsyncConsumer) -> str:
        """在指定 channel 上启动消费者，并更新注册中的 tag 与 queue.

        设计逻辑：`set_qos`/`declare_queue`/`consume` 都是驱动 RPC，
        必须受 `connection_timeout` 约束；否则 broker 半死时调用方（包括
        channel 重建恢复路径）会无限挂住.
        """
        timeout = self._meta.connection_timeout
        await _bounded(channel.set_qos(prefetch_count=registration.prefetch), timeout, "set qos")
        queue_obj = await self._open_consumer_queue(channel, registration)
        registration.queue = queue_obj
        try:
            tag = str(
                await _bounded(
                    queue_obj.consume(
                        self._consumer_callback(registration),
                        no_ack=False,
                        consumer_tag=registration.tag,
                    ),
                    timeout,
                    "start consumer",
                )
            )
        except BaseException:
            # consumer_tag 预先已知，即使 broker 已注册但响应丢失也能尝试撤销.
            await self._cancel_consumer_quiet(registration)
            raise
        registration.tag = tag or registration.tag
        return tag

    async def _restore_consumers_locked(self, channel: Any) -> None:
        """在新建 channel 上恢复全部消费者；调用方必须已持有 `_lock`.

        单个消费者恢复失败只记日志，注册保留到下一次 channel 重建再试.
        `auto_declare=True` 的消费者会重新声明队列，语义与首次 consume 一致.
        """
        for registration in tuple(self._consumers):
            try:
                await self._start_consumer(channel, registration)
                self._logger.warning(
                    "RabbitMQ consumer recovered on a new channel: queue=%s tag=%s",
                    escape_log_text(registration.queue_name),
                    escape_log_text(registration.tag),
                )
            except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
                self._logger.error(  # noqa: TRY400 - 错误文本已脱敏，栈信息由上层统一记录
                    "RabbitMQ consumer recovery failed: queue=%s err=%s",
                    escape_log_text(registration.queue_name),
                    _safe_error_text(err),
                )

    async def _reset(self, failed_channel: Any = None, failed_connection: Any = None) -> None:
        """关闭当前连接与 channel；与 `_ensure_channel` 使用同一把锁串行化.

        多个任务可能同时检测到断连.
        若触发重置的 channel 或 connection 已被其它任务替换，则不再关闭当前对象，
        否则会错误关闭刚建立的连接.

        Args:
            failed_channel (Any, optional): 触发重置的 channel；None 表示不按 channel 过滤.
            failed_connection (Any, optional): 触发重置的连接；None 表示不按连接过滤.
        """
        async with self._lock:
            if failed_channel is not None and self._channel is not failed_channel:
                return
            if failed_connection is not None and self._connection is not failed_connection:
                return
            await self._reset_locked()

    async def _reset_locked(self) -> None:
        """丢弃不可用的 channel 或 connection；仍然存活的 robust 连接必须保留.

        aio-pika 的 `RobustConnection` 用 WeakSet 跟踪 channel，并在重连后恢复 channel
        与消费者.
        若在此处直接关闭仍然存活的连接或通道，驱动的自动恢复也会失效，
        消费者会在无错误提示的情况下停止接收消息.
        """
        channel = self._channel
        if channel is not None and channel.is_closed:
            self._channel = None
            with contextlib.suppress(Exception):
                await channel.close()
        connection = self._connection
        if connection is not None and connection.is_closed:
            remaining, self._channel = self._channel, None
            self._connection = None
            if remaining is not None:
                with contextlib.suppress(Exception):
                    await remaining.close()
            with contextlib.suppress(Exception):
                await connection.close()

    async def _discard_channel(self, channel: Any) -> None:
        """丢弃一条状态不可信的 channel：尽力关闭并强制清除引用.

        参数：`channel` 是刚超时的 channel。
        返回：无返回值。

        原因：驱动可能吞掉取消、操作仍在后台执行，`is_closed` 未必已置位；
        只调用 `_reset()` 会因“仍打开”而保留它，导致 get 滞留未确认消息、
        publish 重试重复投递。关闭本身也受 `_CLOSE_TIMEOUT` 约束，
        即使关闭失败或超时，也强制清空引用，让下一次操作重建.
        """
        with contextlib.suppress(Exception):
            await _bounded(channel.close(), _CLOSE_TIMEOUT, "close channel")
        async with self._lock:
            if self._channel is channel:
                self._channel = None

    async def _run(self, operation: str, func: Callable[[Any], Any], *, write: bool, retry: bool | None = None) -> Any:
        attempts = self._attempts(write=write, retry=retry)

        async def attempt() -> Any:
            channel = None
            try:
                channel = await self._ensure_channel()
                return await _bounded(func(channel), self._meta.connection_timeout, operation)
            except ClientError as err:
                if isinstance(err, ClientTimeoutError) and channel is not None:
                    # 驱动可能吞掉取消、操作仍在后台执行：channel 状态不可信，
                    # 必须丢弃，避免 get 滞留未确认消息或 publish 重试重复投递.
                    await self._discard_channel(channel)
                raise
            except Exception as err:
                mapped = _map_error(err, operation)
                if isinstance(mapped, ClientConnectionError) and channel is not None:
                    # 只重置本次失败的那条 channel，避免关闭并发任务刚建立的新连接.
                    await self._reset(channel)
                elif isinstance(mapped, ClientTimeoutError) and channel is not None:
                    await self._discard_channel(channel)
                raise mapped from err

        started = time.perf_counter()
        outcome = "failure"
        error = ""
        try:
            async with self._breaker.async_guard(failure_on=_FAILURE_ON):
                result = await run_async(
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

    async def declare_queue(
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

        队列名可为空：服务端会生成临时名并返回，调用方应以返回值为准.
        声明是幂等操作，默认允许重试.

        Args:
            name (str, optional): 队列名；空串回落到 `RmqMeta.queue`，仍为空时服务端生成.
            durable (bool | None, optional): 是否持久化；None 回落到 `RmqMeta.durable`.
            exclusive (bool, optional): 是否排他.
            auto_delete (bool, optional): 是否自动删除.
            arguments (Mapping[str, Any] | None, optional): 队列参数.
            retry (bool | None, optional): 是否自动重试；默认 True.

        Returns:
            str: 服务端确认的队列名.

        Raises:
            ClientConfigError: 参数或依赖缺失.
            ClientOperationError: broker 拒绝声明.
            ClientConnectionError: 连接不可用.
            ClientTimeoutError: 操作超时.
        """
        queue_name = _validate_amqp_name(
            name or self._meta.queue, "RmqAsyncClient.declare_queue name", allow_empty=True
        )
        is_durable = self._meta.durable if durable is None else durable

        async def action(channel: Any) -> str:
            queue = await channel.declare_queue(
                queue_name,
                durable=is_durable,
                exclusive=exclusive,
                auto_delete=auto_delete,
                arguments=dict(arguments) if arguments else None,
            )
            return str(queue.name)

        return str(await self._run("declare_queue", action, write=True, retry=retry))

    async def declare_exchange(
        self,
        name: str = "",
        *,
        kind: str = "direct",
        durable: bool | None = None,
        auto_delete: bool = False,
        retry: bool | None = True,
    ) -> str:
        """声明交换机并返回名称.

        交换机名必须非空；类型限定在 direct / fanout / topic / headers.
        声明是幂等写操作，默认允许重试.

        Args:
            name (str, optional): 交换机名；空串回落到 `RmqMeta.exchange`.
            kind (str, optional): 交换机类型，默认 `direct`.
            durable (bool | None, optional): 是否持久化；None 回落到 `RmqMeta.durable`.
            auto_delete (bool, optional): 是否自动删除.
            retry (bool | None, optional): 是否自动重试；默认 True.

        Returns:
            str: 声明使用的交换机名.

        Raises:
            ClientConfigError: 交换机名为空或类型未知.
            ClientOperationError: broker 拒绝声明.
            ClientConnectionError: 连接不可用.
        """
        aio_pika = _load_aio_pika()
        exchange = _validate_amqp_name(
            name or self._meta.exchange, "RmqAsyncClient.declare_exchange name", allow_empty=True
        )
        if not exchange:
            raise ClientConfigError("declare_exchange requires an explicit exchange or RmqMeta.exchange")
        if kind not in _EXCHANGE_KINDS:
            raise ClientConfigError(f"exchange type must be one of {_EXCHANGE_KINDS}; got {kind!r}")
        exchange_type = getattr(aio_pika.ExchangeType, kind.upper())
        is_durable = self._meta.durable if durable is None else durable

        async def action(channel: Any) -> str:
            await channel.declare_exchange(
                exchange,
                exchange_type,
                durable=is_durable,
                auto_delete=auto_delete,
            )
            return exchange

        return str(await self._run("declare_exchange", action, write=True, retry=retry))

    async def publish(  # noqa: PLR0913 - 公开 API 需要保留 AMQP 属性参数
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

        `mandatory=True` 时，无法路由的消息会被退回或触发异常；
        发布通过 publisher confirm 确认，返回 False 也视为失败.
        字符串消息体会先编码为 UTF-8.

        Args:
            body (bytes | str): 消息体.
            exchange (str | None, optional): 交换机；None 回落到 `RmqMeta.exchange`.
            routing_key (str | None, optional): 路由键；None 回落到 `RmqMeta.routing_key`.
            headers (Mapping[str, Any] | None, optional): 消息头.
            persistent (bool, optional): 是否持久化消息.
            content_type (str, optional): 内容类型.
            message_id (str | None, optional): 消息 ID；重试拓扑用它保留原始标识.
            correlation_id (str | None, optional): 关联 ID；用于请求-响应链路追踪.
            reply_to (str | None, optional): 回复地址；重试时保留响应链路.
            amqp_properties (Mapping[str, Any] | None, optional): 需要透传的其余 AMQP
                属性（`content_encoding` / `priority` / `expiration` / `type` /
                `user_id` / `app_id` / `timestamp` / `cluster_id`）；
                `content_type` 等已显式建模的字段不能出现在这里.
            mandatory (bool, optional): 无法路由时是否让 broker 退回；默认 True，
                避免 exchange 未绑定队列时消息被丢弃且不报错.
            retry (bool | None, optional): 是否重试；None 时读 `RmqMeta.retry_writes`.

        Returns:
            None: 发布成功时无返回值.

        Raises:
            ClientConfigError: 消息体不是 bytes/str、透传属性名非法，或缺少依赖.
            ClientOperationError: broker 拒收、nack 或消息无法路由.
            ClientConnectionError: 连接不可用.
            ClientTimeoutError: 等待确认超时.

        设计逻辑：复用内部 `_run` 统一处理重试、熔断与指标；
        发布连接错误时只重置本次失败的 channel，避免关掉并发任务刚建立的新连接.
        """
        aio_pika = _load_aio_pika()
        body_bytes = _body_bytes(body, "RmqAsyncClient.publish body")
        exchange_name = _validate_amqp_name(
            self._meta.exchange if exchange is None else exchange,
            "RmqAsyncClient.publish exchange",
            allow_empty=True,
        )
        route = _validate_amqp_name(
            self._meta.routing_key if routing_key is None else routing_key,
            "RmqAsyncClient.publish routing_key",
            allow_empty=True,
        )
        delivery_mode = aio_pika.DeliveryMode.PERSISTENT if persistent else aio_pika.DeliveryMode.NOT_PERSISTENT
        extra = check_amqp_properties(amqp_properties, "RmqAsyncClient.publish amqp_properties")
        message = aio_pika.Message(
            body=body_bytes,
            headers=dict(headers) if headers else None,
            content_type=content_type,
            delivery_mode=delivery_mode,
            message_id=message_id,
            correlation_id=correlation_id,
            reply_to=reply_to,
            **extra,
        )

        async def action(channel: Any) -> None:
            target = (
                channel.default_exchange
                if not exchange_name
                else await channel.get_exchange(exchange_name, ensure=False)
            )
            confirmed = await target.publish(message, routing_key=route, mandatory=mandatory)
            # aio-pika 在 on_return_raises=False 时会把 Basic.Return 包装成
            # DeliveredMessage 并返回；它不是发布确认，必须按不可路由失败处理.
            if confirmed is False or type(confirmed).__name__ == "DeliveredMessage":
                raise ClientOperationError(
                    f"RabbitMQ publish was not confirmed: exchange={exchange_name!r} routing_key={route!r}"
                )

        await self._run("publish", action, write=True, retry=retry)

    async def consume(  # noqa: PLR0913 - 公开 API 需要保留队列声明参数
        self,
        queue: str = "",
        handler: Callable[[RmqMessage], Any] | None = None,
        *,
        prefetch: int | None = None,
        requeue_on_error: bool = True,
        auto_declare: bool = True,
        durable: bool | None = None,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: Mapping[str, Any] | None = None,
    ) -> str:
        """开始消费队列，返回消费者标签.

        Args:
            queue (str, optional): 队列名；空串回落到 `RmqMeta.queue`.
            handler (Callable[[RmqMessage], Any] | None, optional): 处理函数，可为协程.
            prefetch (int | None, optional): 预取数量；None 回落到 `RmqMeta.prefetch`.
            requeue_on_error (bool, optional): 处理抛异常时是否重投；默认 True，避免消息丢失.
                毒消息应显式设为 False 或配置 DLX，否则会持续重投.
            auto_declare (bool, optional): 是否按注册参数声明队列.
            durable (bool | None, optional): 队列持久化；None 回落到 `RmqMeta.durable`.
            exclusive (bool, optional): 是否声明排他队列，默认 False.
            auto_delete (bool, optional): 是否在最后一个消费者断开后自动删除，默认 False.
            arguments (Mapping[str, Any] | None, optional): AMQP 队列参数（如
                `x-message-ttl` / 死信路由）；首次声明与重建恢复使用同一组参数，
                否则 broker 会因属性不一致返回 406 PRECONDITION_FAILED.

        Returns:
            str: 消费者标签，只用于观测.

        Raises:
            ClientConfigError: 缺少队列名、handler 不可调用、prefetch 非法，
                或队列参数不是映射.
            ClientStateError: 注册期间 channel 连续被替换，或客户端已关闭.
            ClientOperationError: broker 拒绝消费.
            ClientConnectionError: 连接不可用.

        Note:
            handler 正常返回后由客户端 ack，抛异常时按 `requeue_on_error` 执行 nack.
            普通网络抖动由 aio-pika 的 robust 连接恢复.
            channel 因 broker 主动关闭（例如队列被删除）而重建时，
            客户端会自动恢复已注册的消费者；
            `auto_declare=True` 的消费者会重新声明队列，并复用注册时的
            `durable` / `exclusive` / `auto_delete` / `arguments`.
            恢复失败只记日志，注册保留到下一次 channel 重建再试.
            注册阶段若 channel 被其它任务反复替换，最多尝试 5 次，之后抛 `ClientStateError`.
            返回的 tag 只用于观测.
            取消消费者统一由 `aclose()` 负责.

        设计逻辑：注册与 channel 校验在同一把锁内完成，避免“启动成功但 channel 已被替换”
        导致消费者挂在旧 channel 上；失败时撤销本次注册并退避重试，避免与重建任务抢跑.
        """
        queue_name = _validate_amqp_name(queue or self._meta.queue, "RmqAsyncClient.consume queue", allow_empty=True)
        if not queue_name:
            raise ClientConfigError("consume requires an explicit queue or RmqMeta.queue")
        if not callable(handler):
            raise ClientConfigError("consume requires a callable handler")
        count = self._meta.prefetch if prefetch is None else prefetch
        require_int(count, "RmqAsyncClient.consume prefetch", minimum=1)
        is_durable = self._meta.durable if durable is None else require_bool(durable, "RmqAsyncClient.consume durable")
        is_exclusive = require_bool(exclusive, "RmqAsyncClient.consume exclusive")
        is_auto_delete = require_bool(auto_delete, "RmqAsyncClient.consume auto_delete")
        if arguments is not None and not isinstance(arguments, Mapping):
            raise ClientConfigError("RmqAsyncClient.consume arguments must be a mapping")
        registration = _AsyncConsumer(
            queue_name=queue_name,
            handler=handler,
            prefetch=count,
            requeue_on_error=requeue_on_error,
            auto_declare=auto_declare,
            durable=is_durable,
            exclusive=is_exclusive,
            auto_delete=is_auto_delete,
            arguments=dict(arguments) if arguments is not None else None,
            tag=f"omniutils-{uuid.uuid4().hex}",
        )
        for attempt in range(1, _CONSUME_REGISTER_ATTEMPTS + 1):
            try:
                channel = await self._ensure_channel()
                tag = await self._start_consumer(channel, registration)
            except ClientError:
                raise
            except Exception as err:
                raise _map_error(err, "consume") from err
            try:
                async with self._lock:
                    current = self._channel
                    if self._closed:
                        state = "closed"
                    elif current is not None and current is channel and not current.is_closed:
                        self._consumers.append(registration)
                        self._start_watchdog_locked()
                        state = "registered"
                    else:
                        state = "retry"
            except BaseException:
                # 等锁期间被取消时 broker 侧消费者已经启动、本地还没登记；
                # 必须在此撤销，否则它会不受 aclose() 管理地继续消费消息.
                await self._cancel_consumer_quiet(registration)
                raise
            if state == "registered":
                return tag
            # 启动期间 channel 被关闭或替换：撤销这次注册，在新 channel 上重试.
            await self._cancel_consumer_quiet(registration)
            if state == "closed":
                raise ClientStateError("RmqAsyncClient is closed and no consumer is registered")
            if attempt < _CONSUME_REGISTER_ATTEMPTS:
                # channel 正被其它任务重建，短暂退避后重新获取，避免与重建任务反复抢跑.
                await asyncio.sleep(min(0.05 * 2 ** (attempt - 1), 1.0))
        raise ClientStateError(
            f"RmqAsyncClient consumer registration failed: "
            f"channel was rebuilt {_CONSUME_REGISTER_ATTEMPTS} times in a row"
        )

    async def ping(self) -> bool:
        """检查连接与 channel 是否可用.

        连接尚未建立时会先建立一次；否则等待 robust 连接的 `ready()`，
        最多等待 `connection_timeout` 秒；随后确认当前 channel 未关闭.

        Returns:
            bool: 连接可用且 channel 未关闭时返回 True.

        设计逻辑：robust 连接 `ready()` 只说明连接可用，channel 仍可能已被关闭；
        发布/消费会因此失败，所以健康检查必须同时看 channel.
        探测失败只重置本次探测使用的连接，其它任务可能已经重连成功；
        异常被吞成 False，便于 `health_all()` 继续检查其它名称.
        """
        try:
            connection = self._connection
            if connection is None or connection.is_closed:
                await self._ensure_channel()
                return True
            ready = getattr(connection, "ready", None)
            if callable(ready):
                await _bounded(ready(), self._meta.connection_timeout, "ping")
            channel = self._channel
            if channel is not None and channel.is_closed:
                await self._reset(failed_channel=channel)
                return False
            return True
        except ClientError:
            return False
        except Exception as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            # 只重置本次探测用的连接；其它任务可能已经重连成功.
            if connection is not None:
                await self._reset(failed_connection=connection)
            self._logger.warning("RabbitMQ ping failed: %s", _safe_error_text(err))
            return False

    def _track_background_task(self, task: asyncio.Task[Any]) -> None:
        """保留后台收尾任务的强引用，完成后自动移出集合.

        参数：`task` 是同步 handler 的线程任务或补做 ack/nack 的结算任务.
        返回：无返回值.
        原因：事件循环只持弱引用，不在这里保活会被 GC 中断，消息结算丢失.
        """
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    async def _drain_background(self) -> None:
        """等待后台收尾与结算任务完成；超出关闭超时后取消剩余任务.

        Returns:
            None: 无返回值.

        设计逻辑：同步 handler 线程不可取消，其 `to_thread` 任务要等线程结束后
        才触发结算任务；这里循环等待两阶段都完成，并受同一个关闭超时约束.
        未完成的结算保持未确认，由 broker 重投：
        宁可重复投递，也不能在未确认 handler 结果时伪造 ack.
        """
        deadline = time.monotonic() + _CLOSE_TIMEOUT
        while True:
            pending = {task for task in self._background if not task.done()}
            if not pending:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                self._logger.warning(
                    "RabbitMQ close timed out waiting for %d background settlement tasks; their messages stay unacked",
                    len(pending),
                )
                return
            await asyncio.wait(pending, timeout=remaining)
            # 让刚完成任务的 done 回调先运行：它可能登记新的延迟结算任务.
            await asyncio.sleep(0)

    async def aclose(self) -> None:
        """关闭消费者、channel 与连接；可重复调用.

        取消消费者与关闭连接的异常都被吞掉，保证关停流程不会因单个驱动错误中断.
        关闭前等待延迟结算任务完成，未完成的保持未确认，由 broker 重投.
        关闭被取消时恢复可重试状态，保留 channel/connection 引用，允许再次关闭.

        Returns:
            None: 无返回值.

        设计逻辑：先取消消费者再关闭 channel/connection，避免 broker 继续投递；
        只有在锁内完成状态切换后才执行 I/O，既串行化并发关闭，
        又避免在锁内做网络等待.
        """
        self._ensure_loop()
        if self._closed:
            return
        async with self._lock:
            if self.closed:
                return
            self._closed = True
            consumers = tuple(self._consumers)
            channel = self._channel
            connection = self._connection
        try:
            for registration in consumers:
                await self._cancel_consumer_quiet(registration)
            # 延迟结算的 ack/nack 需要 channel，必须在关闭 channel 之前排空.
            await self._drain_background()
            if channel is not None:
                with contextlib.suppress(Exception):
                    await _bounded(channel.close(), _CLOSE_TIMEOUT, "close channel")
            if connection is not None:
                with contextlib.suppress(Exception):
                    await _bounded(connection.close(), _CLOSE_TIMEOUT, "close connection")
        except BaseException:
            async with self._lock:
                self._closed = False
            raise
        async with self._lock:
            self._consumers = []
            if self._channel is channel:
                self._channel = None
            if self._connection is connection:
                self._connection = None
            watchdog = self._watchdog
            self._watchdog = None
        if watchdog is not None and not watchdog.done():
            watchdog.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watchdog

    async def __aenter__(self) -> Self:
        """进入异步上下文时确保连接与 channel 可用并返回自身.

        Returns:
            Self: 已完成 `start()` 的客户端.

        设计逻辑：把建连失败提前到进入阶段，避免在业务代码中途才暴露连接问题.
        """
        return await self.start()

    async def __aexit__(self, *exc: object) -> None:
        """退出异步上下文时关闭消费者、channel 与连接.

        Args:
            *exc (object): 上下文异常信息，原样忽略.

        Returns:
            None: 不抑制异常；异常继续向上传播.
        """
        await self.aclose()
