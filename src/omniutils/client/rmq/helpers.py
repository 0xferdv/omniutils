#!/usr/bin/python3

# @Author : 0xfe
# @File   : helpers.py
# @Time   : 2026/12/05

"""RabbitMQ 同步与异步客户端共享的驱动加载、URL 脱敏与错误映射.

本模块只放两侧都会用到的纯函数，不持有连接状态，也不做 I/O 之外的决策.
依赖方向固定为 `helpers -> errors / log_safety`，`client` 与 `aio` 单向依赖本模块，
避免同步/异步实现相互引用.

关键取舍：

- 驱动（`pika` / `aio-pika`）在函数内惰性导入，未安装时只影响用到它的代码路径；
- 异常映射按类名与驱动基类双重判断，兼顾不同版本的异常层级差异；
- URL 与异常文本统一走 `log_safety` 脱敏，防止凭据进入日志；
- 关闭路径吞掉异常，保证停机流程不会被单个连接的关闭失败阻断.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
import ssl
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from omniutils.client.errors import (
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientOperationError,
    ClientTimeoutError,
)
from omniutils.client.meta import require_text
from omniutils.utils.log_safety import redact_urls_in_text

if TYPE_CHECKING:
    from omniutils.client.rmq.meta import RmqMeta

_FAILURE_ON = (ClientConnectionError, ClientTimeoutError)

_CONNECTION_ERROR_NAMES = frozenset(
    {
        "AMQPConnectionError",
        "AMQPConnectionWorkflowFailed",
        "ChannelClosed",
        "ChannelClosedByBroker",
        "ConnectionClosed",
        "ConnectionClosedByBroker",
        "ConnectionWrongStateError",
        "StreamLostError",
    }
)

_EXCHANGE_KINDS = ("direct", "fanout", "topic", "headers")

# AMQP queue/exchange/routing-key 的 shortstr 上限按 UTF-8 字节数计算.
_MAX_AMQP_NAME_BYTES = 255

# channel 在注册消费者期间被反复替换时，最多重试多少次；避免 while True 无限占用协程.
_CONSUME_REGISTER_ATTEMPTS = 5


def _validate_amqp_name(value: str, where: str, *, allow_empty: bool = False) -> str:
    """校验外部 AMQP 名称，拒绝控制字符与超长 UTF-8 字节序列.

    Args:
        value (str): 队列、交换机或路由键名称.
        where (str): 报错位置.
        allow_empty (bool, optional): 是否允许空串；默认不允许.

    Returns:
        str: 校验通过的原名称.

    Raises:
        ClientConfigError: 类型、控制字符或字节长度不合法.
    """
    text = require_text(value, where, allow_empty=allow_empty)
    if len(text.encode("utf-8")) > _MAX_AMQP_NAME_BYTES:
        raise ClientConfigError(f"{where} must be at most {_MAX_AMQP_NAME_BYTES} UTF-8 bytes")
    return text


def _load_pika() -> Any:
    """延迟导入 pika.

    Returns:
        module: pika 模块.

    Raises:
        ClientConfigError: 未安装 pika.
    """
    try:
        import pika
    except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
        raise ClientConfigError("RmqClient requires pika; install pika") from err
    return pika


def _load_aio_pika() -> Any:
    """延迟导入 aio-pika.

    Returns:
        module: aio_pika 模块.

    Raises:
        ClientConfigError: 未安装 aio-pika.
    """
    try:
        import aio_pika
    except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
        raise ClientConfigError("RmqAsyncClient requires aio-pika; install aio-pika") from err
    return aio_pika


def _amqp_url(meta: RmqMeta) -> str:
    """拼出 aio-pika 用的 AMQP URL，凭据做 URL 转义.

    Args:
        meta (RmqMeta): 配置.

    Returns:
        str: AMQP URL.
    """
    user = quote(meta.user, safe="")
    password = quote(meta.password, safe="")
    vhost = quote(meta.vhost, safe="")
    scheme = "amqps" if meta.ssl else "amqp"
    host = meta.host
    # IPv6 字面量必须加方括号，否则 yarl 会把最后一个冒号后的部分当作端口.
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"{scheme}://{user}:{password}@{host}:{meta.port}/{vhost}"


def _ssl_context(meta: RmqMeta) -> ssl.SSLContext:
    """按配置创建 TLS 上下文.

    Args:
        meta (RmqMeta): 配置.

    Returns:
        ssl.SSLContext: 客户端 TLS 上下文.

    Raises:
        ClientConfigError: 证书文件无法加载.
    """
    try:
        context = ssl.create_default_context(cafile=meta.ssl_ca_certs or None)
        if meta.ssl_certfile:
            context.load_cert_chain(meta.ssl_certfile, meta.ssl_keyfile or None)
    except (OSError, ssl.SSLError) as err:
        raise ClientConfigError(f"failed to load RabbitMQ TLS certificate: {err}") from err
    return context


_AMQP_IN_TEXT = re.compile(r"amqps?://[^\s'\"<>]+")


def _safe_error_text(value: Any) -> str:
    """去掉异常文本里 AMQP URL 的凭据与查询串.

    Args:
        value (Any): 原始异常或文本.

    Returns:
        str: 脱敏并转义控制字符后的文本.
    """
    return redact_urls_in_text(value, _AMQP_IN_TEXT)


def _body_bytes(body: bytes | str, where: str) -> bytes:
    """把消息体统一成 bytes.

    Args:
        body (bytes | str): 消息体.
        where (str): 报错里的位置.

    Returns:
        bytes: 消息体.

    Raises:
        ClientConfigError: 不是 bytes 或 str.
    """
    if isinstance(body, bytes):
        return body
    if isinstance(body, str):
        return body.encode("utf-8")
    raise ClientConfigError(f"{where} only accepts bytes or str; got {type(body).__name__}")


def _close_quiet(target: Any) -> None:
    """关闭 pika 连接或 channel，关闭异常不向外传播."""
    with contextlib.suppress(Exception):  # 关闭失败不影响主流程
        target.close()


def _close_connection_quiet(conn: Any, *, own_thread: bool, owner_alive: bool = True) -> None:
    """关闭 pika 连接；非本线程持有的连接优先投递到它自己的 ioloop.

    pika 的 `BlockingConnection` 不是线程安全的：从其它线程直接 `close()` 会访问其
    ioloop 状态，可能抛 `ConnectionWrongStateError` 或使连接状态失效.
    `add_callback_threadsafe` 把关闭动作排到拥有连接的线程（通常在 `start_consuming`
    中）执行；驱动不支持或连接已停止时回退为直接关闭，保证停机流程不会阻塞.

    拥有连接的线程已经退出时，没有任何线程会再处理这个回调，投递等于泄漏连接；
    此时直接关闭是唯一可行的处理方式.

    Args:
        conn (Any): pika 连接.
        own_thread (bool): 连接是否属于当前线程.
        owner_alive (bool, optional): 拥有连接的线程是否仍然存活.
    """
    if own_thread or not owner_alive:
        _close_quiet(conn)
        return
    add_callback = getattr(conn, "add_callback_threadsafe", None)
    if callable(add_callback):
        with contextlib.suppress(Exception):  # 连接已关闭或 ioloop 已停止时回退为直接关闭
            add_callback(conn.close)
            return
    _close_quiet(conn)


def _map_error(err: Exception, operation: str) -> ClientError:
    """把 pika 或 aio-pika 异常映射成客户端异常.

    Args:
        err (Exception): 原始异常.
        operation (str): 操作名.

    Returns:
        ClientError: 映射后的异常.
    """
    if isinstance(err, ClientError):
        return err
    if isinstance(err, (TimeoutError, asyncio.TimeoutError)):
        return ClientTimeoutError(f"RabbitMQ {operation} timed out: {_safe_error_text(err)}")
    name = type(err).__name__
    detail = _safe_error_text(err)
    if name in {"ChannelClosed", "ChannelClosedByBroker", "ConnectionClosedByBroker"}:
        reply_code = getattr(err, "reply_code", None)
        if reply_code is None and err.args and isinstance(err.args[0], int):
            # aio-pika / aiormq 的 ChannelClosed 只把 reply_code 放在 args[0]，没有同名属性.
            reply_code = err.args[0]
        if reply_code in {403, 404, 405, 406}:
            return ClientOperationError(f"RabbitMQ {operation} rejected by broker (reply_code={reply_code}): {detail}")
    if name in _CONNECTION_ERROR_NAMES:
        return ClientConnectionError(f"RabbitMQ {operation} connection failed: {detail}")
    # 两个驱动的连接异常各有十几个子类（认证失败、心跳超时、连接被对端关闭…）；
    # 只按类名枚举会遗漏大部分，必须回到驱动基类判断.
    try:
        pika = _load_pika()
    except ClientConfigError:
        pika = None
    if pika is not None and isinstance(err, pika.exceptions.AMQPConnectionError):
        return ClientConnectionError(f"RabbitMQ {operation} connection failed: {detail}")
    try:
        aio_pika = _load_aio_pika()
    except ClientConfigError:
        aio_pika = None
    if aio_pika is not None and isinstance(err, aio_pika.exceptions.AMQPConnectionError):
        return ClientConnectionError(f"RabbitMQ {operation} connection failed: {detail}")
    return ClientOperationError(f"RabbitMQ {operation} failed: {name}: {detail}")
