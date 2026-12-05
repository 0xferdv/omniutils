#!/usr/bin/python3

# @Author : 0xfe
# @File   : meta.py
# @Time   : 2026/12/05

"""RabbitMQ 消息、连接配置与同步/异步共享逻辑."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from omniutils.client.errors import ClientConfigError
from omniutils.client.meta import MetaBase, require_bool, require_int, require_number, require_text
from omniutils.client.resilience import CircuitBreaker, CircuitConfig, RetryPolicy


@dataclass(frozen=True)
class RmqMessage:
    """消费到的一条消息.

    不可变值对象：回调拿到后可直接转交业务层；若需要延迟确认，
    应连同 `delivery_tag` 一起带回同一线程的客户端调用 `ack()` / `nack()`.
    `headers` 与 `body` 来自驱动，调用方不应依赖其内部可变性.

    Attributes:
        body (bytes): 消息体，驱动已解码为 bytes.
        headers (Mapping[str, Any]): 消息头；缺失时为空映射.
        routing_key (str): 投递时的路由键，默认交换机下通常为队列名.
        redelivered (bool): broker 是否标记为重投；业务可用它识别重复投递.
        delivery_tag (int): 投递标签，仅在取到它的连接与线程上有效.
        content_type (str): 原始消息内容类型；缺失时按二进制流处理.
        message_id (str): 原始消息 ID，供重试与链路追踪复用.
        correlation_id (str): 原始关联 ID，供请求-响应链路复用.
        reply_to (str): 原始回复地址；重试时保留，避免响应链路断裂.
        persistent (bool): 原始消息是否持久化（AMQP `delivery_mode=2`）；
            重试/死信复投按它恢复，避免把 transient 消息静默升级为持久消息.
        amqp_properties (Mapping[str, Any]): 其余需要原样保留的 AMQP 属性
            （`content_encoding` / `priority` / `expiration` / `type` /
            `user_id` / `app_id` / `timestamp` 等）；重试复投时透传.
    """

    body: bytes
    headers: Mapping[str, Any] = field(default_factory=dict)
    routing_key: str = ""
    redelivered: bool = False
    delivery_tag: int = 0
    content_type: str = "application/octet-stream"
    message_id: str = ""
    correlation_id: str = ""
    reply_to: str = ""
    persistent: bool = True
    amqp_properties: Mapping[str, Any] = field(default_factory=dict)


# 可以原样透传的 AMQP 属性；`content_type` / `delivery_mode` / `headers` /
# `message_id` / `correlation_id` / `reply_to` 已由 `publish()` 显式建模.
_PASSTHROUGH_AMQP_PROPERTIES = frozenset(
    ("content_encoding", "priority", "expiration", "type", "user_id", "app_id", "timestamp", "cluster_id")
)


def message_amqp_properties(properties: Any) -> dict[str, Any]:
    """提取需要随消息保留、但未被 `RmqMessage` 显式建模的 AMQP 属性.

    Args:
        properties (Any): pika `BasicProperties` 或 aio-pika 消息的
            `properties` 对象；None 或缺失字段会被跳过.

    Returns:
        dict[str, Any]: 属性名到值的映射；没有可保留属性时为空字典.

    设计逻辑：`expiration`（per-message TTL）、`priority`、
    `content_encoding` 等会改变下游语义，重试/死信复投必须原样带回；
    用白名单集中收集，避免驱动新增字段时把它们悄悄带进发布路径.
    """
    if properties is None:
        return {}
    result: dict[str, Any] = {}
    for name in _PASSTHROUGH_AMQP_PROPERTIES:
        value = getattr(properties, name, None)
        if value is not None:
            result[name] = value
    return result


def check_amqp_properties(properties: Mapping[str, Any] | None, where: str) -> dict[str, Any]:
    """校验透传属性名并复制为普通字典.

    Args:
        properties (Mapping[str, Any] | None): 待透传的 AMQP 属性.
        where (str): 报错位置，便于定位调用方.

    Returns:
        dict[str, Any]: 校验后的副本；None 返回空字典.

    Raises:
        ClientConfigError: 属性名不在白名单内（避免驱动在发布时才报未知参数）.

    设计逻辑：发布路径只接受白名单字段；`content_type` / `delivery_mode` 等
    已由 `publish()` 的显式参数负责，混入这里会造成两份真值.
    """
    if not properties:
        return {}
    unknown = sorted(set(properties) - _PASSTHROUGH_AMQP_PROPERTIES)
    if unknown:
        raise ClientConfigError(
            f"{where} has unsupported AMQP properties: {', '.join(unknown)}; "
            f"allowed: {', '.join(sorted(_PASSTHROUGH_AMQP_PROPERTIES))}"
        )
    return dict(properties)


# AMQP `delivery_mode`：2 表示持久化，1 表示 transient.
_PERSISTENT_DELIVERY_MODE = 2


def message_text_property(properties: Any, name: str, default: str = "") -> str:
    """从驱动 properties 中读取可选文本字段.

    Args:
        properties (Any): pika / aio-pika 的 properties 对象，可能缺少字段.
        name (str): 属性名，例如 `content_type`.
        default (str, optional): 缺失或非字符串时的回退值，默认空串.

    Returns:
        str: 属性文本；缺失、为空或类型不对时返回 `default`.

    设计逻辑：不同驱动版本对 properties 的字段覆盖并不一致，
    这里集中处理缺失值与空串，避免消费路径出现 `None` 进入消息模型.
    """
    value = getattr(properties, name, None)
    return value if isinstance(value, str) and value else default


@dataclass(frozen=True)
class RmqMeta(MetaBase):
    """RabbitMQ 连接与策略配置.

    冻结 dataclass：构造时一次性校验，之后可安全地在多线程/多协程间共享，
    也作为注册表判断“同名同配置”的依据（比较字段值而非对象身份）.

    Attributes:
        host (str): 主机名或 IP；IPv6 字面量不要带方括号，由 URL 组装处补.
        user (str): 用户名，不能为空.
        password (str): 口令；无认证时显式传空串，且不会出现在 repr 中.
        port (int): AMQP 端口，默认 5672；TLS 常用 5671.
        vhost (str): 虚拟主机，默认 `/`；路径分隔符会被 URL 转义.
        heartbeat (int): 心跳秒数，0 表示由驱动关闭心跳.
        connection_timeout (float): 建连、阻塞等待与探活的上限秒数，必须为正.
        prefetch (int): 消费预取数量，必须为正，用于限制客户端在途消息.
        exchange (str): 默认交换机；空串表示 AMQP 默认交换机.
        queue (str): 默认队列名；空串表示调用时必须显式传入.
        routing_key (str): 默认路由键；空串在默认交换机下等价于队列名.
        durable (bool): 声明队列/交换机时是否持久化，默认 True.
        ssl (bool): 是否启用 TLS（amqps）.
        ssl_ca_certs (str): CA 文件路径；空串使用系统信任库.
        ssl_certfile (str): 客户端证书路径；不需要双向认证时留空.
        ssl_keyfile (str): 客户端私钥路径；与证书配套，单独设置无意义.
        retry_writes (bool): 发布等写操作是否默认自动重试；读操作默认重试.
        retry (RetryPolicy): 重试次数与退避策略.
        circuit (CircuitConfig): 熔断阈值与恢复策略.
    """

    host: str
    user: str
    password: str = field(repr=False)
    port: int = 5672
    vhost: str = "/"
    heartbeat: int = 60
    connection_timeout: float = 10.0
    prefetch: int = 10
    exchange: str = ""
    queue: str = ""
    routing_key: str = ""
    durable: bool = True
    ssl: bool = False
    ssl_ca_certs: str = ""
    ssl_certfile: str = ""
    ssl_keyfile: str = ""
    retry_writes: bool = False
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    circuit: CircuitConfig = field(default_factory=CircuitConfig)

    def __post_init__(self) -> None:
        """校验连接、TLS 证书组合以及重试与熔断参数.

        在构造阶段集中失败，避免把非法配置带进建连路径：

        - 端口、心跳、预取、超时都做上下界检查；
        - 任一 TLS 证书字段非空却未开 `ssl` 时直接报错，防止静默降级为明文；
        - 只给私钥不给证书时报错，因为驱动无法完成握手；
        - `retry` / `circuit` 必须是策略对象，不接受 duck type 以免运行期属性缺失.

        Returns:
            None: 无返回值.

        Raises:
            ClientConfigError: 任一字段类型、范围或组合非法.
        """
        require_text(self.host, "RmqMeta.host")
        require_text(self.user, "RmqMeta.user")
        require_text(self.password, "RmqMeta.password", allow_empty=True)
        require_int(self.port, "RmqMeta.port", minimum=1, maximum=65535)
        require_text(self.vhost, "RmqMeta.vhost")
        require_int(self.heartbeat, "RmqMeta.heartbeat", minimum=0)
        require_number(self.connection_timeout, "RmqMeta.connection_timeout", minimum=0, exclusive_min=True)
        require_int(self.prefetch, "RmqMeta.prefetch", minimum=1)
        require_text(self.exchange, "RmqMeta.exchange", allow_empty=True)
        require_text(self.queue, "RmqMeta.queue", allow_empty=True)
        require_text(self.routing_key, "RmqMeta.routing_key", allow_empty=True)
        require_bool(self.durable, "RmqMeta.durable")
        require_bool(self.ssl, "RmqMeta.ssl")
        require_text(self.ssl_ca_certs, "RmqMeta.ssl_ca_certs", allow_empty=True)
        require_text(self.ssl_certfile, "RmqMeta.ssl_certfile", allow_empty=True)
        require_text(self.ssl_keyfile, "RmqMeta.ssl_keyfile", allow_empty=True)
        if any((self.ssl_ca_certs, self.ssl_certfile, self.ssl_keyfile)) and not self.ssl:
            raise ClientConfigError("RmqMeta TLS certificate/CA settings require ssl=True")
        if self.ssl_keyfile and not self.ssl_certfile:
            raise ClientConfigError("RmqMeta.ssl_keyfile requires ssl_certfile")
        require_bool(self.retry_writes, "RmqMeta.retry_writes")
        if not isinstance(self.retry, RetryPolicy):
            raise ClientConfigError("RmqMeta.retry must be a RetryPolicy")
        if not isinstance(self.circuit, CircuitConfig):
            raise ClientConfigError("RmqMeta.circuit must be a CircuitConfig")


class _RmqShared:
    """同步与异步实现共用的配置、断路器与错误映射."""

    def __init__(self, meta: RmqMeta, *, logger: Any = None) -> None:
        if not isinstance(meta, RmqMeta):
            raise ClientConfigError(f"{type(self).__name__} requires RmqMeta; got {type(meta).__name__}")
        self._meta = meta
        self._logger = logger or logging.getLogger(f"{__name__}.{type(self).__name__}")
        self._breaker = CircuitBreaker(meta.circuit, name=type(self).__name__, logger=self._logger)

    @property
    def breaker(self) -> CircuitBreaker:
        """当前熔断器，便于观测与健康检查.

        注册表通过它读取 `state` 判断是否整体判定为不健康；
        返回的是共享实例，调用方只应读取状态，不要直接改写内部计数.

        Returns:
            CircuitBreaker: 与客户端共享的熔断器实例.
        """
        return self._breaker

    def _attempts(self, *, write: bool, retry: bool | None) -> int:
        should_retry = (self._meta.retry_writes if write else True) if retry is None else bool(retry)
        return self._meta.retry.attempts if should_retry else 1
