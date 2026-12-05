#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""RabbitMQ 客户端子包（规范导入路径 `omniutils.client.rmq`）.

对外导出同步/异步客户端、消息与配置类型，以及去重、幂等与延迟重试拓扑
等可靠性工具；内部按职责拆成 helpers / meta / client / aio / reliability.

依赖方向：`client` / `aio` 依赖 `meta` 与 `helpers`，`reliability` 依赖
`meta` 与通用客户端错误；`helpers` 不反向依赖任一客户端，防止循环导入.
这里不安装全局 subscriber，也不在导入时连接 broker，保持导入轻量、无副作用.
"""

from omniutils.client.rmq.aio import RmqAsyncClient
from omniutils.client.rmq.client import RmqClient
from omniutils.client.rmq.meta import RmqMessage, RmqMeta
from omniutils.client.rmq.reliability import (
    AsyncIdempotentHandler,
    AsyncRetryTopology,
    AsyncSeenStore,
    DuplicateMessageError,
    IdempotentHandler,
    MemorySeenStore,
    RetryTopology,
    SeenStore,
)

__all__ = (
    "AsyncIdempotentHandler",
    "AsyncRetryTopology",
    "AsyncSeenStore",
    "DuplicateMessageError",
    "IdempotentHandler",
    "MemorySeenStore",
    "RetryTopology",
    "RmqAsyncClient",
    "RmqClient",
    "RmqMessage",
    "RmqMeta",
    "SeenStore",
)
