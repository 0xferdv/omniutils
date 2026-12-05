#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""HTTP 客户端子包（规范导入路径 `omniutils.client.httpx`）.

内部按职责拆成 helpers / meta / shared / client / aio，以及协议无关的
分页、Webhook 签名与幂等键助手.
本模块导出配置、同步/异步客户端与这些 HTTP 助手，其余实现细节保持私有，
避免调用方绕过注册表或直接依赖错误映射.
依赖方向：`__init__` 依赖各公开模块，底层模块不反向导入本模块；
`httpx` 第三方依赖在首次建池时延迟导入，因此导入本包不需要安装驱动.
关键取舍：公开面保持最小，调用方通过注册表 `init()` / `open()` 管理生命周期；
直接构造实例也受支持，但不会被自动登记.
"""

from omniutils.client.httpx.aio import HttpxAsyncClient
from omniutils.client.httpx.client import HttpxClient
from omniutils.client.httpx.extras import (
    PaginationError,
    idempotency_key_header,
    paginate,
    verify_webhook_signature,
)
from omniutils.client.httpx.meta import HttpxMeta

__all__ = (
    "HttpxAsyncClient",
    "HttpxClient",
    "HttpxMeta",
    "PaginationError",
    "idempotency_key_header",
    "paginate",
    "verify_webhook_signature",
)
