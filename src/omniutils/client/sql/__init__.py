#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""SQL 客户端子包：配置、同步池、异步后端、两端客户端与 PostgreSQL 入口.

规范导入路径是 `omniutils.client.sql`；内部按职责拆成 meta / helpers /
pool / backends / client / aio，便于分层审查与独立修改.

依赖方向：meta ← helpers ← pool/backends ← client/aio，子模块只向内依赖；
本文件只做公开导出，导入期不建立连接、不读取配置，也不触发驱动加载.
设计取舍：公开面保持精简，驱动与池实现留在私有模块，调用方按配置选择入口即可.
"""

from omniutils.client.sql.aio import SqlAsyncClient
from omniutils.client.sql.client import PgSqlAsyncClient, PgSqlClient, PgSqlMeta, SqlClient
from omniutils.client.sql.meta import SqlMeta

__all__ = (
    "PgSqlAsyncClient",
    "PgSqlClient",
    "PgSqlMeta",
    "SqlAsyncClient",
    "SqlClient",
    "SqlMeta",
)
