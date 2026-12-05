"""SQL 连接池的白盒测试辅助.

这些对象是 `omniutils.client.sql` 的实现细节，只供测试直接驱动
槽位、取消与关闭路径；生产代码不要导入，也不承诺稳定性.
"""

from __future__ import annotations

from omniutils.client.sql.backends import _AiomysqlBackend, _QueueAsyncBackend
from omniutils.client.sql.helpers import _aiomysql_timeout_kwargs, _map_error, _release_backend
from omniutils.client.sql.pool import _alive_or_skip, _connect_sync, _SyncPool

__all__ = (
    "_AiomysqlBackend",
    "_QueueAsyncBackend",
    "_SyncPool",
    "_aiomysql_timeout_kwargs",
    "_alive_or_skip",
    "_connect_sync",
    "_map_error",
    "_release_backend",
)
