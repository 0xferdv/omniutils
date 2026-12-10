#!/usr/bin/python3

# @Author : 0xfe
# @File   : helpers.py
# @Time   : 2026/12/05

"""SQL 驱动适配的共享工具：错误映射、游标、归还与结果转换.

依赖方向：本模块只依赖 `client.errors` 与标准库，被同步池与异步后端共同引用；
它不感知客户端生命周期，也不持有连接池，因此可以两端复用而不引入循环依赖.
设计取舍：把“驱动异常 → 客户端异常”的归一化集中在这里，上层只需按客户端异常分类；
协程与同步方法统一走 `_await_if_needed()`，让 aiomysql/aiosqlite 等差异不扩散到业务代码.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from omniutils.client.errors import (
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientOperationError,
    ClientTimeoutError,
)

if TYPE_CHECKING:
    from omniutils.client.sql.backends import _AsyncBackend
    from omniutils.client.sql.meta import SqlMeta

_FAILURE_ON = (ClientConnectionError, ClientTimeoutError)

# 归还连接失败发生在 finally 中时没有可用的客户端 logger，这里用模块级 logger 记录.
_LOG = logging.getLogger(__name__)

_MYSQL_CONNECTION_CODES = frozenset({2003, 2006, 2013, 2014, 2055})

_DRIVERS = ("mysql", "sqlite", "postgres")
_SQLITE_JOURNAL_MODES = frozenset({"delete", "truncate", "persist", "memory", "wal", "off"})


def _is_connection_error(err: BaseException) -> bool:
    """判断异常是否属于“连接不可用”，只有这类错误才重试并计入熔断.

    Args:
        err (BaseException): 驱动抛出的异常.

    Returns:
        bool: 连接类错误返回 True.
    """
    if isinstance(err, (ClientConnectionError, ClientTimeoutError)):
        return True
    if isinstance(err, (ConnectionError, TimeoutError)):
        return True
    if isinstance(err, sqlite3.OperationalError):
        text = str(err).lower()
        # "database is locked" 是并发争用而非连接损坏：连接本身仍可用，
        # 归类为连接错误会丢弃健康连接、触发重试并计入熔断.
        return any(word in text for word in ("unable to open", "disk i/o", "timed out"))
    module = type(err).__module__
    if module.startswith(("pymysql", "aiomysql")):
        args = getattr(err, "args", ())
        code = args[0] if args and isinstance(args[0], int) else None
        text = str(err).lower()
        return code in _MYSQL_CONNECTION_CODES or "lost connection" in text or "timed out" in text
    if module.startswith("psycopg"):
        text = str(err).lower()
        name = type(err).__name__
        if name in {"AdminShutdown", "ConnectionFailure", "ConnectionTimeout", "TooManyConnections"}:
            return True
        if name in {"InterfaceError", "OperationalError"}:
            return any(word in text for word in ("connection", "server closed", "timeout", "could not connect"))
        return False
    return False


def _map_error(err: Exception, operation: str) -> ClientError:
    """把驱动异常映射成客户端异常.

    已是 `ClientError` 的异常原样返回.
    超时映射为 `ClientTimeoutError`.
    连接类错误映射为 `ClientConnectionError`.
    其余异常映射为 `ClientOperationError`.

    Args:
        err (Exception): 原始异常.
        operation (str): 操作名，仅用于错误消息.

    Returns:
        ClientError: 映射后的异常.
    """
    if isinstance(err, ClientError):
        return err
    if isinstance(err, (TimeoutError, asyncio.TimeoutError)):
        return ClientTimeoutError(f"SQL {operation} timed out: {err}")
    if getattr(err, "sqlstate", None) == "57014":
        # PostgreSQL 的 statement_timeout 与用户取消都使用 QueryCanceled/SQLSTATE 57014.
        # 配置 read_timeout 时必须保留超时分类，否则调用方无法区分后端超时与 SQL 错误.
        return ClientTimeoutError(f"SQL {operation} timed out: {err}")
    if _is_connection_error(err):
        return ClientConnectionError(f"SQL {operation} connection failed: {err}")
    return ClientOperationError(f"SQL {operation} failed: {type(err).__name__}: {err}")


def _require_sql(sql: Any) -> None:
    """拒绝空串或非字符串 SQL，这属于调用方参数错误，不计为后端失败.

    Args:
        sql (Any): 待执行的 SQL.

    Raises:
        ClientConfigError: 不是非空字符串.
    """
    if not isinstance(sql, str) or not sql.strip():
        raise ClientConfigError("SQL statement must be a non-empty string")


def _cursor_execute(cursor: Any, sql: str, params: Sequence[Any] | Mapping[str, Any] | None) -> None:
    """执行一条 SQL，空参数时不走驱动格式化，避免误解析 SQL 中的 `%`.

    Args:
        cursor (Any): 驱动游标.
        sql (str): 参数化 SQL.
        params (Sequence | Mapping | None): 绑定参数.
    """
    _require_sql(sql)
    if params:
        cursor.execute(sql, params)
    else:
        cursor.execute(sql)


async def _await_if_needed(value: Any) -> Any:
    """驱动方法可能同步返回结果，也可能返回 awaitable，这里统一处理.

    aiomysql 的 `cursor()` 与 `close()` 是同步方法，aiosqlite 的对应方法是协程.
    同一份客户端代码需要同时兼容两种接口.

    Args:
        value (Any): 驱动方法的返回值.

    Returns:
        Any: 若为 awaitable 则返回其 await 结果，否则原样返回.
    """
    if inspect.isawaitable(value):
        return await value
    return value


async def _async_cursor(conn: Any) -> Any:
    """获取异步游标."""
    return await _await_if_needed(conn.cursor())


async def _async_cursor_execute(cursor: Any, sql: str, params: Sequence[Any] | Mapping[str, Any] | None) -> None:
    """异步执行一条 SQL."""
    _require_sql(sql)
    await _await_if_needed(cursor.execute(sql, params) if params else cursor.execute(sql))


async def _async_executemany(cursor: Any, sql: str, rows: Iterable[Sequence[Any]]) -> Any:
    """异步批量执行 SQL."""
    return await _await_if_needed(cursor.executemany(sql, list(rows)))


async def _async_fetch_all(cursor: Any) -> Any:
    """异步读取全部结果行."""
    return await _await_if_needed(cursor.fetchall())


async def _async_fetch_one(cursor: Any) -> Any:
    """异步读取一行."""
    return await _await_if_needed(cursor.fetchone())


async def _async_close(cursor: Any) -> None:
    """异步关闭游标."""
    await _await_if_needed(cursor.close())


async def _close_quiet_async(conn: Any) -> None:
    """异步关闭连接并忽略关闭阶段的 `Exception`."""
    with contextlib.suppress(Exception):  # 关闭失败不影响主流程
        await _await_if_needed(conn.close())


def _consume_task_result(task: asyncio.Task[Any]) -> None:
    """消费被放弃任务的异常，避免出现 “exception was never retrieved” 警告."""
    if task.cancelled():
        return
    with contextlib.suppress(Exception):
        task.exception()


async def _wait_pool_closed(pool: Any) -> None:
    """等待被放弃的连接池完成关闭，关闭异常不影响后续流程."""
    with contextlib.suppress(Exception):
        await pool.wait_closed()


def _close_abandoned_pool(task: asyncio.Task[Any]) -> None:
    """创建连接池的调用被取消后，关闭最终建好的池，避免半成品池泄漏.

    aiomysql 的 `create_pool` 中途被取消时不会自行关闭局部池对象（见
    `aiomysql._create_pool`），因此这里用 `shield` 让创建继续在后台完成，
    完成后再把结果关闭.

    Args:
        task (asyncio.Task[Any]): 仍在后台执行的建池任务.
    """
    if task.cancelled():
        return
    try:
        pool = task.result()
    except BaseException:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
        return
    pool.close()
    try:
        waiter = task.get_loop().create_task(_wait_pool_closed(pool))
    except RuntimeError:  # 事件循环已关闭，资源随循环回收
        return
    waiter.add_done_callback(_consume_task_result)


async def _release_backend(
    backend: _AsyncBackend,
    conn: Any,
    *,
    broken: bool,
    suppress_errors: bool = False,
) -> None:
    """把连接还回池，即使当前任务被取消也要完成归还.

    任务在查询中途被取消时，`finally` 中的 `await release()` 会立刻再次抛出
    `CancelledError`，连接会一直占用池槽位.
    连续取消会耗尽连接池.
    这里用 `shield` 让 `release()` 在后台继续执行，同时把取消信号原样抛给上层.

    归还失败本身也要处理：调用方已经因业务异常进入清理路径时，释放失败不能覆盖
    原始异常，否则排障时只能看到关闭错误；此时记录日志并保留原始异常.
    是否处于异常路径由调用点显式传入，不能用线程级 `sys.exception()` 推断：
    它会把“在某个外层 `except` 中成功完成的查询”也误判为失败路径.

    Args:
        backend (_AsyncBackend): 异步后端.
        conn (Any): 待归还的连接.
        broken (bool): 连接是否应按坏连接处理.
        suppress_errors (bool, optional): 是否用日志替代归还失败的异常.
            仅在已有业务异常或取消正在传播时为 True.

    Raises:
        asyncio.CancelledError: 当前任务被取消.
        Exception: `suppress_errors=False` 时重新抛出归还失败.
    """
    task = asyncio.ensure_future(backend.release(conn, broken=broken))
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        task.add_done_callback(_consume_task_result)
        raise
    except Exception:
        task.add_done_callback(_consume_task_result)
        if not suppress_errors:
            raise
        _LOG.exception("failed to return SQL connection; keeping the original exception")


async def _rollback_backend(backend: _AsyncBackend, conn: Any) -> bool:
    """回滚事务，返回 `False` 表示回滚失败或被取消，连接状态未知、应丢弃.

    被取消时 `shield` 会让回滚在后台继续，但调用方不能把连接还回池.

    Args:
        backend (_AsyncBackend): 异步后端.
        conn (Any): 待回滚的连接.

    Returns:
        bool: 回滚成功返回 `True`，失败或被取消返回 `False`.
    """
    task = asyncio.ensure_future(backend.rollback(conn))
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        task.add_done_callback(_consume_task_result)
        return False
    except Exception:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
        return False
    return True


def _require_unique_columns(columns: Sequence[str]) -> None:
    """拒绝重复字段名，映射结果无法表达同名列，静默保留最后一个等于丢列.

    `SELECT a.id, b.id` 在默认游标下会得到两个同名 `id`；转成字典时只能保留
    一个位置的值（保留先出现还是后出现取决于驱动），调用方拿到的是少了一列的数据.
    这里在转换前一次性拒绝，并提示用别名消歧.

    Args:
        columns (Sequence[str]): `cursor.description` 中的字段名.

    Raises:
        ClientOperationError: 存在重复字段名.
    """
    seen: set[str] = set()
    duplicates: list[str] = []
    for name in columns:
        if name in seen:
            if name not in duplicates:
                duplicates.append(name)
        else:
            seen.add(name)
    if duplicates:
        names = ", ".join(duplicates)
        raise ClientOperationError(
            f"result contains duplicate column names ({names}) that a mapping cannot represent; "
            "alias the columns in the query, e.g. SELECT a.id AS a_id, b.id AS b_id"
        )


def _rows_to_dicts(rows: Sequence[Any], columns: Sequence[str]) -> list[dict[str, Any]]:
    """批量把结果行转成字典，并在转换前检查字段名唯一性.

    重复字段名只检查一次而不是每行检查，避免在大结果集上重复分配集合.

    Args:
        rows (Sequence[Any]): 驱动返回的全部行.
        columns (Sequence[str]): 字段名.

    Returns:
        list[dict[str, Any]]: 行数据列表.

    Raises:
        ClientOperationError: 存在重复字段名.
    """
    _require_unique_columns(columns)
    return [_row_to_dict(row, columns) for row in rows]


def _row_to_dict(row: Any, columns: Sequence[str]) -> dict[str, Any]:
    """把一行结果转成字段名到值的映射.

    调用方必须在进入大批量转换前用 `_require_unique_columns` 检查字段名；
    单行入口（`fetch_one`）也遵守同一约束.

    Args:
        row (Any): 驱动返回的行.
        columns (Sequence[str]): 字段名.

    Returns:
        dict[str, Any]: 行数据.
    """
    if isinstance(row, Mapping):
        return dict(row)
    keys = getattr(row, "keys", None)
    if callable(keys):
        return {key: row[key] for key in keys()}
    return dict(zip(columns, row, strict=False))


def _row_to_tuple(row: Any, columns: Sequence[str]) -> tuple[Any, ...]:
    """把一行结果转成按字段顺序排列的元组.

    `DictCursor` / `dict_row` 返回映射对象，直接 `tuple(row)` 会得到 key 而不是值.
    因此必须按 `columns` 逐个取值.

    Args:
        row (Any): 驱动返回的行.
        columns (Sequence[str]): 字段名，顺序与 SELECT 列一致.

    Returns:
        tuple[Any, ...]: 按列顺序排列的值.
    """
    if isinstance(row, sqlite3.Row):
        # sqlite3.Row 迭代的是值而不是键，`tuple(row)` 完整保留位置语义，同名列也能原样返回.
        return tuple(row)
    if isinstance(row, Mapping):
        # 映射行已经按名字折叠过重复列，再按 `columns` 取值会把同一列重复给出；
        # 调用方要位置语义就必须先消除同名歧义.
        _require_unique_columns(columns)
        return tuple(row[column] for column in columns)
    keys = getattr(row, "keys", None)
    if callable(keys):
        _require_unique_columns(columns)
        return tuple(row[column] for column in columns)
    return tuple(row)


def _close_quiet(conn: Any) -> None:
    """关闭连接并忽略关闭阶段的 `Exception`，避免掩盖原始错误.

    Args:
        conn (Any): 驱动连接.
    """
    with contextlib.suppress(Exception):  # 关闭失败不影响主流程
        conn.close()


def _mysql_ssl_kwargs(meta: SqlMeta) -> dict[str, Any]:
    """构造 PyMySQL / aiomysql 的 SSL 参数，没有配置时返回空字典."""
    config = {}
    if meta.ssl_ca:
        config["ca"] = meta.ssl_ca
    if meta.ssl_cert:
        config["cert"] = meta.ssl_cert
    if meta.ssl_key:
        config["key"] = meta.ssl_key
    return {"ssl": config} if config else {}


def _aiomysql_timeout_kwargs(connect: Any, meta: SqlMeta) -> dict[str, Any]:
    """按 aiomysql 版本能力传读写超时参数.

    aiomysql 0.2 的 `connect()` 接受 `read_timeout` / `write_timeout`，
    0.3 起移除了这两个参数；直接传会让建池以 `TypeError` 失败.
    这里按实际签名过滤，旧版本保留超时能力，新版本退回驱动默认值.

    Args:
        connect (Any): `aiomysql.connect` 可调用对象.
        meta (SqlMeta): 配置.

    Returns:
        dict[str, Any]: 当前驱动版本接受的超时关键字参数.
    """
    try:
        parameters = inspect.signature(connect).parameters
    except (TypeError, ValueError):  # 签名不可读时按新版本处理
        return {}
    kwargs: dict[str, Any] = {}
    if "read_timeout" in parameters:
        kwargs["read_timeout"] = meta.read_timeout
    if "write_timeout" in parameters:
        kwargs["write_timeout"] = meta.read_timeout
    return kwargs


def _pg_ssl_kwargs(meta: SqlMeta) -> dict[str, Any]:
    """构造 psycopg 的证书参数，未配置的项显式传入 `None`."""
    return {
        "sslrootcert": meta.ssl_ca or None,
        "sslcert": meta.ssl_cert or None,
        "sslkey": meta.ssl_key or None,
    }
