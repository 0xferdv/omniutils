#!/usr/bin/python3

# @Author : 0xfe
# @File   : pool.py
# @Time   : 2026/12/05

"""同步连接池、同步事务句柄与同步建连/探活.

依赖方向：本模块依赖 `client.errors`、`sql.helpers` 与 `sql.meta`，
被同步客户端引用；异步路径不复用这里实现，避免把线程原语带进事件循环.
设计取舍：池只保存空闲连接，使用中的连接由调用线程独占，锁竞争只发生在借出与归还；
建连与探活都在锁外执行，慢连接不会阻塞其它线程归还或获取连接.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from omniutils.client.errors import ClientConfigError, ClientError, ClientPoolExhaustedError, ClientStateError
from omniutils.client.sql.helpers import (
    _close_quiet,
    _cursor_execute,
    _map_error,
    _mysql_ssl_kwargs,
    _pg_ssl_kwargs,
    _require_sql,
)
from omniutils.client.sql.meta import SqlMeta

if TYPE_CHECKING:
    from omniutils.client.sql.client import SqlClient


def _connect_sync(meta: SqlMeta) -> Any:
    """按配置建立一条同步连接.

    Args:
        meta (SqlMeta): 配置.

    Returns:
        Any: pymysql / psycopg / sqlite3 连接.

    Raises:
        ClientConfigError: 缺少对应驱动.
    """
    if meta.driver == "mysql":
        try:
            import pymysql
            from pymysql.cursors import DictCursor
        except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
            raise ClientConfigError("SqlClient(driver='mysql') requires pymysql; install pymysql") from err
        kwargs: dict[str, Any] = {
            "host": meta.host,
            "port": meta.port,
            "user": meta.user,
            "password": meta.password,
            "database": meta.database,
            "charset": meta.charset,
            "connect_timeout": max(1, round(meta.connect_timeout)),
            "read_timeout": max(1, round(meta.read_timeout)),
            "write_timeout": max(1, round(meta.read_timeout)),
            "autocommit": True,
            "cursorclass": DictCursor,
        }
        kwargs.update(_mysql_ssl_kwargs(meta))
        return pymysql.connect(**kwargs)
    if meta.driver == "postgres":
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
            raise ClientConfigError("SqlClient(driver='postgres') requires psycopg; install psycopg") from err
        # psycopg 没有客户端 read_timeout.
        # 使用服务端 statement_timeout 表达同一约束.
        return psycopg.connect(
            host=meta.host,
            port=meta.port,
            user=meta.user,
            password=meta.password,
            dbname=meta.database,
            connect_timeout=max(1, round(meta.connect_timeout)),
            sslmode=getattr(meta, "ssl_mode", "prefer"),
            options=f"-c statement_timeout={max(1, round(meta.read_timeout * 1000))}",
            autocommit=True,
            row_factory=dict_row,
            **_pg_ssl_kwargs(meta),
        )
    conn = sqlite3.connect(
        meta.database,
        timeout=meta.connect_timeout,
        isolation_level=None,
        check_same_thread=False,
        uri=meta.database.startswith("file:"),
    )
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.execute(f"PRAGMA busy_timeout={max(1, int(meta.read_timeout * 1000))}")
        cursor.close()
        if meta.sqlite_journal_mode:
            cursor = conn.execute(f"PRAGMA journal_mode={meta.sqlite_journal_mode}")
            cursor.fetchone()
            cursor.close()
    except BaseException:
        # 连接已经打开但还没交给连接池：初始化失败必须在这里关闭，而不是等 GC.
        _close_quiet(conn)
        raise
    return conn


def _alive_sync(meta: SqlMeta, conn: Any) -> bool:
    """探测一条空闲连接是否还能使用.

    Args:
        meta (SqlMeta): 配置.
        conn (Any): 驱动连接.

    Returns:
        bool: 可用返回 True.
    """
    try:
        if meta.driver == "mysql":
            conn.ping(reconnect=False)
        elif meta.driver == "postgres":
            cursor = conn.execute("SELECT 1")
            try:
                cursor.fetchone()
            finally:
                cursor.close()
        else:
            cursor = conn.execute("SELECT 1")
            try:
                cursor.fetchone()
            finally:
                cursor.close()
        return True
    except Exception:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
        return False


def _alive_or_skip(meta: SqlMeta, conn: Any) -> bool:
    """按配置决定借出连接时是否探活；关闭探活时直接视为可用.

    Args:
        meta (SqlMeta): 配置.
        conn (Any): 驱动连接.

    Returns:
        bool: 可借出返回 True.
    """
    if not meta.probe_on_checkout:
        return True
    return _alive_sync(meta, conn)


class _SyncPool:
    """线程安全的同步连接池.

    池内只保存空闲连接，使用中的连接由调用线程独占，归还时才放回列表.
    等待与关闭通过条件变量协调：`close()` 会唤醒全部等待者，
    使其立即观察到关闭状态，而不是等满 `pool_timeout`.
    """

    def __init__(
        self,
        factory: Any,
        *,
        alive: Any,
        min_size: int,
        max_size: int,
        acquire_timeout: float,
        logger: Any,
    ) -> None:
        self._factory = factory
        self._alive = alive
        self._max_size = max_size
        self._acquire_timeout = acquire_timeout
        self._logger = logger
        # 条件变量自带锁；空闲连接用列表保存，后进先出（复用最近使用过的连接）.
        self._condition = threading.Condition()
        self._idle: list[Any] = []
        self._created = 0
        self._closed = False
        created = []
        try:
            for _ in range(min_size):
                conn = factory()
                created.append(conn)
                self._idle.append(conn)
                self._created += 1
        except BaseException:
            self._idle.clear()
            self._created = 0
            for conn in created:
                _close_quiet(conn)
            raise

    @property
    def size(self) -> int:
        """当前打开的连接总数.

        Returns:
            int: 空闲与使用中的连接数之和.
        """
        with self._condition:
            return self._created

    def acquire(self) -> Any:
        """获取一条连接.

        Returns:
            Any: 驱动连接.

        Raises:
            ClientStateError: 池已关闭.
            ClientPoolExhaustedError: 等待空闲连接超时.

        Note:
            调用线程在借出连接后、返回前被 `KeyboardInterrupt` 等异常打断时，会丢弃连接并
            扣减打开连接计数，避免池槽位永久泄漏.
            探活在锁外执行，避免慢连接阻塞其它线程归还或获取连接.
        """
        deadline = time.monotonic() + self._acquire_timeout

        def take() -> tuple[Any, bool | None]:
            """取出空闲连接或预留新槽位；`(None, None)` 表示等到唤醒后重试."""
            with self._condition:
                if self._closed:
                    raise ClientStateError("SQL connection pool is closed")
                if self._idle:
                    return self._idle.pop(), False
                if self._created < self._max_size:
                    self._created += 1
                    return None, True
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ClientPoolExhaustedError(
                        f"timed out after {self._acquire_timeout:g}s waiting for a SQL connection"
                    )
                self._condition.wait(remaining)
                return None, None

        conn: Any = None
        try:
            while True:
                conn, create = take()
                if create is None:
                    continue
                if create:
                    # _create 内部负责归还预留槽位，这里不能重复扣减.
                    return self._create()
                try:
                    alive = self._alive(conn)
                except BaseException:
                    self._discard(conn)
                    conn = None
                    raise
                if alive:
                    result = conn
                    conn = None
                    return result
                self._discard(conn)
                conn = None
        except BaseException:
            # 连接已离开空闲列表但尚未交给调用方：必须在此关闭并扣减计数.
            if conn is not None:
                self._discard(conn)
            raise

    def _create(self) -> Any:
        """在已预留槽位的前提下新建连接；失败或被关闭时归还槽位."""
        try:
            conn = self._factory()
        except BaseException:
            self._release_slot()
            raise
        with self._condition:
            closed = self._closed
        if closed:
            self._discard(conn)
            raise ClientStateError("SQL connection pool is closed") from None
        return conn

    def release(self, conn: Any, *, broken: bool = False) -> None:
        """归还连接，坏连接直接关闭并唤醒等待者.

        Args:
            conn (Any): 驱动连接.
            broken (bool, optional): 连接是否已不可用.
        """
        with self._condition:
            if self._closed or broken:
                self._created -= 1
                close = True
            else:
                self._idle.append(conn)
                close = False
            self._condition.notify()
        if close:
            _close_quiet(conn)

    def close(self) -> None:
        """关闭池内所有空闲连接并唤醒等待者；使用中的连接在归还时关闭."""
        with self._condition:
            if self._closed:
                return
            self._closed = True
            idle, self._idle = self._idle, []
            self._created -= len(idle)
            self._condition.notify_all()
        for conn in idle:
            _close_quiet(conn)

    def _discard(self, conn: Any) -> None:
        """关闭连接并扣减打开连接计数."""
        self._release_slot()
        _close_quiet(conn)

    def _release_slot(self) -> None:
        """扣减打开连接计数并唤醒一个等待槽位的线程."""
        with self._condition:
            self._created -= 1
            self._condition.notify()


class _SyncTransaction:
    """同步事务句柄，所有语句都走同一个连接.

    Note:
        事务句柄不是线程安全的，同一个句柄同一时刻只能由一个线程使用.
        并发写需要各自开启事务.
        当前线程已有未结束事务时，`client.transaction()` 会报错.

    设计逻辑：句柄只保存客户端与连接引用，不复制缓冲或结果；
    语句失败后是否回滚由事务上下文决定，因此句柄不会自行结束事务.
    """

    def __init__(self, client: SqlClient, conn: Any) -> None:
        """绑定客户端与事务连接.

        Args:
            client (SqlClient): 所属客户端，用于复用查询实现.
            conn (Any): 已开启事务的驱动连接.

        设计逻辑：连接由事务上下文创建并独占，句柄只借用引用；
        事务结束后上下文会把 `_conn` 置为 None，使后续调用快速失败.
        """
        self._client = client
        self._conn = conn

    def execute(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = ()) -> int:
        """执行一条写语句.

        Args:
            sql (str): 参数化 SQL，空串会抛 `ClientConfigError`.
            params (Sequence | Mapping | None, optional): 绑定参数，默认空元组.
                应使用驱动占位符传值，不要把外部输入拼进 SQL 文本.

        Returns:
            int: 受影响行数.

        Raises:
            ClientError: SQL 执行失败，或事务已结束.

        设计逻辑：语句复用事务连接，不自行提交；
        是否提交由 `client.transaction()` 在正常退出时统一决定，异常退出则回滚.
        """
        conn = self._require_conn()
        try:
            cursor = conn.cursor()
            try:
                _cursor_execute(cursor, sql, params)
                return int(cursor.rowcount)
            finally:
                cursor.close()
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction execute") from err

    def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> int:
        """批量执行写语句.

        Args:
            sql (str): 参数化 SQL，空串会抛 `ClientConfigError`.
            rows (Iterable[Sequence[Any]]): 参数行，执行前会整体读入列表.

        Returns:
            int: 受影响行数.

        Raises:
            ClientError: SQL 执行失败，或事务已结束.

        设计逻辑：批量语句与单条语句共用事务连接，不在批内提交；
        行先物化，既兼容对生成器支持不一致的驱动，也避免中途迭代失败留下半批结果.
        """
        _require_sql(sql)
        conn = self._require_conn()
        try:
            cursor = conn.cursor()
            try:
                cursor.executemany(sql, list(rows))
                return int(cursor.rowcount)
            finally:
                cursor.close()
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction executemany") from err

    def fetch_all(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        as_dict: bool = True,
    ) -> list[Any]:
        """查询多行.

        Args:
            sql (str): 参数化 SQL.
            params (Sequence | Mapping | None, optional): 绑定参数，默认空元组.
            as_dict (bool, optional): True 返回字段名映射，False 返回元组，默认 True.

        Returns:
            list[Any]: 结果行，空结果返回空列表.

        Raises:
            ClientError: 查询失败，或事务已结束.

        设计逻辑：查询复用事务连接，因此能看到事务内尚未提交的写入；
        查询失败不会自动结束事务，是否继续或回滚由调用方决定.
        """
        try:
            return self._client._fetch_all_on(self._require_conn(), sql, params, as_dict=as_dict)
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction fetch_all") from err

    def fetch_one(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        as_dict: bool = True,
    ) -> Any:
        """查询一行.

        Args:
            sql (str): 参数化 SQL.
            params (Sequence | Mapping | None, optional): 绑定参数，默认空元组.
            as_dict (bool, optional): True 返回字段名映射，False 返回元组，默认 True.

        Returns:
            Any: 结果行；没有结果返回 None.

        Raises:
            ClientError: 查询失败，或事务已结束.

        设计逻辑：查询复用事务连接，能读到事务内的未提交数据；
        `None` 同时表示“无结果”和“结果为 NULL”，调用方需要时自行用单值接口区分.
        """
        try:
            return self._client._fetch_one_on(self._require_conn(), sql, params, as_dict=as_dict)
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction fetch_one") from err

    def fetch_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        default: Any = None,
    ) -> Any:
        """查询单值.

        Args:
            sql (str): 参数化 SQL.
            params (Sequence | Mapping | None, optional): 绑定参数，默认空元组.
            default (Any, optional): 没有结果时的返回值，默认 None.

        Returns:
            Any: 第一行第一列的值，没有结果时返回 `default`.

        Raises:
            ClientError: 查询失败，或事务已结束.

        设计逻辑：只取第一行第一列，适合事务内做计数或存在性判断；
        映射型游标按列名取第一个字段，避免把键当成值返回.
        """
        try:
            return self._client._fetch_value_on(self._require_conn(), sql, params, default)
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction fetch_value") from err

    def _require_conn(self) -> Any:
        """返回活动连接，事务结束后调用会抛出 `ClientStateError`."""
        if self._conn is None:
            raise ClientStateError("transaction has ended; the transaction handle is no longer usable")
        return self._conn
