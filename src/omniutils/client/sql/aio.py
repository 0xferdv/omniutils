#!/usr/bin/python3

# @Author : 0xfe
# @File   : aio.py
# @Time   : 2026/12/05

"""异步 SQL 客户端与异步事务句柄.

依赖方向：本模块依赖 `backends`、`helpers`、`resilience` 与重试执行器，
被 `sql.client` 的 Postgres 异步入口复用；它不直接导入任何数据库驱动.
设计取舍：客户端绑定首个事件循环，拒绝跨循环与跨进程复用；
连接归还与回滚使用 `shield`，保证任务被取消时资源仍能释放，避免池槽位泄漏.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import Any, Self, cast

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientPoolExhaustedError,
    ClientStateError,
    ClientTimeoutError,
)
from omniutils.client.registry import AsyncClientRegistry
from omniutils.client.resilience import CircuitBreaker
from omniutils.client.retry_runner import run_async
from omniutils.client.sql.backends import _AsyncBackend, _create_async_backend
from omniutils.client.sql.helpers import (
    _FAILURE_ON,
    _async_close,
    _async_cursor,
    _async_cursor_execute,
    _async_executemany,
    _async_fetch_all,
    _async_fetch_one,
    _consume_task_result,
    _map_error,
    _release_backend,
    _require_sql,
    _require_unique_columns,
    _rollback_backend,
    _row_to_dict,
    _row_to_tuple,
    _rows_to_dicts,
)
from omniutils.client.sql.meta import SqlMeta


class _AsyncTransaction:
    """异步事务句柄，所有语句都走同一个连接.

    Note:
        事务句柄不是任务安全的，同一个句柄不能在多个任务中并发使用.
        并发使用会让语句在同一个连接上交错执行.
        并发场景需要各自开启事务.
        当前任务已有未结束事务时，`ContextVar` 会阻止嵌套开启.

    设计逻辑：句柄只保存客户端与连接引用，不缓存结果；
    是否回滚由 `client.transaction()` 统一决定，句柄不自行提交或结束事务.
    """

    def __init__(self, client: SqlAsyncClient, conn: Any) -> None:
        """绑定客户端与事务连接.

        Args:
            client (SqlAsyncClient): 所属客户端，用于复用查询实现.
            conn (Any): 已开启事务的驱动连接.

        设计逻辑：连接由事务上下文创建并独占，句柄只借用引用；
        事务结束后上下文会把 `_conn` 置为 None，使后续调用快速失败.
        """
        self._client = client
        self._conn = conn
        self._active = False

    async def execute(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = ()) -> int:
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
            cursor = await _async_cursor(conn)
            try:
                await _async_cursor_execute(cursor, sql, params)
                count = cursor.rowcount
            finally:
                await _async_close(cursor)
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction execute") from err
        return int(count)

    async def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> int:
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
            cursor = await _async_cursor(conn)
            try:
                await _async_executemany(cursor, sql, rows)
                count = cursor.rowcount
            finally:
                await _async_close(cursor)
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction executemany") from err
        return int(count)

    async def fetch_all(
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
            return await self._client._fetch_all_on(self._require_conn(), sql, params, as_dict=as_dict)
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction fetch_all") from err

    async def fetch_one(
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
            return await self._client._fetch_one_on(self._require_conn(), sql, params, as_dict=as_dict)
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction fetch_one") from err

    async def fetch_value(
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
            return await self._client._fetch_value_on(self._require_conn(), sql, params, default)
        except ClientError:
            raise
        except Exception as err:
            raise _map_error(err, "transaction fetch_value") from err

    def _require_conn(self) -> Any:
        """返回活动连接，事务结束后调用会抛出 `ClientStateError`."""
        if self._conn is None:
            raise ClientStateError("transaction has ended; the transaction handle is no longer usable")
        return self._conn


class SqlAsyncClient(AsyncClientRegistry):
    """异步 SQL 客户端，绑定首次使用时的事件循环.

    设计逻辑：客户端只持有配置、熔断器、后端与 `ContextVar`；
    事务状态放在 `ContextVar` 中而不是任务属性，能随任务上下文传播并阻止同任务嵌套.
    """

    def __init__(self, meta: SqlMeta, *, logger: Any = None, backend: _AsyncBackend | None = None) -> None:
        """初始化客户端，此时不建立连接.

        Args:
            meta (SqlMeta): 连接与策略配置.
            logger (Any, optional): 注入的 logger，不传则按类名创建.
            backend (_AsyncBackend, optional): 已构造的异步后端，仅测试时注入.

        Raises:
            ClientConfigError: `meta` 不是 `SqlMeta`.

        设计逻辑：构造时不调用 `get_running_loop()`，允许在同步启动代码中先创建实例；
        循环与进程绑定推迟到 `_ensure_loop()`，以便给出明确的生命周期错误.
        """
        if not isinstance(meta, SqlMeta):
            raise ClientConfigError(f"SqlAsyncClient requires SqlMeta; got {type(meta).__name__}")
        self._meta = meta
        self._logger = logger or logging.getLogger(f"{__name__}.{type(self).__name__}")
        self._breaker = CircuitBreaker(meta.circuit, name=type(self).__name__, logger=self._logger)
        self._lock = asyncio.Lock()
        self._backend = backend
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pid: int | None = None
        self._tx: ContextVar[_AsyncTransaction | None] = ContextVar(f"sql_tx_{id(self)}", default=None)
        self._started = False

    @property
    def meta(self) -> SqlMeta:
        """构造时的配置对象.

        Returns:
            SqlMeta: 配置，不可变.

        设计逻辑：返回不可变配置，读取不会触发建池；
        同步与异步客户端可以共享同一配置对象，便于统一日志与运维.
        """
        return self._meta

    @property
    def started(self) -> bool:
        """连接池是否已建立.

        Returns:
            bool: 已建立、未关闭、未在关闭流程且进程一致时为 True.

        设计逻辑：同时检查已启动、未关闭与进程一致性；
        跨进程继承的后端不应被健康检查误报为可用.
        """
        return (
            self._started
            and not self._closed
            and self._close_task is None
            and (self._pid is None or self._pid == os.getpid())
        )

    @property
    def bound_loop(self) -> asyncio.AbstractEventLoop | None:
        """客户端绑定的事件循环，尚未启动时为 None.

        Returns:
            asyncio.AbstractEventLoop | None: 绑定的事件循环.

        设计逻辑：暴露绑定值便于诊断，但不提供修改入口；
        循环在首次使用时才确定，构造函数因此可以在同步启动代码中调用.
        """
        return self._loop

    async def start(self) -> Self:
        """建立异步连接池，幂等.

        Returns:
            Self: 自身.

        Raises:
            ClientStateError: 客户端正在关闭或已关闭，或跨事件循环复用.
            ClientConfigError: 缺少对应数据库驱动.

        设计逻辑：委托 `_ensure_backend()`，在锁内完成一次建池；
        重复调用直接复用已有后端，便于在应用启动钩子里无条件 await.
        """
        await self._ensure_backend()
        return self

    @property
    def closed(self) -> bool:
        """客户端是否已关闭.

        Returns:
            bool: 关闭完成为 True；仅进入关闭流程时使用 `closing` 判断.
        """
        return self._closed

    @property
    def closing(self) -> bool:
        """客户端是否正在关闭或关闭失败后等待重试.

        Returns:
            bool: 已进入关闭流程且尚未完成时为 True.
        """
        return self._close_task is not None and not self._closed

    @property
    def breaker(self) -> CircuitBreaker:
        """当前熔断器，用于观测.

        Returns:
            CircuitBreaker: 熔断器实例.

        设计逻辑：暴露熔断器以便接入指标与健康检查；
        客户端不提供替换入口，状态仍由实际调用结果驱动.
        """
        return self._breaker

    def _ensure_loop(self) -> None:
        """记录首次调用时的事件循环与进程，并拒绝跨循环或跨进程复用.

        Raises:
            ClientStateError: 当前事件循环或进程与绑定值不一致.
        """
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
            self._pid = os.getpid()
            return
        if loop is not self._loop or os.getpid() != self._pid:
            raise ClientStateError("SqlAsyncClient cannot be reused across event loops or processes")

    async def _ensure_backend(self) -> _AsyncBackend:
        """获取异步后端，首次创建在锁内完成.

        Raises:
            ClientStateError: 客户端正在关闭或已关闭，或跨事件循环、跨进程复用.
            ClientError: 后端创建失败.
        """
        self._ensure_loop()
        if self._closed or self._close_task is not None:
            raise ClientStateError(f"{type(self).__name__} is closing or closed")
        backend = self._backend
        if backend is not None:
            # 注入或已建好的后端同样要标记 `_started`，否则健康检查会报告未启动.
            self._started = True
            return backend
        async with self._lock:
            if self._closed or self._close_task is not None:
                raise ClientStateError(f"{type(self).__name__} is closing or closed")
            if self._backend is None:
                try:
                    self._backend = await _create_async_backend(self._meta, logger=self._logger)
                except ClientError:
                    raise
                except Exception as err:
                    raise _map_error(err, "create pool") from err
            self._started = True
            return self._backend

    def _no_transaction(self) -> None:
        """确认当前任务没有活动事务，存在时抛出 `ClientStateError`."""
        tx = self._tx.get()
        if tx is not None and tx._active:
            raise ClientStateError("a transaction is active; use tx.execute()/tx.fetch_all() from transaction()")
        if tx is not None:
            # 子任务会复制事务开始时的 ContextVar；父任务结束后该副本仍可能存活.
            # 已结束句柄不能继续阻塞子任务，清除过期状态即可恢复普通客户端调用.
            self._tx.set(None)

    def _attempts(self) -> int:
        """返回重试策略配置的尝试次数."""
        return self._meta.retry.attempts

    async def _acquire_with_retry(self, operation: str) -> tuple[_AsyncBackend, Any]:
        """获取连接，按重试策略只对连接与超时类错误重试.

        Args:
            operation (str): 操作名，用于日志与错误消息.

        Returns:
            tuple[_AsyncBackend, Any]: （异步后端，驱动连接）.
            建池也放在重试范围内，使首次建池的瞬时连接失败与取连接使用同一份策略.

        Raises:
            ClientError: 获取连接失败且不再重试.
        """

        async def acquire() -> tuple[_AsyncBackend, Any]:
            backend = await self._ensure_backend()
            try:
                return backend, await backend.acquire()
            except ClientError:
                raise
            except Exception as err:
                raise _map_error(err, f"acquire connection ({operation})") from err

        attempts = self._meta.retry.attempts
        return await run_async(
            acquire,
            attempts=attempts,
            policy=self._meta.retry,
            logger=self._logger,
            operation=f"SQL {operation} acquire connection",
            retry_on=_FAILURE_ON,
            on_retry=lambda attempt, err, duration: self._emit(
                f"acquire connection ({operation})",
                "retry",
                attempt=attempt,
                duration=duration,
                error=type(err).__name__,
            ),
        )

    async def _run_read(self, operation: str, func: Any) -> Any:
        """执行异步读操作并记录观测事件，异常原样向上抛出.

        Args:
            operation (str): 操作名，用于日志与错误消息.
            func (Any): 接收连接的异步读操作.

        Returns:
            Any: `func` 的返回值.
        """
        async with self._aobserved(operation):
            return await self._run_read_inner(operation, func)

    async def _run_read_inner(self, operation: str, func: Any) -> Any:
        """在熔断器与重试策略内执行异步读操作.

        建池也纳入 attempt 范围，使建池失败计入熔断.
        每次尝试独占一条连接，连接状态未知时通过 `_release_backend` 归还.
        """

        async def attempt() -> Any:
            # 建池也纳入 attempt 与熔断范围：数据库不可用时建池失败同样计入熔断.
            backend = await self._ensure_backend()
            try:
                conn = await backend.acquire()
            except ClientError:
                raise
            except Exception as err:
                raise _map_error(err, f"acquire connection ({operation})") from err
            broken = False
            failed = False
            try:
                return await func(conn)
            except Exception as err:
                failed = True
                mapped = _map_error(err, operation)
                broken = isinstance(mapped, ClientConnectionError)
                raise mapped from err
            except BaseException:
                # 取消时连接状态未知.
                # 仍通过 `shield` 归还，但按坏连接丢弃.
                failed = True
                broken = True
                raise
            finally:
                await _release_backend(backend, conn, broken=broken, suppress_errors=failed)

        async with self._breaker.async_guard(failure_on=_FAILURE_ON):
            return await run_async(
                attempt,
                attempts=self._attempts(),
                policy=self._meta.retry,
                logger=self._logger,
                operation=f"SQL {operation}",
                retry_on=_FAILURE_ON,
                on_retry=lambda attempt, err, duration: self._emit(
                    operation, "retry", attempt=attempt, duration=duration, error=type(err).__name__
                ),
            )

    async def _run_write(self, operation: str, func: Any) -> Any:
        """执行异步写操作并记录观测事件，异常原样向上抛出.

        Args:
            operation (str): 操作名，用于日志与错误消息.
            func (Any): 接收连接的异步写操作.

        Returns:
            Any: `func` 的返回值.
        """
        async with self._aobserved(operation):
            return await self._run_write_inner(operation, func)

    async def _run_write_inner(self, operation: str, func: Any) -> Any:
        """在熔断器保护下执行异步写操作.

        连接获取由重试策略控制，连接状态未知时通过 `_release_backend` 归还.
        """
        async with self._breaker.async_guard(failure_on=_FAILURE_ON):
            backend, conn = await self._acquire_with_retry(operation)
            broken = False
            failed = False
            try:
                return await func(conn)
            except Exception as err:
                failed = True
                mapped = _map_error(err, operation)
                broken = isinstance(mapped, ClientConnectionError)
                raise mapped from err
            except BaseException:
                # 取消时连接状态未知.
                # 仍通过 `shield` 归还，但按坏连接丢弃.
                failed = True
                broken = True
                raise
            finally:
                await _release_backend(backend, conn, broken=broken, suppress_errors=failed)

    async def _fetch_all_on(
        self,
        conn: Any,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None,
        *,
        as_dict: bool,
    ) -> list[Any]:
        cursor = await _async_cursor(conn)
        try:
            await _async_cursor_execute(cursor, sql, params)
            rows = await _async_fetch_all(cursor)
            columns = [item[0] for item in (cursor.description or ())]
        finally:
            await _async_close(cursor)
        if as_dict:
            return _rows_to_dicts(rows, columns)
        return [_row_to_tuple(row, columns) for row in rows]

    async def _fetch_one_on(
        self,
        conn: Any,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None,
        *,
        as_dict: bool,
    ) -> Any:
        cursor = await _async_cursor(conn)
        try:
            await _async_cursor_execute(cursor, sql, params)
            row = await _async_fetch_one(cursor)
            columns = [item[0] for item in (cursor.description or ())]
        finally:
            await _async_close(cursor)
        if as_dict:
            # 字段名歧义属于查询形状问题：即使没有行也要拒绝，避免同一个查询
            # 因为数据是否存在而在 fetch_all / fetch_one 之间表现不一致.
            _require_unique_columns(columns)
        if row is None:
            return None
        return _row_to_dict(row, columns) if as_dict else _row_to_tuple(row, columns)

    async def _fetch_value_on(
        self,
        conn: Any,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None,
        default: Any,
    ) -> Any:
        cursor = await _async_cursor(conn)
        try:
            await _async_cursor_execute(cursor, sql, params)
            row = await _async_fetch_one(cursor)
            columns = [item[0] for item in (cursor.description or ())]
        finally:
            await _async_close(cursor)
        if row is None:
            return default
        if isinstance(row, Mapping):
            if columns:
                # 映射行按名字取值，同名列只能拿到被折叠后的最后一个值；拒绝歧义.
                _require_unique_columns(columns)
                return row.get(columns[0], default)
            return next(iter(row.values()), default)
        return row[0]

    async def execute(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = ()) -> int:
        """执行一条写语句并提交.

        Args:
            sql (str): 参数化 SQL，空串会抛 `ClientConfigError`.
            params (Sequence | Mapping | None, optional): 绑定参数，默认空元组.
                空参数时不走驱动格式化，避免 SQL 中的 `%` 被误解析.
                有参数时必须使用驱动占位符（MySQL/Postgres 为 `%s`）传值.

        Returns:
            int: 受影响行数.

        Raises:
            ClientError: 连接失败、SQL 失败或熔断器打开.

        设计逻辑：写操作执行后立即提交，重试只覆盖连接获取阶段；
        已执行的语句不会重放，因此异步写同样不承诺幂等性.
        """
        self._no_transaction()

        async def run(conn: Any) -> int:
            cursor = await _async_cursor(conn)
            try:
                await _async_cursor_execute(cursor, sql, params)
                count = cursor.rowcount
            finally:
                await _async_close(cursor)
            await conn.commit()
            return int(count)

        return int(await self._run_write("execute", run))

    async def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> int:
        """批量执行写语句并提交.

        Args:
            sql (str): 参数化 SQL.
            rows (Iterable[Sequence[Any]]): 参数行.

        Returns:
            int: 受影响行数.

        Raises:
            ClientError: 连接失败、SQL 失败或熔断器打开.

        Note:
            行会先整体读入列表再执行：重试需要重新迭代同一批数据，且部分驱动对生成器支持不一致.
            内存占用与行数成正比，超大批量请分批调用.

        设计逻辑：批量写与单条写一样只重试连接获取，不重放已提交批次；
        空批次直接返回 0，避免无意义地占用连接与触发熔断计数.
        """
        self._no_transaction()
        _require_sql(sql)
        batch = list(rows)
        if not batch:
            return 0

        async def run(conn: Any) -> int:
            cursor = await _async_cursor(conn)
            try:
                await _async_executemany(cursor, sql, batch)
                count = cursor.rowcount
            finally:
                await _async_close(cursor)
            await conn.commit()
            return int(count)

        return int(await self._run_write("executemany", run))

    async def fetch_all(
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
            ClientError: 连接失败、SQL 失败或熔断器打开.

        设计逻辑：读操作无副作用，整个“取连接 + 查询”作为一个 attempt 重试；
        任务被取消时连接状态未知，归还会在后台完成并按坏连接丢弃.
        """
        self._no_transaction()
        return cast(
            "list[Any]",
            await self._run_read("fetch_all", lambda conn: self._fetch_all_on(conn, sql, params, as_dict=as_dict)),
        )

    async def fetch_one(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        as_dict: bool = True,
    ) -> Any:
        """查询一行，没有结果返回 None.

        Args:
            sql (str): 参数化 SQL.
            params (Sequence | Mapping | None, optional): 绑定参数，默认空元组.
            as_dict (bool, optional): True 返回字段名映射，False 返回元组，默认 True.

        Returns:
            Any: 结果行或 None.

        Raises:
            ClientError: 连接失败、SQL 失败或熔断器打开.

        设计逻辑：读操作可安全重试，查询失败会按策略重新取连接执行；
        无结果返回 None，与“查到 NULL 值”共用同一类型，调用方需自行区分.
        """
        self._no_transaction()
        return await self._run_read("fetch_one", lambda conn: self._fetch_one_on(conn, sql, params, as_dict=as_dict))

    async def fetch_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        default: Any = None,
    ) -> Any:
        """查询单值，没有结果返回 `default`.

        Args:
            sql (str): 参数化 SQL.
            params (Sequence | Mapping | None, optional): 绑定参数，默认空元组.
            default (Any, optional): 没有结果时的返回值，默认 None.

        Returns:
            Any: 第一行第一列的值.

        Raises:
            ClientError: 连接失败、SQL 失败或熔断器打开.

        设计逻辑：只取第一行第一列，适合 COUNT / EXISTS 这类单值查询；
        映射型游标按 `columns` 取第一个字段，避免 `tuple(row)` 拿到键而不是值.
        """
        self._no_transaction()
        return await self._run_read("fetch_value", lambda conn: self._fetch_value_on(conn, sql, params, default))

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[_AsyncTransaction]:
        """开启事务，正常退出时提交，异常退出时回滚.

        Yields:
            _AsyncTransaction: 事务句柄.
                同一任务内不能同时调用 `client.execute()` 等非事务方法.
                这些方法会抛出 `ClientStateError`.

        Raises:
            ClientError: 事务开始或提交失败.

        设计逻辑：连接在进入时独占，事务体不会自动重试，避免重复执行写操作；
        取消时回滚通过 `shield` 在后台完成，连接状态未知则按坏连接丢弃.
        """
        async with self._aobserved("transaction"), self._transaction() as tx:
            yield tx

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[_AsyncTransaction]:
        """异步事务实现，观测包装在 `transaction()` 中."""
        self._no_transaction()
        ticket = self._breaker.before_call()
        backend = None
        conn = None
        tx = _AsyncTransaction(self, None)
        broken = False
        rollback_failed = False
        failed = False
        committing = False
        token = self._tx.set(tx)
        try:
            backend, conn = await self._acquire_with_retry("transaction")
            # 复用同一个 tx 对象.
            # ContextVar 中已经保存引用，换成新对象会让 `_no_transaction()` 与
            # `tx.execute()` 看到两个不同句柄.
            tx._conn = conn
            tx._active = True
            try:
                await backend.begin(conn)
            except Exception as err:
                raise _map_error(err, "transaction begin") from err
            yield tx
            committing = True
            try:
                await backend.commit(conn)
            except Exception as err:
                raise _map_error(err, "transaction commit") from err
        except BaseException as err:
            failed = True
            if committing:
                # 提交结果未知（可能已提交，也可能只提交了一部分），连接不能复用.
                broken = True
            if conn is not None and backend is not None:
                rollback_failed = not await _rollback_backend(backend, conn)
                if rollback_failed:
                    broken = True
            if rollback_failed:
                # 回滚失败说明后端状态异常，不能从事务体的业务异常推断熔断成功.
                self._breaker.record_failure(ticket)
            elif isinstance(err, (ClientConfigError, ClientStateError, ClientCircuitOpenError)):
                # 调用方参数或状态错误不是后端健康信号，释放半开探测名额，但不改变失败计数.
                self._breaker.record_abandoned(ticket)
            elif isinstance(err, ClientPoolExhaustedError):
                # 本地连接池排队超时不是后端故障；它同时是 ClientTimeoutError 子类，
                # 必须排在下面的通用分支之前，否则健康数据库会被本地排队压力熔断.
                self._breaker.record_abandoned(ticket)
            elif isinstance(err, Exception):
                if isinstance(_map_error(err, "transaction"), (ClientConnectionError, ClientTimeoutError)):
                    broken = True
                    self._breaker.record_failure(ticket)
                else:
                    self._breaker.record_success(ticket)
            else:
                # 取消或退出：只释放半开探测名额，避免熔断器永久停留在半开状态.
                self._breaker.record_abandoned(ticket)
            raise
        else:
            self._breaker.record_success(ticket)
        finally:
            tx._active = False
            self._tx.reset(token)
            tx._conn = None
            if conn is not None and backend is not None:
                await _release_backend(backend, conn, broken=broken, suppress_errors=failed)

    async def ping(self) -> bool:
        """检查数据库是否可用.

        Returns:
            bool: 能执行 `SELECT 1` 并返回 1 时为 True，其它情况为 False.

        设计逻辑：复用正常读路径，因此会受重试、熔断与池容量影响；
        健康检查失败返回 False，便于直接接入异步探针.
        """
        try:
            return bool(await self.fetch_value("SELECT 1") == 1)
        except ClientError:
            return False

    async def aclose(self) -> None:
        """关闭连接池，可重复调用.

        关闭使用单飞任务：调用方被取消时后台关闭继续执行，其它调用者等待同一结果.
        关闭失败或取消后保持 `closing` 状态，禁止业务误用半关闭后端；再次调用可重试.
        事务检查基于当前 `ContextVar`，只覆盖当前任务.

        设计逻辑：关闭任务存活期间拒绝新调用，只有后端完全关闭后才清空引用并标记完成.
        """
        self._ensure_loop()
        tx = self._tx.get()
        if tx is not None and tx._active:
            raise ClientStateError("a transaction is active; exit transaction() before aclose()")
        if tx is not None:
            self._tx.set(None)
        if self._closed:
            return
        async with self._lock:
            if self._closed:
                return
            task = self._close_task
            if task is None or task.done():
                task = asyncio.create_task(self._close_backend())
                self._close_task = task
                # 调用方取消后仍可能没有等待者，必须消费后台任务的异常.
                task.add_done_callback(_consume_task_result)
        await asyncio.shield(task)

    async def _close_backend(self) -> None:
        """执行一次后端关闭，成功后发布终态，失败时保留引用与 closing 状态."""
        backend = self._backend
        if backend is not None:
            await backend.close()
        async with self._lock:
            if self._backend is backend:
                self._backend = None
            self._closed = True

    async def __aenter__(self) -> Self:
        """进入异步上下文时启动连接池并返回自身.

        设计逻辑：把建池放在入口，使配置或驱动错误在 `async with` 处立即暴露；
        返回自身，调用方无需额外保存包装对象.
        """
        await self._ensure_backend()
        return self

    async def __aexit__(self, *exc: object) -> None:
        """退出异步上下文时关闭连接池.

        设计逻辑：不吞掉传入异常，只在退出路径上释放资源；
        关闭失败会向调用方传播，避免资源未释放却被静默忽略.
        """
        await self.aclose()
