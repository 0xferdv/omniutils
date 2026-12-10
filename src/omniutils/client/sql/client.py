#!/usr/bin/python3

# @Author : 0xfe
# @File   : client.py
# @Time   : 2026/12/05

"""SQL 同步客户端与 PostgreSQL 专用入口（同步 + 异步）.

PostgreSQL 复用本包的连接池、事务、重试与熔断实现，只把连接与健康探测换成
`psycopg`；参数占位符与 MySQL 一样使用 `%s`.

依赖方向：`SqlClient` 依赖同步池、`SyncClientRegistry`、熔断与重试执行器；
Postgres 入口只替换配置与后端实现，事务、轮询与观测逻辑完全复用.
设计取舍：事务边界交给调用方的 `with client.transaction()`，客户端只保证连接独占、
提交/回滚与连接状态判定；这样业务可以把多条语句组合成一个原子单元，而客户端无需理解语义.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Literal, Self, cast

from omniutils.client.errors import (
    ClientCircuitOpenError,
    ClientConfigError,
    ClientConnectionError,
    ClientError,
    ClientPoolExhaustedError,
    ClientStateError,
    ClientTimeoutError,
)
from omniutils.client.registry import SyncClientRegistry
from omniutils.client.resilience import CircuitBreaker
from omniutils.client.retry_runner import run_sync
from omniutils.client.sql.aio import SqlAsyncClient
from omniutils.client.sql.helpers import (
    _FAILURE_ON,
    _cursor_execute,
    _map_error,
    _require_sql,
    _require_unique_columns,
    _row_to_dict,
    _row_to_tuple,
    _rows_to_dicts,
)
from omniutils.client.sql.meta import SqlMeta
from omniutils.client.sql.pool import _alive_or_skip, _connect_sync, _SyncPool, _SyncTransaction


class SqlClient(SyncClientRegistry):
    """同步 SQL 客户端，可在多个线程间共享.

    设计逻辑：客户端只持有配置、熔断器与池引用，连接不绑定线程；
    事务状态放在线程局部存储中，使同一线程内的非事务调用能快速检测嵌套误用.
    设计取舍：不在客户端内做语句缓存或连接绑定，保持行为可预测，便于池复用.
    """

    def __init__(self, meta: SqlMeta, *, logger: Any = None, pool: Any = None) -> None:
        """初始化客户端，此时不建立连接.

        Args:
            meta (SqlMeta): 连接与策略配置.
            logger (Any, optional): 注入的 logger，不传则按类名创建.
            pool (Any, optional): 已构造的连接池，仅测试时注入；正常路径惰性创建.

        Raises:
            ClientConfigError: `meta` 不是 `SqlMeta`.

        设计逻辑：构造阶段不建连，避免把网络依赖放进初始化；
        把建池推迟到首次使用，使配置解析与连接失败可以在不同阶段分别处理.
        """
        if not isinstance(meta, SqlMeta):
            raise ClientConfigError(f"SqlClient requires SqlMeta; got {type(meta).__name__}")
        self._meta = meta
        self._logger = logger or logging.getLogger(f"{__name__}.{type(self).__name__}")
        self._breaker = CircuitBreaker(meta.circuit, name=type(self).__name__, logger=self._logger)
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._creating = False
        self._pool = pool
        self._closed = False
        self._local = threading.local()
        self._started = False

    @property
    def meta(self) -> SqlMeta:
        """构造时的配置对象.

        Returns:
            SqlMeta: 配置，不可变.

        设计逻辑：直接返回配置引用，调用方读取参数时不会触发池重建或状态变化；
        配置本身是 frozen dataclass，共享出去也不会被意外修改.
        """
        return self._meta

    @property
    def started(self) -> bool:
        """连接池是否已建立.

        Returns:
            bool: 已建立、未关闭且处于当前进程时为 True.

        设计逻辑：健康检查同时看“已建池”“未关闭”“当前进程”三个条件；
        fork 后子进程不认为继承了可用池，避免误用父进程遗留的连接.
        """
        return self._started and not self._closed and not self._is_foreign_process()

    def start(self) -> Self:
        """建立连接池，幂等.

        Returns:
            Self: 自身.

        Raises:
            ClientStateError: 客户端已关闭.
            ClientConfigError: 缺少对应数据库驱动.

        设计逻辑：委托 `_ensure_pool()`，同一时刻只允许一个线程建池；
        重复调用直接返回已有池，便于在启动钩子里无条件调用.
        """
        self._ensure_pool()
        return self

    @property
    def closed(self) -> bool:
        """客户端是否已关闭.

        Returns:
            bool: 已关闭为 True.

        设计逻辑：关闭标志只增不减，关闭后的调用统一快速失败；
        读取时不探测连接池，避免健康检查本身产生副作用.
        """
        return self._closed

    @property
    def breaker(self) -> CircuitBreaker:
        """当前熔断器，用于观测.

        Returns:
            CircuitBreaker: 熔断器实例.

        设计逻辑：暴露熔断器便于接入健康检查与指标，但客户端不对外提供替换入口；
        状态仍由实际调用结果驱动，避免观测方误改状态影响业务.
        """
        return self._breaker

    def _ensure_pool(self) -> Any:
        """获取连接池，首次创建在锁外进行，避免慢建连阻塞 `close()` 和其它请求.

        使用 `Condition` 保证同一时刻只有一个线程建池，其余线程等待.
        建池期间 `close()` 仍能获取锁并立刻把客户端置为关闭.
        创建线程完成后若发现已关闭，会关闭并丢弃新池.
        """
        self._bind_process()
        with self._condition:
            if self._closed:
                raise ClientStateError("SqlClient is closed")
            while self._creating:
                self._condition.wait()
                if self._closed:
                    raise ClientStateError("SqlClient is closed")
            if self._pool is not None:
                self._started = True
                return self._pool
            self._creating = True
        try:
            pool = _SyncPool(
                lambda: _connect_sync(self._meta),
                alive=lambda conn: _alive_or_skip(self._meta, conn),
                min_size=self._meta.min_size,
                max_size=self._meta.max_size,
                acquire_timeout=self._meta.pool_timeout,
                logger=self._logger,
            )
        except BaseException as err:
            # 必须捕获 `BaseException`.
            # 若只捕获 `Exception`，`KeyboardInterrupt` 或取消会使 `_creating` 保持 `True`，
            # 其它线程将一直阻塞在 `Condition.wait()`.
            with self._condition:
                self._creating = False
                self._condition.notify_all()
            if isinstance(err, ClientError):
                raise
            if isinstance(err, Exception):
                raise _map_error(err, "create pool") from err
            raise

        self._install_pool(pool)
        return pool

    def _install_pool(self, pool: Any) -> None:
        """把新建的池交给客户端，建池期间被 `close()` 调用则丢弃新池.

        单独成方法，避免 mypy 把 `_ensure_pool` 中已窄化为 `False` 的 `_closed`
        当成常量.
        跨线程修改对静态分析不可见.
        """
        with self._condition:
            self._creating = False
            closed = self._closed
            if not closed:
                self._pool = pool
                self._started = True
            self._condition.notify_all()
        if closed:
            # 建池期间客户端被关闭，新池不能再交给业务使用.
            pool.close()
            raise ClientStateError("SqlClient is closed")

    def _no_transaction(self) -> None:
        """确认当前线程没有活动事务，存在时抛出 `ClientStateError`."""
        if getattr(self._local, "tx", None) is not None:
            raise ClientStateError("a transaction is active; use tx.execute()/tx.fetch_all() from transaction()")

    def _attempts(self) -> int:
        """返回重试策略配置的尝试次数."""
        return self._meta.retry.attempts

    def _acquire_with_retry(self, operation: str) -> tuple[Any, Any]:
        """获取连接，按重试策略只对连接与超时类错误重试.

        Args:
            operation (str): 操作名，用于日志与错误消息.

        Returns:
            tuple[Any, Any]: （连接池，驱动连接）.
            建池也放在重试范围内，使首次建池的瞬时连接失败与取连接使用同一份策略.

        Raises:
            ClientError: 获取连接失败且不再重试.
        """

        def acquire() -> tuple[Any, Any]:
            pool = self._ensure_pool()
            try:
                return pool, pool.acquire()
            except ClientError:
                raise
            except Exception as err:
                raise _map_error(err, f"acquire connection ({operation})") from err

        attempts = self._meta.retry.attempts
        return run_sync(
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

    def _run_read(self, operation: str, func: Any) -> Any:
        """执行读操作并记录耗时与结果，异常原样向上抛出.

        Args:
            operation (str): 操作名，用于日志与错误消息.
            func (Any): 接收连接的读操作.

        Returns:
            Any: `func` 的返回值.
        """
        started = time.perf_counter()
        outcome = "failure"
        error = ""
        try:
            result = self._run_read_inner(operation, func)
            outcome = "success"
            return result
        except BaseException as err:
            error = type(err).__name__
            if isinstance(err, ClientCircuitOpenError):
                outcome = "circuit_open"
            raise
        finally:
            self._emit(operation, outcome, duration=time.perf_counter() - started, error=error)

    def _run_read_inner(self, operation: str, func: Any) -> Any:
        """在熔断器与重试策略内执行读操作.

        建池也纳入 attempt 范围，使建池失败计入熔断.
        每次尝试独占一条连接，连接状态未知时按坏连接归还.
        """

        def attempt() -> Any:
            # 建池也纳入 attempt 与熔断范围：数据库不可用时建池失败同样计入熔断.
            # 否则每次读都会重新尝试建池，熔断器不会打开.
            pool = self._ensure_pool()
            try:
                conn = pool.acquire()
            except ClientError:
                raise
            except Exception as err:
                raise _map_error(err, f"acquire connection ({operation})") from err
            broken = False
            try:
                return func(conn)
            except Exception as err:
                mapped = _map_error(err, operation)
                broken = isinstance(mapped, ClientConnectionError)
                raise mapped from err
            except BaseException:
                # 中断或取消时连接状态未知，直接丢弃，避免影响后续使用.
                broken = True
                raise
            finally:
                pool.release(conn, broken=broken)

        with self._breaker.guard(failure_on=_FAILURE_ON):
            return run_sync(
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

    def _run_write(self, operation: str, func: Any) -> Any:
        """执行写操作并记录耗时与结果，异常原样向上抛出.

        Args:
            operation (str): 操作名，用于日志与错误消息.
            func (Any): 接收连接的写操作.

        Returns:
            Any: `func` 的返回值.
        """
        started = time.perf_counter()
        outcome = "failure"
        error = ""
        try:
            result = self._run_write_inner(operation, func)
            outcome = "success"
            return result
        except BaseException as err:
            error = type(err).__name__
            if isinstance(err, ClientCircuitOpenError):
                outcome = "circuit_open"
            raise
        finally:
            self._emit(operation, outcome, duration=time.perf_counter() - started, error=error)

    def _run_write_inner(self, operation: str, func: Any) -> Any:
        """在熔断器保护下执行写操作.

        连接获取由重试策略控制，连接状态未知时按坏连接归还.
        """
        with self._breaker.guard(failure_on=_FAILURE_ON):
            pool, conn = self._acquire_with_retry(operation)
            broken = False
            try:
                return func(conn)
            except Exception as err:
                mapped = _map_error(err, operation)
                broken = isinstance(mapped, ClientConnectionError)
                raise mapped from err
            except BaseException:
                # 中断或取消时连接状态未知，直接丢弃，避免影响后续使用.
                broken = True
                raise
            finally:
                pool.release(conn, broken=broken)

    def _fetch_all_on(
        self,
        conn: Any,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None,
        *,
        as_dict: bool,
    ) -> list[Any]:
        cursor = conn.cursor()
        try:
            _cursor_execute(cursor, sql, params)
            rows = cursor.fetchall()
            columns = [item[0] for item in (cursor.description or ())]
        finally:
            cursor.close()
        if as_dict:
            return _rows_to_dicts(rows, columns)
        return [_row_to_tuple(row, columns) for row in rows]

    def _fetch_one_on(
        self,
        conn: Any,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None,
        *,
        as_dict: bool,
    ) -> Any:
        cursor = conn.cursor()
        try:
            _cursor_execute(cursor, sql, params)
            row = cursor.fetchone()
            columns = [item[0] for item in (cursor.description or ())]
        finally:
            cursor.close()
        if as_dict:
            # 字段名歧义属于查询形状问题：即使没有行也要拒绝，避免同一个查询
            # 因为数据是否存在而在 fetch_all / fetch_one 之间表现不一致.
            _require_unique_columns(columns)
        if row is None:
            return None
        return _row_to_dict(row, columns) if as_dict else _row_to_tuple(row, columns)

    def _fetch_value_on(
        self,
        conn: Any,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None,
        default: Any,
    ) -> Any:
        cursor = conn.cursor()
        try:
            _cursor_execute(cursor, sql, params)
            row = cursor.fetchone()
            columns = [item[0] for item in (cursor.description or ())]
        finally:
            cursor.close()
        if row is None:
            return default
        if isinstance(row, Mapping):
            if columns:
                # 映射行按名字取值，同名列只能拿到被折叠后的最后一个值；拒绝歧义.
                _require_unique_columns(columns)
                return row.get(columns[0], default)
            return next(iter(row.values()), default)
        return row[0]

    def execute(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = ()) -> int:
        """执行一条写语句并提交.

        Args:
            sql (str): 参数化 SQL，空串会抛 `ClientConfigError`.
            params (Sequence | Mapping | None, optional): 绑定参数，默认空元组.
                空参数时不走驱动格式化，避免 SQL 中的 `%` 被误解析.
                有参数时必须使用驱动占位符（MySQL/Postgres 为 `%s`）传值，不要拼接字符串.

        Returns:
            int: 受影响行数.

        Raises:
            ClientError: 连接失败、SQL 失败或熔断器打开.

        设计逻辑：写操作在一条连接上执行后立即提交，重试只覆盖连接获取阶段；
        已执行的语句不会重放，避免重复写入，因此本方法不承诺写操作的幂等性.
        """
        self._no_transaction()

        def run(conn: Any) -> int:
            cursor = conn.cursor()
            try:
                _cursor_execute(cursor, sql, params)
                count = cursor.rowcount
            finally:
                cursor.close()
            conn.commit()
            return int(count)

        return int(self._run_write("execute", run))

    def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> int:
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

        def run(conn: Any) -> int:
            cursor = conn.cursor()
            try:
                cursor.executemany(sql, batch)
                count = cursor.rowcount
            finally:
                cursor.close()
            conn.commit()
            return int(count)

        return int(self._run_write("executemany", run))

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
            ClientError: 连接失败、SQL 失败或熔断器打开.

        设计逻辑：读操作无副作用，整个“取连接 + 查询”作为一个 attempt 重试；
        每次尝试独占连接，连接异常时按坏连接归还，避免污染池.
        """
        self._no_transaction()
        return cast(
            "list[Any]",
            self._run_read("fetch_all", lambda conn: self._fetch_all_on(conn, sql, params, as_dict=as_dict)),
        )

    def fetch_one(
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
        return self._run_read("fetch_one", lambda conn: self._fetch_one_on(conn, sql, params, as_dict=as_dict))

    def fetch_value(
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
        return self._run_read("fetch_value", lambda conn: self._fetch_value_on(conn, sql, params, default))

    @contextmanager
    def transaction(self) -> Iterator[_SyncTransaction]:
        """开启事务，正常退出时提交，异常退出时回滚.

        Yields:
            _SyncTransaction: 事务句柄.
                同一线程内不能同时调用 `client.execute()` 等非事务方法.
                这些方法会抛出 `ClientStateError`.

        Raises:
            ClientError: 事务开始或提交失败.

        设计逻辑：连接在进入时独占，事务体不会自动重试，避免重复执行写操作；
        提交失败或连接状态未知时按坏连接丢弃，因为无法确定后端是否已部分提交.
        """
        with self._observed("transaction"), self._transaction() as tx:
            yield tx

    @contextmanager
    def _transaction(self) -> Iterator[_SyncTransaction]:
        """事务实现，观测包装在 `transaction()` 中."""
        self._no_transaction()
        ticket = self._breaker.before_call()
        pool = None
        conn = None
        tx = _SyncTransaction(self, None)
        broken = False
        rollback_failed = False
        committing = False
        try:
            pool, conn = self._acquire_with_retry("transaction")
            tx._conn = conn
            self._local.tx = tx
            try:
                self._begin(conn)
            except Exception as err:
                raise _map_error(err, "transaction begin") from err
            yield tx
            committing = True
            try:
                conn.commit()
            except Exception as err:
                raise _map_error(err, "transaction commit") from err
        except BaseException as err:
            if committing:
                # 提交结果未知（可能已提交，也可能只提交了一部分），连接不能复用.
                broken = True
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001 - 回滚失败必须保留原异常并标记连接不可用
                    # 回滚失败是后端健康信号，不能因为事务体原本是业务错误而记成功.
                    broken = True
                    rollback_failed = True
                except BaseException:
                    # 中断回滚时连接状态未知，必须丢弃；同时把后端故障计入熔断.
                    broken = True
                    self._breaker.record_failure(ticket)
                    raise
            if rollback_failed:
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
            self._local.tx = None
            tx._conn = None
            if conn is not None and pool is not None:
                pool.release(conn, broken=broken)

    def _begin(self, conn: Any) -> None:
        """在连接上开启事务，SQLite 使用 `BEGIN IMMEDIATE`."""
        if self._meta.driver == "mysql":
            conn.begin()
            return
        # SQLite 的 DEFERRED 事务在并发写时会在锁升级阶段直接报 database is locked.
        # IMMEDIATE 在 BEGIN 时获取写锁，配合 busy_timeout 可以让并发写按顺序等待.
        statement = "BEGIN IMMEDIATE" if self._meta.driver == "sqlite" else "BEGIN"
        cursor = conn.execute(statement)
        cursor.close()

    def ping(self) -> bool:
        """检查数据库是否可用.

        Returns:
            bool: 能执行 `SELECT 1` 并返回 1 时为 True，其它情况为 False.

        设计逻辑：复用正常读路径，因此会受重试、熔断与池容量影响；
        健康检查失败返回 False 而不是抛异常，便于调用方直接接入探针.
        """
        try:
            return bool(self.fetch_value("SELECT 1") == 1)
        except ClientError:
            return False

    def close(self) -> None:
        """关闭连接池，可重复调用.

        只检查当前线程的事务状态，其它线程仍在事务中时，关停会让它们的后续操作失败.
        在 fork 出的子进程里只丢弃引用，不关闭继承的连接池.

        设计逻辑：先置关闭标志并唤醒等待者，再关闭空闲连接；
        使用中的连接在归还时关闭，避免在其它线程仍持有时强行释放.
        """
        if self._is_foreign_process():
            # 不获取锁：fork 瞬间锁可能由父进程其它线程持有.
            self._closed = True
            self._pool = None
            self._local.tx = None
            self._logger.debug("forked child detected; discarding inherited SQL pool without closing")
            return
        if getattr(self._local, "tx", None) is not None:
            raise ClientStateError("a transaction is active; exit transaction() before close()")
        with self._condition:
            if self._closed:
                return
            self._closed = True
            pool, self._pool = self._pool, None
            # 唤醒正在建池或等待建池的线程，以便它们观察到关闭状态并退出.
            self._condition.notify_all()
        if pool is not None:
            pool.close()

    def __enter__(self) -> Self:
        """进入上下文时启动连接池并返回自身.

        设计逻辑：把建池放在入口，使配置或驱动错误在 `with` 语句处立即暴露；
        返回自身而不是包装对象，调用方可以继续使用同一个客户端实例.
        """
        self._ensure_pool()
        return self

    def __exit__(self, *exc: object) -> None:
        """退出上下文时关闭连接池.

        设计逻辑：不吞掉传入异常，只在退出路径上释放资源；
        关闭本身可重复调用，因此嵌套或提前退出都不会造成状态损坏.
        """
        self.close()


_SSL_MODES = frozenset({"disable", "allow", "prefer", "require", "verify-ca", "verify-full"})


@dataclass(frozen=True)
class PgSqlMeta(SqlMeta):
    """PostgreSQL 连接与策略配置.

    Args:
        构造参数继承自 `SqlMeta`；常改的是 `database`、`host`、`user`、`password`.
        `driver` 固定为 `postgres`，`port` 默认 5432，`ssl_mode` 默认 `prefer`.

    字段含义与 `SqlMeta` 相同；`port` 默认 5432，`driver` 固定为 `postgres`.
    `ssl_mode` 取值为 `disable` / `allow` / `prefer` / `require` /
    `verify-ca` / `verify-full`，默认 `prefer`.

    设计逻辑：用子类固定 `driver` 并给出 Postgres 默认端口，避免调用方重复传参；
    `ssl_mode` 只在 Postgres 语义下有意义，因此放在这里而不污染公共 `SqlMeta`.
    """

    driver: Literal["postgres"] = "postgres"
    port: int = 5432
    charset: str = ""
    ssl_mode: str = "prefer"

    def __post_init__(self) -> None:
        """固定 `driver`、校验 `ssl_mode`，再交给 `SqlMeta` 做公共校验.

        Raises:
            ClientConfigError: `driver` 不是 `postgres`，或 `ssl_mode` 不在允许集合内.

        设计逻辑：先检查 Postgres 专属字段，再调用父类校验，报错顺序与字段归属一致；
        `ssl_mode` 会直接传给 `psycopg`，提前拦截非法值可以避免建连时才失败.
        """
        if self.driver != "postgres":
            raise ClientConfigError(f"PgSqlMeta.driver must be 'postgres'; got {self.driver!r}")
        if self.ssl_mode not in _SSL_MODES:
            raise ClientConfigError(f"PgSqlMeta.ssl_mode must be one of {sorted(_SSL_MODES)}; got {self.ssl_mode!r}")
        super().__post_init__()


class PgSqlClient(SqlClient):
    """同步 PostgreSQL 客户端，可在线程间共享.

    设计逻辑：只做配置类型收窄，其它行为完全继承 `SqlClient`；
    这样 Postgres 与通用客户端共享事务、重试与熔断实现，减少行为分叉.
    """

    def __init__(self, meta: PgSqlMeta, *, logger: Any = None, pool: Any = None) -> None:
        """初始化客户端；此时不建立连接.

        Args:
            meta (PgSqlMeta): 连接与策略配置.
            logger (Any, optional): 注入的 logger，不传则按类名创建.
            pool (Any, optional): 已构造的连接池，仅测试时注入.

        Raises:
            ClientConfigError: 传入的不是 `PgSqlMeta`.

        设计逻辑：类型检查放在构造入口，避免把通用 `SqlMeta` 误传给 Postgres 入口；
        其余初始化沿用父类行为，不在这里额外持有连接.
        """
        if not isinstance(meta, PgSqlMeta):
            raise ClientConfigError(f"PgSqlClient requires PgSqlMeta; got {type(meta).__name__}")
        super().__init__(meta, logger=logger, pool=pool)


class PgSqlAsyncClient(SqlAsyncClient):
    """异步 PostgreSQL 客户端，绑定首次使用时的事件循环.

    设计逻辑：与同步入口对称，只收窄配置类型；
    事件循环、连接池与事务复用 `SqlAsyncClient`，避免异步路径出现两套实现.
    """

    def __init__(self, meta: PgSqlMeta, *, logger: Any = None, backend: Any = None) -> None:
        """初始化客户端；此时不建立连接.

        Args:
            meta (PgSqlMeta): 连接与策略配置.
            logger (Any, optional): 注入的 logger，不传则按类名创建.
            backend (Any, optional): 已构造的异步后端，仅测试时注入.

        Raises:
            ClientConfigError: 传入的不是 `PgSqlMeta`.

        设计逻辑：构造阶段不获取事件循环，使客户端可以在启动流程中提前创建；
        真正的循环绑定与建池推迟到首次 `start()` 或业务调用.
        """
        if not isinstance(meta, PgSqlMeta):
            raise ClientConfigError(f"PgSqlAsyncClient requires PgSqlMeta; got {type(meta).__name__}")
        super().__init__(meta, logger=logger, backend=backend)
