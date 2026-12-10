#!/usr/bin/python3

# @Author : 0xfe
# @File   : backends.py
# @Time   : 2026/12/05

"""异步连接后端：aiomysql 池、队列池与 SQLite/PostgreSQL 队列后端.

依赖方向：本模块依赖 `client.errors`、`sql.helpers` 与 `sql.meta`，被异步客户端引用；
它只暴露 `_AsyncBackend` 的最小接口，不参与事务边界、重试或熔断决策.
设计取舍：MySQL 直接复用 aiomysql 自带池，sqlite/postgres 共用同一份队列池逻辑，
避免两套实现出现探测、唤醒与计数行为差异；驱动采用惰性导入，未安装时按需报错.
"""

from __future__ import annotations

import asyncio
import inspect
from typing import Any, cast

from omniutils.client.errors import ClientConfigError, ClientPoolExhaustedError, ClientStateError, ClientTimeoutError
from omniutils.client.sql.helpers import (
    _aiomysql_timeout_kwargs,
    _async_close,
    _async_fetch_one,
    _await_if_needed,
    _close_abandoned_pool,
    _close_quiet_async,
    _consume_task_result,
    _mysql_ssl_kwargs,
    _pg_ssl_kwargs,
    _release_backend,
)
from omniutils.client.sql.meta import SqlMeta


class _AsyncBackend:
    """异步连接后端的最小接口."""

    async def start(self) -> None:
        """建立后端连接池."""
        raise NotImplementedError

    async def acquire(self) -> Any:
        """借出一条连接，池满时按 `pool_timeout` 抛出 `ClientTimeoutError`."""
        raise NotImplementedError

    async def release(self, conn: Any, *, broken: bool = False) -> None:
        """归还连接，`broken=True` 表示连接不可复用，应关闭丢弃."""
        raise NotImplementedError

    async def begin(self, conn: Any) -> None:
        """在连接上开启事务."""
        raise NotImplementedError

    async def commit(self, conn: Any) -> None:
        """提交事务."""
        raise NotImplementedError

    async def rollback(self, conn: Any) -> None:
        """回滚事务."""
        raise NotImplementedError

    async def close(self) -> None:
        """关闭连接池与全部空闲连接."""
        raise NotImplementedError


class _AiomysqlBackend(_AsyncBackend):
    """基于 aiomysql 连接池的异步后端."""

    def __init__(self, meta: SqlMeta, *, logger: Any) -> None:
        self._meta = meta
        self._logger = logger
        self._pool: Any = None

    def _require_pool(self) -> Any:
        """获取已启动的连接池，未启动时抛出 `ClientStateError`.

        Returns:
            Any: aiomysql 连接池.

        Raises:
            ClientStateError: 连接池尚未建立.
        """
        if self._pool is None:
            raise ClientStateError("MySQL async connection pool is not started")
        return self._pool

    async def start(self) -> None:
        try:
            import aiomysql
            from aiomysql.cursors import DictCursor
        except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
            raise ClientConfigError("SqlAsyncClient(driver='mysql') requires aiomysql; install aiomysql") from err

        kwargs: dict[str, Any] = {
            "host": self._meta.host,
            "port": self._meta.port,
            "user": self._meta.user,
            "password": self._meta.password,
            "db": self._meta.database,
            "charset": self._meta.charset,
            "minsize": self._meta.min_size,
            "maxsize": self._meta.max_size,
            "connect_timeout": self._meta.connect_timeout,
            "autocommit": True,
            "cursorclass": DictCursor,
        }
        timeout_kwargs = _aiomysql_timeout_kwargs(aiomysql.connect, self._meta)
        if "read_timeout" not in timeout_kwargs:
            self._logger.debug(
                "the installed aiomysql does not support read_timeout/write_timeout; using driver defaults"
            )
        kwargs.update(timeout_kwargs)
        kwargs.update(_mysql_ssl_kwargs(self._meta))

        async def create_pool() -> Any:
            return await aiomysql.create_pool(**kwargs)

        # `shield` + done callback：调用方被取消时建池继续在后台完成，
        # 完成后立即关闭，避免 aiomysql 把半成品池留在无人引用的状态.
        task = asyncio.get_running_loop().create_task(create_pool())
        try:
            self._pool = await asyncio.shield(task)
        except asyncio.CancelledError:
            task.add_done_callback(_close_abandoned_pool)
            raise

    async def acquire(self) -> Any:
        pool = self._require_pool()
        max_size = getattr(pool, "maxsize", self._meta.max_size)
        initially_saturated = getattr(pool, "freesize", 0) == 0 and getattr(pool, "size", 0) >= max_size
        # aiomysql 的 acquire() 在池未满时也会创建连接，因此不能无条件把整个调用
        # 当成排队。未饱和时给建连留出 connect_timeout，饱和时才使用 pool_timeout.
        timeout = self._meta.pool_timeout if initially_saturated else self._meta.connect_timeout
        try:
            async with asyncio.timeout(timeout) as scope:
                context = pool.acquire()
                if inspect.isawaitable(context):
                    conn = await context
                else:
                    enter = getattr(context, "__aenter__", None)
                    if callable(enter):
                        conn = await enter()
                    else:
                        conn = context
        except TimeoutError as err:
            if scope.expired():
                # 并发等待者可能在超时前改变池状态：只有仍然满且无建连任务时才属于
                # 本地排队压力，其余情况说明获取过程仍卡在驱动建连阶段.
                still_saturated = (
                    getattr(pool, "freesize", 0) == 0
                    and getattr(pool, "size", 0) >= max_size
                    and getattr(pool, "_acquiring", 0) == 0
                )
                if still_saturated:
                    raise ClientPoolExhaustedError(
                        f"timed out after {timeout:g}s waiting for a SQL connection"
                    ) from None
                raise ClientTimeoutError(f"timed out after {timeout:g}s connecting to the SQL backend") from err
            # 驱动自己在建连阶段超时（如 aiomysql 的 connect_timeout），
            # 表示后端不可达，必须按连接超时重试并计入熔断，而不是本地池压力.
            raise ClientTimeoutError(
                f"timed out after {self._meta.connect_timeout:g}s connecting to the SQL backend: {err}"
            ) from err
        # aiomysql 默认不校验空闲连接；开启探活时借出前执行一次 ping 并允许重连.
        # 用于避免把服务端已断开的连接交给业务，也避免写操作在发送前失败.
        # 关闭 `probe_on_checkout` 可省去这次往返，断连会在首次操作时暴露.
        ping = getattr(conn, "ping", None)
        if self._meta.probe_on_checkout and callable(ping):
            try:
                await _await_if_needed(ping(reconnect=True))
            except BaseException:
                # 取消时同样要把连接还回池，否则 used 槽位会永久泄漏.
                await _release_backend(self, conn, broken=True, suppress_errors=True)
                raise
        return conn

    async def release(self, conn: Any, *, broken: bool = False) -> None:
        """归还连接，坏连接先关闭再归还，释放池的 used 槽位.

        Args:
            conn (Any): 驱动连接.
            broken (bool, optional): 连接是否不可复用.

        Note:
            直接关闭坏连接但不通知池，会永久占用 used 计数.
            先关闭连接再调用 `pool.release()`，下一次 `acquire()` 的
            `ping(reconnect=True)` 会重建该连接.
        """
        pool = self._pool
        if broken:
            # 直接 close 而不通知池会永久占用池的 used 计数.
            # 关闭后再归还，下一次 acquire 的 ping(reconnect=True) 会重建该连接.
            await _close_quiet_async(conn)
            if pool is not None:
                try:
                    result = pool.release(conn)
                    if inspect.isawaitable(result):
                        await result
                except Exception as err:  # noqa: BLE001 - 归还失败不能覆盖主流程异常
                    # 池已关闭或重复归还时槽位无法回收：记录类型而不是静默吞掉，
                    # 便于通过日志发现容量泄漏；异常文本可能含 DSN，不写原文.
                    self._logger.warning(
                        "aiomysql pool release failed after closing broken connection (%s)",
                        type(err).__name__,
                    )
            return
        if pool is None:
            await _close_quiet_async(conn)
            return
        result = pool.release(conn)
        if inspect.isawaitable(result):
            await result

    async def begin(self, conn: Any) -> None:
        await conn.begin()

    async def commit(self, conn: Any) -> None:
        await conn.commit()

    async def rollback(self, conn: Any) -> None:
        await conn.rollback()

    async def close(self) -> None:
        """关闭 aiomysql 池.

        先停止池接收新连接，再等待在用连接归还；超时或取消时保留池引用，
        调用方可以重试 `close()`，而不是丢掉引用后永久泄漏连接.
        等待上限使用 `connection_timeout`，避免长事务把关停无限拖住.

        Raises:
            ClientTimeoutError: 超过 `connection_timeout` 仍有连接未归还.
            asyncio.CancelledError: 关闭被取消，池引用保留以便重试.
        """
        pool = self._pool
        if pool is None:
            return
        pool.close()
        timeout = self._meta.connect_timeout
        try:
            async with asyncio.timeout(timeout):
                await pool.wait_closed()
        except TimeoutError as err:
            raise ClientTimeoutError(
                f"timed out after {timeout:g}s waiting for in-use MySQL connections to return; "
                "the pool reference is kept so close() can be retried"
            ) from err
        self._pool = None


class _QueueAsyncBackend(_AsyncBackend):
    """基于空闲列表与唤醒事件的异步连接池.

    子类只负责驱动检查与 `_connect()`，排队、空闲探测、关闭与计数都在这里实现.
    sqlite 与 postgres 共用同一份池逻辑，避免两套实现出现差异.

    等待者不再依靠队列自身的超时轮询：`release()` / `close()` / 丢弃连接都会
    `set()` 唤醒事件，等待者立刻重新检查状态，因此池关闭能即时返回而不是等满
    `pool_timeout`.
    """

    def __init__(self, meta: SqlMeta, *, logger: Any) -> None:
        self._meta = meta
        self._logger = logger
        self._idle: list[Any] | None = None
        # 状态变更用锁保护；等待使用独立事件，避免在取消路径上再获取锁.
        self._lock = asyncio.Lock()
        # 关闭可能被取消：尚未处理完的连接留在这里，重试 close() 时继续关闭.
        self._close_lock = asyncio.Lock()
        self._pending_close: list[Any] | None = None
        self._wake = asyncio.Event()
        self._created = 0
        self._closed = False

    def _require_driver(self) -> None:
        """确认对应驱动已安装，由子类实现，在 `start()` 中调用."""
        raise NotImplementedError

    async def _connect(self) -> Any:
        """建立一条驱动连接，由子类实现."""
        raise NotImplementedError

    async def start(self) -> None:
        """启动池，并按 `min_size` 预建连接.

        预建中途失败时清空列表与计数，避免重试启动时残留半初始化状态.
        关闭后不允许重新启动：`close()` 已标记终态，新连接不会被任何清理路径回收.
        """
        if self._closed:
            raise ClientStateError("SQL connection pool is closed and cannot be restarted")
        self._require_driver()
        idle: list[Any] = []
        self._idle = idle
        created = []
        try:
            for _ in range(self._meta.min_size):
                conn = await self._connect()
                created.append(conn)
                idle.append(conn)
                self._created += 1
        except BaseException:
            idle.clear()
            self._idle = None
            self._created = 0
            for conn in created:
                await _close_quiet_async(conn)
            raise

    async def acquire(self) -> Any:
        """借出连接，必要时在池上限内新建.

        Returns:
            Any: 驱动连接.

        Raises:
            ClientStateError: 连接池已关闭或尚未启动.
            ClientPoolExhaustedError: 等待空闲连接超时.
        """
        deadline = asyncio.get_running_loop().time() + self._meta.pool_timeout
        while True:
            conn: Any = None
            create: bool | None = None
            remaining = 0.0
            async with self._lock:
                if self._closed:
                    raise ClientStateError("SQL connection pool is closed")
                idle = self._idle
                if idle is None:
                    raise ClientStateError("SQL connection pool is not started")
                if idle:
                    conn = idle.pop()
                    create = False
                elif self._created < self._meta.max_size:
                    self._created += 1
                    create = True
                else:
                    remaining = deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        raise ClientPoolExhaustedError(
                            f"timed out after {self._meta.pool_timeout:g}s waiting for a SQL connection"
                        )
                    # 必须在释放锁前清除，否则可能错过随后到达的唤醒.
                    self._wake.clear()
            if create is None:
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=remaining)
                except TimeoutError:
                    raise ClientPoolExhaustedError(
                        f"timed out after {self._meta.pool_timeout:g}s waiting for a SQL connection"
                    ) from None
                continue
            if create:
                return await self._create()
            try:
                alive = await self._alive(conn)
            except BaseException:
                # 取消或检查失败时连接已离开列表，必须扣减计数并关闭，否则池槽位永久泄漏.
                self._discard_detached(conn)
                raise
            if alive:
                return conn
            self._discard_detached(conn)

    async def _create(self) -> Any:
        """在已预留槽位的前提下新建连接；失败或被关闭时归还槽位."""
        try:
            conn = await self._connect()
        except BaseException:
            # 回收槽位不能等待池锁：取消发生在等待锁时会让 `_created` 永久泄漏.
            # 与 `_discard_detached` 相同，只在事件循环线程内同步修改计数.
            self._created -= 1
            self._wake.set()
            raise
        try:
            async with self._lock:
                closed = self._closed
        except BaseException:
            self._discard_detached(conn)
            raise
        if closed:
            self._discard_detached(conn)
            raise ClientStateError("SQL connection pool is closed") from None
        return conn

    def _discard_detached(self, conn: Any) -> None:
        """立即扣减打开连接计数并唤醒等待者，在后台关闭连接.

        只在事件循环线程内、没有持有 `_lock` 时调用；同步扣减后立即返回，
        不会在任务取消状态下继续 await. 关闭任务独立完成，异常由 done callback 消费.
        """
        self._created -= 1
        self._wake.set()
        task = asyncio.ensure_future(_close_quiet_async(conn))
        task.add_done_callback(_consume_task_result)

    async def _alive(self, conn: Any) -> bool:
        """探测空闲连接是否可用，失败或关闭探活时返回 `True`.

        `probe_on_checkout=False` 时不再执行 `SELECT 1`，把断连发现推迟到首次操作.

        Args:
            conn (Any): 驱动连接.

        Returns:
            bool: 可借出返回 True.
        """
        if not self._meta.probe_on_checkout:
            return True
        try:
            cursor = await _await_if_needed(conn.execute("SELECT 1"))
            try:
                await _async_fetch_one(cursor)
            finally:
                await _async_close(cursor)
            return True
        except Exception:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            return False

    async def release(self, conn: Any, *, broken: bool = False) -> None:
        """归还连接，池已关闭或连接损坏时关闭该连接并唤醒等待者."""
        async with self._lock:
            if self._closed or broken or self._idle is None:
                self._created -= 1
                close = True
            else:
                self._idle.append(conn)
                close = False
            self._wake.set()
        if close:
            await _close_quiet_async(conn)

    async def begin(self, conn: Any) -> None:
        """在连接上开启事务，SQLite 使用 `BEGIN IMMEDIATE`."""
        # SQLite 的 DEFERRED 事务在并发写时会在锁升级阶段直接报 database is locked.
        # IMMEDIATE 在 BEGIN 时获取写锁，配合 busy_timeout 可以让并发写按顺序等待.
        statement = "BEGIN IMMEDIATE" if self._meta.driver == "sqlite" else "BEGIN"
        cursor = await _await_if_needed(conn.execute(statement))
        await _async_close(cursor)

    async def commit(self, conn: Any) -> None:
        await conn.commit()

    async def rollback(self, conn: Any) -> None:
        await conn.rollback()

    async def close(self) -> None:
        """关闭池内全部空闲连接，唤醒等待者并标记池已关闭.

        首次调用把空闲列表转入 `_pending_close` 并扣减计数；
        取消或关闭过程中断时，尚未处理的连接保留在该列表中，
        再次调用 `close()` 会继续处理，避免半关闭后引用丢失导致连接泄漏.
        """
        async with self._close_lock:
            async with self._lock:
                if self._closed and self._pending_close is None:
                    return
                if not self._closed:
                    self._closed = True
                    idle, self._idle = self._idle, None
                    pending = list(idle or ())
                    self._created -= len(pending)
                    self._pending_close = pending
                else:
                    pending = cast("list[Any]", self._pending_close)
                self._wake.set()
            while pending:
                # 连接保留在列表里直到关闭成功；await 被取消时下次重试仍能看到它.
                await _close_quiet_async(pending[0])
                pending.pop(0)
            async with self._lock:
                if not pending:
                    self._pending_close = None

    async def _discard(self, conn: Any) -> None:
        """关闭连接并扣减打开连接计数."""
        async with self._lock:
            self._created -= 1
            self._wake.set()
        await _close_quiet_async(conn)


class _SqliteAsyncBackend(_QueueAsyncBackend):
    """基于 aiosqlite 的轻量异步连接池."""

    def _require_driver(self) -> None:
        try:
            import aiosqlite  # noqa: F401 - 只做依赖可用性探测
        except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
            raise ClientConfigError("SqlAsyncClient(driver='sqlite') requires aiosqlite; install aiosqlite") from err

    async def _connect(self) -> Any:
        import aiosqlite

        conn = await aiosqlite.connect(
            self._meta.database,
            timeout=self._meta.connect_timeout,
            isolation_level=None,
            uri=self._meta.database.startswith("file:"),
        )
        try:
            conn.row_factory = aiosqlite.Row
            cursor = await _await_if_needed(
                conn.execute(f"PRAGMA busy_timeout={max(1, int(self._meta.read_timeout * 1000))}")
            )
            await _async_close(cursor)
            if self._meta.sqlite_journal_mode:
                cursor = await _await_if_needed(conn.execute(f"PRAGMA journal_mode={self._meta.sqlite_journal_mode}"))
                await _async_fetch_one(cursor)
                await _async_close(cursor)
        except BaseException:
            await _close_quiet_async(conn)
            raise
        return conn


class _PgAsyncBackend(_QueueAsyncBackend):
    """基于 psycopg 异步连接的轻量连接池，复用空闲列表（后进先出）的池逻辑."""

    def _require_driver(self) -> None:
        try:
            import psycopg  # noqa: F401 - 只做依赖可用性探测
        except ImportError as err:  # pragma: no cover - 依赖缺失时才会走到
            raise ClientConfigError("SqlAsyncClient(driver='postgres') requires psycopg; install psycopg") from err

    async def _connect(self) -> Any:
        import psycopg
        from psycopg.rows import dict_row

        # psycopg 没有客户端 read_timeout.
        # 使用服务端 statement_timeout 表达同一约束.
        return await psycopg.AsyncConnection.connect(
            host=self._meta.host,
            port=self._meta.port,
            user=self._meta.user,
            password=self._meta.password,
            dbname=self._meta.database,
            connect_timeout=max(1, round(self._meta.connect_timeout)),
            sslmode=getattr(self._meta, "ssl_mode", "prefer"),
            options=f"-c statement_timeout={max(1, round(self._meta.read_timeout * 1000))}",
            autocommit=True,
            row_factory=dict_row,
            **_pg_ssl_kwargs(self._meta),
        )


async def _create_async_backend(meta: SqlMeta, *, logger: Any) -> _AsyncBackend:
    """按配置创建并启动异步后端.

    Args:
        meta (SqlMeta): 配置.
        logger (Any): logger.

    Returns:
        _AsyncBackend: 已启动的后端.

    Raises:
        ClientConfigError: 缺少对应驱动.
    """
    backend: _AsyncBackend
    if meta.driver == "mysql":
        backend = _AiomysqlBackend(meta, logger=logger)
    elif meta.driver == "postgres":
        backend = _PgAsyncBackend(meta, logger=logger)
    else:
        backend = _SqliteAsyncBackend(meta, logger=logger)
    await backend.start()
    return backend
