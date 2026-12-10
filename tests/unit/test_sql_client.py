"""SQL 客户端的 CRUD、事务与关闭语义 (SQLite, 不依赖外部服务)."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pytest

from omniutils.client.errors import (
    ClientConfigError,
    ClientConnectionError,
    ClientOperationError,
    ClientPoolExhaustedError,
    ClientStateError,
    ClientTimeoutError,
)
from omniutils.client.resilience import CircuitConfig, CircuitState, RetryPolicy

# `_QueueAsyncBackend` / `_SyncPool` / `_release_backend` 是实现细节,
# 通过测试目录内的白盒辅助模块导入, 只用于验证池关闭与取消路径不泄漏槽位.
from omniutils.client.sql import SqlAsyncClient, SqlClient, SqlMeta
from tests.support.sql_pools import (
    _aiomysql_timeout_kwargs,
    _AiomysqlBackend,
    _alive_or_skip,
    _connect_sync,
    _map_error,
    _QueueAsyncBackend,
    _release_backend,
    _SyncPool,
)


def _meta(database: Path) -> SqlMeta:
    return SqlMeta(
        driver="sqlite",
        database=str(database),
        min_size=0,
        max_size=2,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )


def _retry_meta(database: Path) -> SqlMeta:
    """带快速重试的配置：第二次取连接/建池即可成功."""
    return SqlMeta(
        driver="sqlite",
        database=str(database),
        min_size=0,
        max_size=2,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
        retry=RetryPolicy(attempts=2, base_delay=0, backoff=1, jitter=0),
    )


def _shared_memory_uri() -> str:
    return f"file:omniutils_{uuid4().hex}?mode=memory&cache=shared"


def test_sql_meta_probe_on_checkout_defaults_and_validates() -> None:
    """默认开启探活；显式关闭可省去借出时的网络往返，但只接受布尔值."""
    assert SqlMeta(driver="sqlite", database=":memory:", max_size=1).probe_on_checkout is True
    assert SqlMeta(driver="sqlite", database=":memory:", max_size=1, probe_on_checkout=False).probe_on_checkout is False
    with pytest.raises(ClientConfigError, match="probe_on_checkout"):
        SqlMeta(driver="sqlite", database=":memory:", max_size=1, probe_on_checkout=1)  # type: ignore[arg-type]


def test_sync_probe_toggle_skips_execute_when_disabled() -> None:
    """关闭探活后同步池不再执行 SELECT 1."""

    class Conn:
        def execute(self, sql: str) -> Any:
            raise AssertionError("不应执行探活查询")

    meta = SqlMeta(driver="sqlite", database=":memory:", max_size=1, probe_on_checkout=False)
    assert _alive_or_skip(meta, Conn()) is True


async def test_async_backend_probe_toggle_skips_execute_when_disabled() -> None:
    """异步队列后端同样按配置跳过空闲连接探活."""
    meta = SqlMeta(driver="sqlite", database=":memory:", max_size=1, probe_on_checkout=False)
    backend = _QueueAsyncBackend(meta, logger=logging.getLogger("test.sql.probe"))

    class Conn:
        async def execute(self, sql: str) -> Any:
            raise AssertionError("不应执行探活查询")

    assert await backend._alive(Conn()) is True


async def test_aiomysql_timeout_kwargs_follow_connect_signature() -> None:
    """aiomysql 0.3 移除了读写超时参数，只按实际签名传入."""

    def legacy(host: str, read_timeout: float | None = None, write_timeout: float | None = None) -> None:
        pass

    def modern(host: str) -> None:
        pass

    meta = SqlMeta(
        driver="mysql",
        host="h",
        port=3306,
        user="u",
        password="p",
        database="d",
        read_timeout=7.0,
    )
    assert _aiomysql_timeout_kwargs(legacy, meta) == {"read_timeout": 7.0, "write_timeout": 7.0}
    assert _aiomysql_timeout_kwargs(modern, meta) == {}


async def test_aiomysql_acquire_skips_ping_when_probe_disabled() -> None:
    """关闭探活后 aiomysql 借出连接不再执行 ping(reconnect=True)."""
    meta = SqlMeta(
        driver="mysql",
        host="h",
        port=3306,
        user="u",
        password="p",
        database="d",
        probe_on_checkout=False,
    )
    backend = _AiomysqlBackend(meta, logger=logging.getLogger("test.sql.aiomysql.probe"))

    class Conn:
        async def ping(self, reconnect: bool = False) -> None:
            raise AssertionError(f"不应探活: {reconnect}")

    class Context:
        async def __aenter__(self) -> Conn:
            return Conn()

        async def __aexit__(self, *exc: object) -> bool:
            return False

    class Pool:
        def acquire(self) -> Context:
            return Context()

    backend._pool = Pool()
    assert isinstance(await backend.acquire(), Conn)


async def test_aiomysql_broken_release_logs_pool_failure(caplog: pytest.LogCaptureFixture) -> None:
    """关闭坏连接后归还池失败时记录告警，不静默吞掉容量泄漏."""
    meta = SqlMeta(driver="mysql", host="h", port=3306, user="u", password="p", database="d")
    logger = logging.getLogger("test.sql.aiomysql.release")
    backend = _AiomysqlBackend(meta, logger=logger)

    class Conn:
        def close(self) -> None:
            pass

    class Pool:
        def release(self, conn: Any) -> None:
            raise RuntimeError("pool closed with secret=abc")

    backend._pool = Pool()
    with caplog.at_level(logging.WARNING, logger=logger.name):
        await backend.release(Conn(), broken=True)
    messages = [record.getMessage() for record in caplog.records if record.name == logger.name]
    assert messages
    # 只记录异常类型，不把可能含 DSN/口令的异常原文写进日志.
    assert all("secret=abc" not in message for message in messages)


def test_sync_sqlite_crud_and_transaction(tmp_path: Path) -> None:
    client = SqlClient(_meta(tmp_path / "sync.db"))
    try:
        client.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        assert client.execute("INSERT INTO t (v) VALUES (?)", ("a",)) == 1
        assert client.executemany("INSERT INTO t (v) VALUES (?)", [("b",), ("c",)]) == 2
        assert client.fetch_value("SELECT COUNT(*) FROM t") == 3
        assert client.fetch_one("SELECT v FROM t WHERE id = ?", (1,)) == {"v": "a"}
        assert client.fetch_one("SELECT v FROM t WHERE id = ?", (99,)) is None
        assert client.fetch_value("SELECT v FROM t WHERE id = ?", (99,), "none") == "none"
        assert client.fetch_all("SELECT v FROM t ORDER BY id", as_dict=False) == [
            ("a",),
            ("b",),
            ("c",),
        ]
        with client.transaction() as tx:
            tx.execute("INSERT INTO t (v) VALUES (?)", ("d",))
        assert client.fetch_value("SELECT COUNT(*) FROM t") == 4

        with pytest.raises(RuntimeError), client.transaction() as tx:
            tx.execute("INSERT INTO t (v) VALUES (?)", ("e",))
            raise RuntimeError("rollback")
        assert client.fetch_value("SELECT COUNT(*) FROM t") == 4
        assert client.ping()
    finally:
        client.close()
        client.close()
    assert client.closed


async def test_async_sqlite_crud_and_transaction(tmp_path: Path) -> None:
    client = SqlAsyncClient(_meta(tmp_path / "async.db"))
    try:
        await client.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        assert await client.execute("INSERT INTO t (v) VALUES (?)", ("a",)) == 1
        assert await client.fetch_value("SELECT COUNT(*) FROM t") == 1

        async with client.transaction() as tx:
            await tx.execute("INSERT INTO t (v) VALUES (?)", ("b",))
            assert await tx.fetch_value("SELECT COUNT(*) FROM t") == 2
        assert await client.fetch_value("SELECT COUNT(*) FROM t") == 2

        with pytest.raises(RuntimeError):
            async with client.transaction() as tx:
                await tx.execute("INSERT INTO t (v) VALUES (?)", ("c",))
                raise RuntimeError("rollback")
        assert await client.fetch_value("SELECT COUNT(*) FROM t") == 2
        assert await client.ping()
    finally:
        await client.aclose()
        await client.aclose()
    assert client.closed


def test_sync_fetch_rejects_duplicate_column_names(tmp_path: Path) -> None:
    """同名列转字典会静默丢列，必须在转换前拒绝并提示用别名."""
    client = SqlClient(_meta(tmp_path / "dup.db"))
    try:
        with pytest.raises(ClientOperationError, match="duplicate column names"):
            client.fetch_all("SELECT 1 AS id, 2 AS id")
        with pytest.raises(ClientOperationError, match="duplicate column names"):
            client.fetch_one("SELECT 1 AS id, 2 AS id")
        # 空结果同样拒绝：列歧义属于查询形状问题，与是否有行无关.
        with pytest.raises(ClientOperationError, match="duplicate column names"):
            client.fetch_all("SELECT 1 AS id, 2 AS id WHERE 0")
        with pytest.raises(ClientOperationError, match="duplicate column names"):
            client.fetch_one("SELECT 1 AS id, 2 AS id WHERE 0")
        # as_dict=False 保留位置语义，不受同名列影响.
        assert client.fetch_all("SELECT 1 AS id, 2 AS id", as_dict=False) == [(1, 2)]
        # 别名消歧后正常返回.
        assert client.fetch_one("SELECT 1 AS a_id, 2 AS b_id") == {"a_id": 1, "b_id": 2}
    finally:
        client.close()


async def test_async_fetch_rejects_duplicate_column_names(tmp_path: Path) -> None:
    """异步客户端与同步语义一致：同名列映射直接拒绝."""
    client = SqlAsyncClient(_meta(tmp_path / "dup_async.db"))
    try:
        with pytest.raises(ClientOperationError, match="duplicate column names"):
            await client.fetch_all("SELECT 1 AS id, 2 AS id")
        with pytest.raises(ClientOperationError, match="duplicate column names"):
            await client.fetch_one("SELECT 1 AS id, 2 AS id")
        assert await client.fetch_all("SELECT 1 AS id, 2 AS id", as_dict=False) == [(1, 2)]
        assert await client.fetch_one("SELECT 1 AS a_id, 2 AS b_id") == {"a_id": 1, "b_id": 2}
    finally:
        await client.aclose()


def test_sync_sqlite_file_uri_supports_shared_memory() -> None:
    """file: URI 必须以 uri=True 交给 sqlite3, 否则会被当成普通文件名."""
    meta = SqlMeta(
        driver="sqlite",
        database=_shared_memory_uri(),
        min_size=0,
        max_size=2,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )
    client = SqlClient(meta)
    try:
        client.execute("CREATE TABLE t (v TEXT)")
        client.execute("INSERT INTO t (v) VALUES (?)", ("a",))
        assert client.fetch_value("SELECT COUNT(*) FROM t") == 1
    finally:
        client.close()


async def test_async_sqlite_file_uri_supports_shared_memory() -> None:
    """异步驱动同样传 uri=True, 共享内存库可正常建表与查询."""
    meta = SqlMeta(
        driver="sqlite",
        database=_shared_memory_uri(),
        min_size=0,
        max_size=2,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )
    client = SqlAsyncClient(meta)
    try:
        await client.execute("CREATE TABLE t (v TEXT)")
        await client.execute("INSERT INTO t (v) VALUES (?)", ("a",))
        assert await client.fetch_value("SELECT COUNT(*) FROM t") == 1
    finally:
        await client.aclose()


def test_sync_write_retries_initial_pool_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """首次建池失败也走重试策略, 而不是直接放弃."""
    client = SqlClient(_retry_meta(tmp_path / "retry.db"))
    original = client._ensure_pool
    calls = 0

    def flaky() -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ClientConnectionError("transient")
        return original()

    monkeypatch.setattr(client, "_ensure_pool", flaky)
    try:
        client.execute("CREATE TABLE t (v TEXT)")
    finally:
        client.close()
    assert calls == 2


async def test_async_write_retries_initial_backend_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """异步写路径的首次建池同样在重试范围内."""
    client = SqlAsyncClient(_retry_meta(tmp_path / "aretry.db"))
    original = client._ensure_backend
    calls = 0

    async def flaky() -> Any:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ClientConnectionError("transient")
        return await original()

    monkeypatch.setattr(client, "_ensure_backend", flaky)
    try:
        await client.execute("CREATE TABLE t (v TEXT)")
    finally:
        await client.aclose()
    assert calls == 2


async def test_async_queue_backend_cancel_during_alive_check_releases_slot() -> None:
    """借出连接后探活被取消: 计数要回退, 连接离开队列后不能凭空消失."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )
    backend = _QueueAsyncBackend(meta, logger=logging.getLogger("test.sql.backend"))
    sentinel = object()
    backend._idle = [sentinel]
    backend._created = 1
    entered = asyncio.Event()

    async def never_alive(conn: Any) -> bool:
        entered.set()
        await asyncio.Event().wait()
        return True

    backend._alive = never_alive  # type: ignore[method-assign]
    task = asyncio.create_task(backend.acquire())
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert backend._created == 0
    assert backend._idle == []


async def test_async_sql_close_failure_keeps_backend() -> None:
    """异步关闭失败时保留后端引用, 恢复可重试状态."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )

    class FakeBackend:
        def __init__(self) -> None:
            self.fail = True

        async def close(self) -> None:
            if self.fail:
                raise RuntimeError("close failed")

    fake = FakeBackend()
    client = SqlAsyncClient(meta, backend=cast("Any", fake))
    with pytest.raises(RuntimeError):
        await client.aclose()
    assert client.closed is False
    assert client._backend is cast("Any", fake)
    fake.fail = False
    await client.aclose()
    assert client.closed is True
    assert client._backend is None


def test_sync_pool_close_wakes_waiter() -> None:
    """池关闭立即唤醒等待线程并报状态错误，而不是等满 pool_timeout."""
    pool = _SyncPool(
        object,
        alive=lambda conn: True,
        min_size=1,
        max_size=1,
        acquire_timeout=30,
        logger=logging.getLogger("test.sql.pool"),
    )
    held = pool.acquire()
    entered = threading.Event()
    errors: list[BaseException] = []

    def waiter() -> None:
        entered.set()
        try:
            pool.acquire()
        except BaseException as err:  # noqa: BLE001 - 边界处统一捕获并记录，避免异常穿透
            errors.append(err)

    thread = threading.Thread(target=waiter)
    thread.start()
    assert entered.wait(1)
    time.sleep(0.1)
    started = time.monotonic()
    pool.close()
    thread.join(2)
    assert not thread.is_alive()
    assert time.monotonic() - started < 1.0
    assert isinstance(errors[0], ClientStateError)
    pool.release(held, broken=True)


async def test_async_pool_close_wakes_waiter() -> None:
    """异步池关闭同样立即唤醒等待者."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=30,
    )
    backend = _QueueAsyncBackend(meta, logger=logging.getLogger("test.sql.async.pool"))
    backend._idle = []
    backend._created = 0

    async def connect() -> Any:
        return object()

    async def alive(conn: Any) -> bool:
        return True

    backend._connect = connect  # type: ignore[method-assign]
    backend._alive = alive  # type: ignore[method-assign]
    held = await backend.acquire()
    waiter = asyncio.create_task(backend.acquire())
    await asyncio.sleep(0.05)
    started = asyncio.get_running_loop().time()
    await backend.close()
    with pytest.raises(ClientStateError):
        await asyncio.wait_for(waiter, 2)
    assert asyncio.get_running_loop().time() - started < 1.0
    await backend.release(held, broken=True)


async def test_async_backend_start_failure_resets_state() -> None:
    """预建连接失败后清空半初始化状态，重新启动或借用不会看到脏计数."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=1,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )

    class FailingBackend(_QueueAsyncBackend):
        def _require_driver(self) -> None:
            pass

        async def _connect(self) -> Any:
            raise RuntimeError("boom")

    backend = FailingBackend(meta, logger=logging.getLogger("test.sql.start"))
    with pytest.raises(RuntimeError, match="boom"):
        await backend.start()
    assert backend._idle is None
    assert backend._created == 0
    with pytest.raises(ClientStateError, match="not started"):
        await backend.acquire()


async def test_async_pool_create_failure_reclaims_slot_without_waiting_for_lock() -> None:
    """建连失败后的槽位回收不得依赖池锁，否则等待锁时被取消会永久泄漏容量."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=1,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )
    connect_started = asyncio.Event()
    connect_release = asyncio.Event()

    class FailingBackend(_QueueAsyncBackend):
        def _require_driver(self) -> None:
            pass

        async def _connect(self) -> Any:
            connect_started.set()
            await connect_release.wait()
            raise RuntimeError("boom")

    backend = FailingBackend(meta, logger=logging.getLogger("test.sql.cancel"))
    backend._idle = []
    backend._created = 0
    task = asyncio.create_task(backend.acquire())
    await asyncio.wait_for(connect_started.wait(), timeout=2.0)
    await backend._lock.acquire()
    try:
        connect_release.set()
        # 旧实现会在锁外先等 `self._lock` 再扣减槽位；测试持有锁时应立即失败（原始异常），
        # 而不是卡在锁上直到被取消、把 `_created` 永久留在 1.
        with pytest.raises(RuntimeError, match="boom"):
            await asyncio.wait_for(task, 1.0)
    finally:
        backend._lock.release()
    assert backend._created == 0


async def test_release_backend_keeps_primary_exception() -> None:
    """finally 中归还连接失败时，调用点显式抑制，不能覆盖正在传播的业务异常."""

    class FailingBackend:
        async def release(self, conn: Any, *, broken: bool = False) -> None:
            raise RuntimeError("release failed")

    async def run() -> None:
        async def failing() -> None:
            raise ValueError("primary")

        try:
            await failing()
        finally:
            # 真实调用点都在 finally 中归还连接；归还失败不能覆盖正在展开的异常.
            await _release_backend(
                cast("Any", FailingBackend()),
                object(),
                broken=False,
                suppress_errors=True,
            )

    with pytest.raises(ValueError, match="primary"):
        await run()


async def test_release_backend_propagates_failure_on_success_path() -> None:
    """操作成功时归还失败必须上抛，不能只留一条日志."""

    class FailingBackend:
        async def release(self, conn: Any, *, broken: bool = False) -> None:
            raise RuntimeError("release failed")

    async def run() -> None:
        await _release_backend(cast("Any", FailingBackend()), object(), broken=False)

    with pytest.raises(RuntimeError, match="release failed"):
        await run()


def test_sync_pool_start_failure_closes_created_connections() -> None:
    """预建连接中途失败时，已建好的连接全部关闭，不留下半初始化池."""
    created: list[object] = []
    closed: list[object] = []

    class Conn:
        def __init__(self) -> None:
            created.append(self)

        def close(self) -> None:
            closed.append(self)

    def factory() -> Conn:
        if len(created) == 2:
            raise RuntimeError("third connect fails")
        return Conn()

    with pytest.raises(RuntimeError, match="third"):
        _SyncPool(
            factory,
            alive=lambda conn: True,
            min_size=3,
            max_size=3,
            acquire_timeout=1,
            logger=logging.getLogger("test.sql.pool.start"),
        )
    assert len(created) == 2
    assert closed == created


def test_sync_pool_factory_failure_releases_reserved_slot() -> None:
    """建连失败必须归还预留槽位，否则后续请求会永久少一个名额."""
    attempts = 0

    def factory() -> object:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("boom")
        return object()

    pool = _SyncPool(
        factory,
        alive=lambda conn: True,
        min_size=0,
        max_size=1,
        acquire_timeout=1,
        logger=logging.getLogger("test.sql.pool.factory"),
    )
    with pytest.raises(RuntimeError, match="boom"):
        pool.acquire()
    assert pool.size == 0
    conn = pool.acquire()
    assert pool.size == 1
    pool.release(conn)
    pool.close()
    assert pool.size == 0


def test_sync_pool_broken_release_closes_connection() -> None:
    """坏连接归还时直接关闭并扣减计数."""
    closed: list[object] = []

    class Conn:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True
            closed.append(self)

    pool = _SyncPool(
        Conn,
        alive=lambda conn: True,
        min_size=1,
        max_size=1,
        acquire_timeout=1,
        logger=logging.getLogger("test.sql.pool.broken"),
    )
    conn = pool.acquire()
    pool.release(conn, broken=True)
    assert closed == [conn]
    assert pool.size == 0
    pool.close()
    pool.close()


async def test_async_backend_rejects_restart_after_close() -> None:
    """关闭后的后端不能再启动，否则新建连接没有清理路径."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=1,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )

    class NoopBackend(_QueueAsyncBackend):
        def _require_driver(self) -> None:
            pass

        async def _connect(self) -> Any:
            raise AssertionError("关闭后的后端不应再建立连接")

    backend = NoopBackend(meta, logger=logging.getLogger("test.sql.restart"))
    backend._closed = True
    with pytest.raises(ClientStateError, match="is closed"):
        await backend.start()
    assert backend._idle is None
    assert backend._created == 0


async def test_async_backend_connect_failure_releases_reserved_slot() -> None:
    """异步建连失败同样归还槽位，下一次 acquire 可正常新建."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )
    backend = _QueueAsyncBackend(meta, logger=logging.getLogger("test.sql.async.factory"))
    backend._idle = []
    backend._created = 0
    attempts = 0

    async def connect() -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("boom")
        return object()

    backend._connect = connect  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="boom"):
        await backend.acquire()
    assert backend._created == 0
    conn = await backend.acquire()
    assert backend._created == 1
    await backend.release(conn, broken=True)
    assert backend._created == 0


def test_sqlite_connect_failure_closes_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """SQLite 初始化 PRAGMA 失败时必须关闭刚打开的连接."""

    class FakeCursor:
        def close(self) -> None:
            pass

        def fetchone(self) -> tuple[int]:
            return (1,)

    class FakeConn:
        def __init__(self) -> None:
            self.closed = False
            self.row_factory: Any = None

        def execute(self, sql: str, *args: Any) -> FakeCursor:
            if "journal_mode" in sql:
                raise RuntimeError("PRAGMA unsupported")
            return FakeCursor()

        def close(self) -> None:
            self.closed = True

    fake = FakeConn()
    monkeypatch.setattr(sqlite3, "connect", lambda *args, **kwargs: fake)
    meta = SqlMeta(driver="sqlite", database=":memory:", max_size=1, sqlite_journal_mode="wal")
    with pytest.raises(RuntimeError, match="PRAGMA"):
        _connect_sync(meta)
    assert fake.closed is True


async def test_aiomysql_start_cancellation_closes_abandoned_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """建池被取消时，后台建好的池必须关闭，不能失去引用."""
    aiomysql = pytest.importorskip("aiomysql")
    meta = SqlMeta(
        driver="mysql",
        database="d",
        host="h",
        port=3306,
        user="u",
        password="p",
        min_size=0,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )
    entered = asyncio.Event()
    release = asyncio.Event()

    class FakePool:
        def __init__(self) -> None:
            self.closed = False
            self.waited = False

        def close(self) -> None:
            self.closed = True

        async def wait_closed(self) -> None:
            self.waited = True

    fake = FakePool()

    async def fake_create_pool(**kwargs: Any) -> Any:
        entered.set()
        await release.wait()
        return fake

    monkeypatch.setattr(aiomysql, "create_pool", fake_create_pool)
    backend = _AiomysqlBackend(meta, logger=logging.getLogger("test.sql.mysql"))
    task = asyncio.create_task(backend.start())
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert fake.closed is False
    release.set()
    for _ in range(10):
        await asyncio.sleep(0)
    assert fake.closed is True
    assert fake.waited is True


def test_sync_transaction_pool_exhaustion_does_not_open_circuit() -> None:
    """事务取连接时的本地池压力不是后端故障，不能熔断健康数据库."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = SqlClient(meta)

    def exhausted(operation: str) -> Any:
        raise ClientPoolExhaustedError(f"{operation}: pool")

    client._acquire_with_retry = exhausted  # type: ignore[method-assign]
    try:
        with pytest.raises(ClientPoolExhaustedError), client.transaction():
            pass
        assert client.breaker.state is CircuitState.CLOSED
        assert client.breaker.snapshot()["failures"] == 0
    finally:
        client.close()


async def test_async_transaction_pool_exhaustion_does_not_open_circuit() -> None:
    """异步事务同样把池耗尽当作本地压力，而不是后端失败."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = SqlAsyncClient(meta)

    async def exhausted(operation: str) -> Any:
        raise ClientPoolExhaustedError(f"{operation}: pool")

    client._acquire_with_retry = exhausted  # type: ignore[method-assign]
    try:
        with pytest.raises(ClientPoolExhaustedError):
            async with client.transaction():
                pass
        assert client.breaker.state is CircuitState.CLOSED
    finally:
        await client.aclose()


async def test_async_queue_backend_close_is_retryable_after_cancellation() -> None:
    """关闭被取消后保留待关闭连接，重试 close() 能真正清理完."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        connect_timeout=5,
        read_timeout=5,
        pool_timeout=1,
    )
    backend = _QueueAsyncBackend(meta, logger=logging.getLogger("test.sql.close.retry"))
    block = [True]
    entered = asyncio.Event()
    closed: list[int] = []

    class Conn:
        def __init__(self, index: int) -> None:
            self.index = index

        async def close(self) -> None:
            if block[0]:
                entered.set()
                await asyncio.Event().wait()
            closed.append(self.index)

    backend._idle = [Conn(0), Conn(1), Conn(2)]
    backend._created = 3
    task = asyncio.create_task(backend.close())
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert backend._pending_close is not None
    assert len(backend._pending_close) == 3

    block[0] = False
    await backend.close()
    assert sorted(closed) == [0, 1, 2]
    assert backend._pending_close is None
    assert backend._created == 0


async def test_aiomysql_connect_timeout_is_not_reported_as_pool_exhaustion() -> None:
    """驱动建连超时表示后端不可达，应映射为连接超时而不是本地池压力."""
    meta = SqlMeta(
        driver="mysql",
        database="x",
        host="h",
        port=3306,
        user="u",
        password="",
        min_size=0,
        max_size=1,
        connect_timeout=1,
        read_timeout=5,
        pool_timeout=1,
    )

    class Context:
        async def __aenter__(self) -> Any:
            raise TimeoutError("connect timed out")

        async def __aexit__(self, *args: object) -> bool:
            return False

    class Pool:
        def acquire(self) -> Context:
            return Context()

    backend = _AiomysqlBackend(meta, logger=logging.getLogger("test.sql.mysql.timeout"))
    backend._pool = Pool()
    with pytest.raises(ClientTimeoutError, match="connecting"):
        await backend.acquire()


@pytest.mark.parametrize(
    "database",
    ["file::memory:", "file:private?mode=memory", "file::memory:?mode=memory", "file:/%3Amemory%3A"],
)
def test_sql_meta_rejects_private_in_memory_uri(database: str) -> None:
    """私有内存 URI 的每条连接都是独立数据库，不能进入多连接池."""
    with pytest.raises(ClientConfigError, match="cache=shared"):
        SqlMeta(driver="sqlite", database=database, min_size=2, max_size=2)


@pytest.mark.parametrize("database", ["file:shared?mode=memory&cache=shared", "file::memory:?cache=shared"])
def test_sql_meta_allows_shared_in_memory_uri(database: str) -> None:
    """显式共享缓存的内存 URI 才能安全跨连接复用."""
    assert SqlMeta(driver="sqlite", database=database, min_size=2, max_size=2).database == database


async def test_aiomysql_slow_connect_uses_connect_timeout_classification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """池未满时的慢建连必须按后端超时处理，不能误报本地池耗尽."""
    pytest.importorskip("aiomysql")
    import aiomysql.pool

    async def slow_connect(**kwargs: Any) -> Any:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(aiomysql.pool, "connect", slow_connect)
    meta = SqlMeta(
        driver="mysql",
        host="h",
        port=3306,
        user="u",
        password="p",
        database="d",
        min_size=0,
        max_size=1,
        pool_timeout=0.5,
        connect_timeout=0.01,
    )
    backend = _AiomysqlBackend(meta, logger=logging.getLogger("test.sql.mysql.slow_connect"))
    await backend.start()
    try:
        with pytest.raises(ClientTimeoutError, match="connecting"):
            await backend.acquire()
    finally:
        await backend.close()


async def test_aiomysql_saturated_pool_uses_pool_timeout_classification() -> None:
    """池已满且无建连任务时，超时仍属于本地排队压力."""

    class Context:
        async def __aenter__(self) -> Any:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

        async def __aexit__(self, *args: object) -> bool:
            return False

    class Pool:
        size = 1
        freesize = 0
        maxsize = 1
        _acquiring = 0

        def acquire(self) -> Context:
            return Context()

    meta = SqlMeta(
        driver="mysql",
        host="h",
        port=3306,
        user="u",
        password="p",
        database="d",
        min_size=0,
        max_size=1,
        pool_timeout=0.01,
        connect_timeout=1,
    )
    backend = _AiomysqlBackend(meta, logger=logging.getLogger("test.sql.mysql.saturated"))
    backend._pool = Pool()
    with pytest.raises(ClientPoolExhaustedError):
        await backend.acquire()


async def test_async_close_is_single_flight_and_stays_closing_after_cancel() -> None:
    """关闭取消后保持 closing，后续调用等待同一关闭任务且不能误报可用."""
    meta = SqlMeta(driver="sqlite", database=":memory:", min_size=0, max_size=1)
    entered = asyncio.Event()
    release = asyncio.Event()

    class BlockingBackend:
        def __init__(self) -> None:
            self.close_calls = 0

        async def close(self) -> None:
            self.close_calls += 1
            entered.set()
            await release.wait()

    backend = BlockingBackend()
    client = SqlAsyncClient(meta, backend=cast("Any", backend))
    first = asyncio.create_task(client.aclose())
    await entered.wait()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert client.closing is True
    assert client.closed is False
    assert client.started is False
    with pytest.raises(ClientStateError, match="closing"):
        await client.start()

    second = asyncio.create_task(client.aclose())
    await asyncio.sleep(0)
    assert second.done() is False
    assert backend.close_calls == 1
    release.set()
    await second
    assert client.closed is True
    assert client.closing is False
    assert client._backend is None


def test_sync_transaction_rollback_base_exception_discards_connection() -> None:
    """回滚被中断时连接状态未知，必须丢弃而不能回到空闲池."""
    closed: list[bool] = []

    class Cursor:
        def close(self) -> None:
            pass

    class Conn:
        def execute(self, sql: str) -> Cursor:
            return Cursor()

        def rollback(self) -> None:
            raise KeyboardInterrupt

        def close(self) -> None:
            closed.append(True)

    meta = SqlMeta(driver="sqlite", database=":memory:", min_size=0, max_size=1)
    conn = Conn()
    pool = _SyncPool(
        lambda: conn,
        alive=lambda current: True,
        min_size=0,
        max_size=1,
        acquire_timeout=1,
        logger=logging.getLogger("test.sql.rollback.interrupt"),
    )
    client = SqlClient(meta, pool=pool)
    with pytest.raises(KeyboardInterrupt), client.transaction():
        raise ValueError("body failed")
    assert pool.size == 0
    assert pool._idle == []
    assert closed == [True]


async def test_async_child_task_recovers_after_parent_transaction_ends() -> None:
    """子任务复制的过期事务上下文不能永久阻塞后续客户端调用."""
    client = SqlAsyncClient(SqlMeta(driver="sqlite", database=":memory:", min_size=0, max_size=1))
    ready = asyncio.Event()

    async def worker() -> int:
        await ready.wait()
        return cast("int", await client.fetch_value("SELECT 1"))

    try:
        async with client.transaction():
            task = asyncio.create_task(worker())
        ready.set()
        assert await task == 1
    finally:
        await client.aclose()


def test_sync_rollback_failure_records_circuit_failure() -> None:
    """事务体是业务错误但回滚失败时，熔断器仍须记录后端故障."""

    class Cursor:
        def close(self) -> None:
            pass

    class Conn:
        def execute(self, sql: str) -> Cursor:
            return Cursor()

        def rollback(self) -> None:
            raise ConnectionError("lost during rollback")

        def close(self) -> None:
            pass

    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        circuit=CircuitConfig(failure_threshold=1),
    )
    pool = _SyncPool(
        Conn,
        alive=lambda current: True,
        min_size=0,
        max_size=1,
        acquire_timeout=1,
        logger=logging.getLogger("test.sql.rollback.failure"),
    )
    client = SqlClient(meta, pool=pool)
    with pytest.raises(ValueError, match="body failed"), client.transaction():
        raise ValueError("body failed")
    assert client.breaker.state is CircuitState.OPEN


async def test_async_rollback_failure_records_circuit_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """异步事务的回滚失败同样不能因业务异常而被记为熔断成功."""
    meta = SqlMeta(
        driver="sqlite",
        database=":memory:",
        min_size=0,
        max_size=1,
        circuit=CircuitConfig(failure_threshold=1),
    )
    client = SqlAsyncClient(meta)
    try:
        await client.start()
        backend = client._backend
        assert backend is not None

        async def fail_rollback(conn: Any) -> None:
            raise ConnectionError("lost during rollback")

        monkeypatch.setattr(backend, "rollback", fail_rollback)
        with pytest.raises(ValueError, match="body failed"):
            async with client.transaction():
                raise ValueError("body failed")
        assert client.breaker.state is CircuitState.OPEN
    finally:
        await client.aclose()


def test_sqlite_locked_is_operation_error_not_connection_error() -> None:
    """database is locked 是并发争用而非连接损坏, 不能重试/丢弃连接/计入熔断."""
    mapped = _map_error(sqlite3.OperationalError("database is locked"), "execute")
    assert isinstance(mapped, ClientOperationError)
    assert not isinstance(mapped, ClientConnectionError)


def test_postgres_statement_timeout_maps_to_client_timeout() -> None:
    """PostgreSQL statement_timeout 的 SQLSTATE 57014 必须保留超时分类."""
    psycopg = pytest.importorskip("psycopg")
    err = psycopg.errors.QueryCanceled("canceling statement due to statement timeout")
    mapped = _map_error(err, "fetch_all")
    assert isinstance(mapped, ClientTimeoutError)
    assert not isinstance(mapped, ClientPoolExhaustedError)
