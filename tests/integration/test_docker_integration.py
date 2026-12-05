"""基于 docker compose 的端到端接口验证.

默认跳过；执行前先启动 `docker-compose.yml` 中的服务，并设置 `OMNIUTILS_VERIFY_DOCKER=1`.
端口与凭据都可用环境变量覆盖，默认值对应 compose 文件里的宿主机映射.
"""

from __future__ import annotations

import asyncio
import os
import socket
import sys
import threading
import time
import uuid
from dataclasses import replace
from typing import Any, cast
from urllib.parse import urlsplit

import pytest

from omniutils.cache import AsyncTieredCache, TieredCache
from omniutils.client.errors import ClientResponseError, ClientStateError
from omniutils.client.httpx import HttpxAsyncClient, HttpxClient, HttpxMeta
from omniutils.client.observe import StatsObserver
from omniutils.client.rds import (
    AsyncRedisDistributedLimiter,
    AsyncRedisSeenStore,
    AsyncRedisStore,
    RdsAsyncClient,
    RdsClient,
    RdsMeta,
    RedisDistributedLimiter,
    RedisSeenStore,
    RedisStore,
)
from omniutils.client.rds.guard import RedisTaskGuard
from omniutils.client.resilience import RetryPolicy
from omniutils.client.rmq import (
    RetryTopology,
    RmqAsyncClient,
    RmqClient,
    RmqMessage,
    RmqMeta,
)
from omniutils.client.sql import (
    PgSqlAsyncClient,
    PgSqlClient,
    PgSqlMeta,
    SqlAsyncClient,
    SqlClient,
    SqlMeta,
)
from omniutils.infra import TTLCache

pytestmark = pytest.mark.docker


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _env_int(name: str, default: int) -> int:
    return int(_env(name, str(default)))


def _unique(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:10]}"


def _http_url() -> str:
    return _env("OMNIUTILS_HTTP_URL", "http://127.0.0.1:18080")


def _http_meta() -> HttpxMeta:
    return HttpxMeta(
        base_url=_http_url(),
        timeout=5.0,
        connect_timeout=2.0,
        trust_env=False,
        retry=RetryPolicy(attempts=2, base_delay=0.0, backoff=1.0, max_delay=0.0, jitter=0.0),
    )


def _wait_http_ready(timeout: float = 30.0) -> None:
    parsed = urlsplit(_http_url())
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise AssertionError(f"HTTP 测试服务 {host}:{port} 在 {timeout:g} 秒内未就绪")


def _rds_meta() -> RdsMeta:
    return RdsMeta(
        host=_env("OMNIUTILS_REDIS_HOST", "127.0.0.1"),
        port=_env_int("OMNIUTILS_REDIS_PORT", 16379),
        db=0,
        password=_env("OMNIUTILS_REDIS_PASSWORD", ""),
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
    )


def _rds_binary_meta() -> RdsMeta:
    """缓存适配器要求二进制安全，关闭响应解码以支持任意字节值."""
    meta = _rds_meta()
    return replace(meta, decode_responses=False)


def _rmq_meta() -> RmqMeta:
    return RmqMeta(
        host=_env("OMNIUTILS_RMQ_HOST", "127.0.0.1"),
        port=_env_int("OMNIUTILS_RMQ_PORT", 15673),
        user=_env("OMNIUTILS_RMQ_USER", "omniutils"),
        password=_env("OMNIUTILS_RMQ_PASSWORD", "omniutils"),
        heartbeat=10,
        connection_timeout=5.0,
    )


def _mysql_meta() -> SqlMeta:
    return SqlMeta(
        driver="mysql",
        host=_env("OMNIUTILS_MYSQL_HOST", "127.0.0.1"),
        port=_env_int("OMNIUTILS_MYSQL_PORT", 13306),
        user=_env("OMNIUTILS_MYSQL_USER", "omniutils"),
        password=_env("OMNIUTILS_MYSQL_PASSWORD", "omniutils"),
        database=_env("OMNIUTILS_MYSQL_DB", "omniutils"),
        min_size=1,
        max_size=2,
        connect_timeout=5.0,
        read_timeout=5.0,
        pool_timeout=5.0,
    )


def _pg_meta() -> PgSqlMeta:
    return PgSqlMeta(
        host=_env("OMNIUTILS_PG_HOST", "127.0.0.1"),
        port=_env_int("OMNIUTILS_PG_PORT", 15432),
        user=_env("OMNIUTILS_PG_USER", "omniutils"),
        password=_env("OMNIUTILS_PG_PASSWORD", "omniutils"),
        database=_env("OMNIUTILS_PG_DB", "omniutils"),
        min_size=1,
        max_size=2,
        connect_timeout=5.0,
        read_timeout=5.0,
        pool_timeout=5.0,
        ssl_mode="disable",
    )


def test_http_sync_flow() -> None:
    """同步 HTTP: 查询、JSON 请求体、状态码映射、流式响应、注册表与观测."""
    _wait_http_ready()
    client = HttpxClient.open(_http_meta(), name="verify-http-sync")
    observer = StatsObserver()
    client.set_observer(observer)
    try:
        assert HttpxClient.lookup("verify-http-sync") is client
        assert HttpxClient.health_all(timeout=2)["verify-http-sync"] is True

        payload = client.get("/get", params={"q": "omni"}).json()
        assert payload["args"] == {"q": ["omni"]}
        assert client.post("/post", json={"a": 1}).json()["json"] == {"a": 1}

        with pytest.raises(ClientResponseError):
            client.get("/status/404")

        chunks: list[bytes] = []
        with client.stream("GET", "/stream/3") as response:
            chunks.extend(cast("Any", response).iter_bytes())
        assert b"".join(chunks)

        events = cast("dict[str, Any]", observer.snapshot())["events"]
        assert any(event["outcome"] == "success" and event["count"] >= 1 for event in events)
    finally:
        HttpxClient.close_named("verify-http-sync")


async def test_http_async_flow() -> None:
    """异步 HTTP: 查询、POST、流式响应、注册表与健康检查."""
    _wait_http_ready()
    client = await HttpxAsyncClient.open(_http_meta(), name="verify-http-async")
    try:
        assert HttpxAsyncClient.lookup("verify-http-async") is client
        assert (await HttpxAsyncClient.health_all())["verify-http-async"] is True

        payload = (await client.get("/get", params={"q": "async"})).json()
        assert payload["args"] == {"q": ["async"]}
        assert (await client.post("/post", json={"b": 2})).json()["json"] == {"b": 2}

        chunks: list[bytes] = []
        async with client.stream("GET", "/stream/2") as response:
            chunks.extend([chunk async for chunk in response.aiter_bytes()])
        assert b"".join(chunks)
    finally:
        await HttpxAsyncClient.aclose_named("verify-http-async")


def test_redis_sync_flow() -> None:
    """同步 Redis: 字符串、计数、Hash、JSON、过期、注册表与健康检查."""
    client = RdsClient.open(_rds_meta(), name="verify-redis-sync")
    key = _unique("omni:verify")
    try:
        assert RdsClient.lookup("verify-redis-sync") is client
        assert client.set(key, "value", expire=30) is True
        assert client.get(key) == "value"
        assert client.exists(key) is True
        assert client.incr(f"{key}:counter") == 1
        assert client.hset(f"{key}:hash", "field", "v") == 1
        assert client.hget(f"{key}:hash", "field") == "v"
        assert client.hgetall(f"{key}:hash") == {"field": "v"}
        assert client.set_json(f"{key}:json", {"a": [1, 2]}) is True
        assert client.get_json(f"{key}:json") == {"a": [1, 2]}
        assert client.expire(key, 10) is True
        assert client.ping() is True
        assert RdsClient.health_all(timeout=3)["verify-redis-sync"] is True
    finally:
        RdsClient.close_named("verify-redis-sync")
        with pytest.raises(ClientStateError):
            RdsClient.lookup("verify-redis-sync")


async def test_redis_async_flow() -> None:
    """异步 Redis: 与同步版本覆盖同一组命令."""
    client = await RdsAsyncClient.open(_rds_meta(), name="verify-redis-async")
    key = _unique("omni:verify")
    try:
        assert RdsAsyncClient.lookup("verify-redis-async") is client
        assert await client.set(key, "async", expire=30) is True
        assert await client.get(key) == "async"
        assert await client.incr(f"{key}:counter") == 1
        assert await client.hset(f"{key}:hash", "field", "v") == 1
        assert await client.hgetall(f"{key}:hash") == {"field": "v"}
        assert await client.set_json(f"{key}:json", [1, 2, 3]) is True
        assert await client.get_json(f"{key}:json") == [1, 2, 3]
        assert await client.ping() is True
        assert (await RdsAsyncClient.health_all())["verify-redis-async"] is True
    finally:
        await RdsAsyncClient.aclose_named("verify-redis-async")


def _get_message(client: RmqClient, queue: str, *, timeout: float = 5.0) -> RmqMessage | None:
    """有界轮询一条消息，供无消费者场景使用."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = client.get(queue, auto_ack=False)
        if message is not None:
            return message
        time.sleep(0.05)
    return None


def _exercise_sync_sql(client: SqlClient, table: str, ddl: str) -> None:
    client.execute(ddl)
    assert client.execute(f"INSERT INTO {table} (v) VALUES (%s)", ("a",)) == 1  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert client.executemany(f"INSERT INTO {table} (v) VALUES (%s)", [("b",), ("c",)]) == 2  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert client.fetch_value(f"SELECT COUNT(*) FROM {table}") == 3  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    row = client.fetch_one(f"SELECT v FROM {table} WHERE id = %s", (1,))  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert row is not None and row["v"] == "a"
    with pytest.raises(RuntimeError), client.transaction() as tx:
        tx.execute(f"INSERT INTO {table} (v) VALUES (%s)", ("rollback",))  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
        raise RuntimeError("rollback")
    assert client.fetch_value(f"SELECT COUNT(*) FROM {table}") == 3  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    with client.transaction() as tx:
        tx.execute(f"INSERT INTO {table} (v) VALUES (%s)", ("d",))  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert client.fetch_value(f"SELECT COUNT(*) FROM {table}") == 4  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert client.ping() is True


async def _exercise_async_sql(client: SqlAsyncClient, table: str, ddl: str) -> None:
    await client.execute(ddl)
    assert await client.execute(f"INSERT INTO {table} (v) VALUES (%s)", ("a",)) == 1  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert await client.executemany(f"INSERT INTO {table} (v) VALUES (%s)", [("b",), ("c",)]) == 2  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert await client.fetch_value(f"SELECT COUNT(*) FROM {table}") == 3  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    row = await client.fetch_one(f"SELECT v FROM {table} WHERE id = %s", (1,))  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert row is not None and row["v"] == "a"
    with pytest.raises(RuntimeError):
        async with client.transaction() as tx:
            await tx.execute(f"INSERT INTO {table} (v) VALUES (%s)", ("rollback",))  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
            raise RuntimeError("rollback")
    assert await client.fetch_value(f"SELECT COUNT(*) FROM {table}") == 3  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    async with client.transaction() as tx:
        await tx.execute(f"INSERT INTO {table} (v) VALUES (%s)", ("d",))  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert await client.fetch_value(f"SELECT COUNT(*) FROM {table}") == 4  # noqa: S608 - 表名来自测试夹具，值仍走参数绑定
    assert await client.ping() is True


def test_mysql_sync_flow() -> None:
    """同步 MySQL: CRUD、批量写入、事务回滚/提交、健康检查."""
    client = SqlClient.open(_mysql_meta(), name="verify-mysql-sync")
    table = _unique("omni_mysql")
    try:
        _exercise_sync_sql(client, table, f"CREATE TABLE {table} (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(64))")
        assert SqlClient.health_all(timeout=3)["verify-mysql-sync"] is True
        assert SqlClient.lookup("verify-mysql-sync") is client
    finally:
        client.execute(f"DROP TABLE IF EXISTS {table}")
        SqlClient.close_named("verify-mysql-sync")


async def test_mysql_async_flow() -> None:
    """异步 MySQL: 与同步版本覆盖同一组操作."""
    client = await SqlAsyncClient.open(_mysql_meta(), name="verify-mysql-async")
    table = _unique("omni_mysql")
    try:
        await _exercise_async_sql(
            client,
            table,
            f"CREATE TABLE {table} (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(64))",
        )
        assert (await SqlAsyncClient.health_all())["verify-mysql-async"] is True
        assert SqlAsyncClient.lookup("verify-mysql-async") is client
    finally:
        await client.execute(f"DROP TABLE IF EXISTS {table}")
        await SqlAsyncClient.aclose_named("verify-mysql-async")


def test_postgres_sync_flow() -> None:
    """同步 PostgreSQL: CRUD、批量写入、事务回滚/提交、健康检查."""
    client = PgSqlClient.open(_pg_meta(), name="verify-pg-sync")
    table = _unique("omni_pg")
    try:
        _exercise_sync_sql(client, table, f"CREATE TABLE {table} (id SERIAL PRIMARY KEY, v VARCHAR(64))")
        assert PgSqlClient.health_all(timeout=3)["verify-pg-sync"] is True
        assert PgSqlClient.lookup("verify-pg-sync") is client
    finally:
        client.execute(f"DROP TABLE IF EXISTS {table}")
        PgSqlClient.close_named("verify-pg-sync")


def test_postgres_async_flow() -> None:
    """异步 PostgreSQL: Windows 下 psycopg 不支持 ProactorEventLoop, 显式使用 Selector."""

    async def flow() -> None:
        client = await PgSqlAsyncClient.open(_pg_meta(), name="verify-pg-async")
        table = _unique("omni_pg")
        try:
            await _exercise_async_sql(
                client,
                table,
                f"CREATE TABLE {table} (id SERIAL PRIMARY KEY, v VARCHAR(64))",
            )
            assert (await PgSqlAsyncClient.health_all())["verify-pg-async"] is True
            assert PgSqlAsyncClient.lookup("verify-pg-async") is client
        finally:
            await client.execute(f"DROP TABLE IF EXISTS {table}")
            await PgSqlAsyncClient.aclose_named("verify-pg-async")

    if sys.platform == "win32":
        asyncio.run(flow(), loop_factory=asyncio.SelectorEventLoop)
    else:
        asyncio.run(flow())


def test_rabbitmq_sync_flow() -> None:
    """同步 RabbitMQ: 声明队列、发布、get + ack、阻塞消费、健康检查."""
    client = RmqClient.open(_rmq_meta(), name="verify-rmq-sync")
    queue = _unique("omni_rmq")
    consume_queue = _unique("omni_rmq_consume")
    try:
        assert RmqClient.lookup("verify-rmq-sync") is client
        assert client.declare_queue(queue, durable=False, auto_delete=True) == queue
        client.publish(b"hello", routing_key=queue, persistent=False)
        message = None
        for _ in range(100):
            message = client.get(queue, auto_ack=False)
            if message is not None:
                break
            time.sleep(0.05)
        assert message is not None
        assert message.body == b"hello"
        client.ack(message)

        client.declare_queue(consume_queue, durable=False, auto_delete=True)
        client.publish(b"consume-me", routing_key=consume_queue, persistent=False)
        bodies: list[bytes] = []
        consumed = threading.Event()

        def handler(message: Any) -> None:
            bodies.append(message.body)
            consumed.set()
            # 必须由消费线程自己停止消费循环.
            client.stop_consuming()

        client.consume(consume_queue, handler)
        assert consumed.is_set()
        assert bodies == [b"consume-me"]
        assert client.ping() is True
        assert RmqClient.health_all(timeout=3)["verify-rmq-sync"] is True
    finally:
        RmqClient.close_named("verify-rmq-sync")


def test_redis_tools_sync_flow() -> None:
    """真实 Redis: 分布式限流、两级缓存、去重存储与任务守卫."""
    client = RdsClient.open(_rds_binary_meta(), name="verify-redis-tools-sync")
    suffix = _unique("omni_tools")
    try:
        limiter = RedisDistributedLimiter(
            client,
            capacity=2,
            refill_rate=0.001,
            namespace=f"omni:limit:{suffix}",
        )
        assert limiter.try_acquire("tenant") == 0.0
        assert limiter.try_acquire("tenant") == 0.0
        assert limiter.try_acquire("tenant") > 0

        cache = TieredCache(
            local=TTLCache(maxsize=16, ttl=None),
            remote=RedisStore(client),
            local_ttl=60.0,
            remote_ttl=30.0,
        )
        blob_key = f"{suffix}:blob"
        assert cache.get_or_load(blob_key, lambda key: b"payload") == b"payload"
        cache.invalidate(blob_key)
        assert cache.get_or_load(blob_key, lambda key: b"refreshed") == b"refreshed"
        cache.invalidate(blob_key)

        seen = RedisSeenStore(client)
        seen_key = f"{suffix}:seen"
        assert seen.add_once(seen_key, 30.0) is True
        assert seen.add_once(seen_key, 30.0) is False
        seen.discard(seen_key)
        assert seen.add_once(seen_key, 30.0) is True

        guard = RedisTaskGuard(client, ttl=10, key_prefix=f"{suffix}:guard:")
        other = RedisTaskGuard(client, ttl=10, key_prefix=f"{suffix}:guard:")
        assert guard.acquire("job") is True
        assert other.acquire("job") is False
        guard.release("job")
        assert other.acquire("job") is True
        other.release("job")
    finally:
        RdsClient.close_named("verify-redis-tools-sync")


async def test_redis_tools_async_flow() -> None:
    """真实 Redis: 异步分布式限流、两级缓存与去重存储."""
    client = await RdsAsyncClient.open(_rds_binary_meta(), name="verify-redis-tools-async")
    suffix = _unique("omni_tools")
    try:
        limiter = AsyncRedisDistributedLimiter(
            client,
            capacity=1,
            refill_rate=0.001,
            namespace=f"omni:limit:{suffix}",
        )
        assert await limiter.try_acquire("tenant") == 0.0
        assert await limiter.try_acquire("tenant") > 0

        cache = AsyncTieredCache(
            local=TTLCache(maxsize=16, ttl=None),
            remote=AsyncRedisStore(client),
            local_ttl=60.0,
            remote_ttl=30.0,
        )
        blob_key = f"{suffix}:blob"

        async def loader(key: str) -> bytes:
            await asyncio.sleep(0)
            return b"payload"

        assert await cache.get_or_load(blob_key, loader) == b"payload"
        await cache.invalidate(blob_key)

        seen = AsyncRedisSeenStore(client)
        seen_key = f"{suffix}:seen"
        assert await seen.add_once(seen_key, 30.0) is True
        assert await seen.add_once(seen_key, 30.0) is False
        await seen.discard(seen_key)
        assert await seen.add_once(seen_key, 30.0) is True
    finally:
        await RdsAsyncClient.aclose_named("verify-redis-tools-async")


def test_rabbitmq_retry_topology_flow() -> None:
    """真实 RabbitMQ: 重试拓扑保留 AMQP 属性，超限后进入死信队列."""
    client = RmqClient.open(_rmq_meta(), name="verify-rmq-retry")
    queue = _unique("omni_retry")
    topology = RetryTopology(
        client,
        queue=queue,
        retry_delay=30.0,
        max_retries=1,
        durable=False,
    )
    try:
        topology.declare()
        client.publish(
            b"retry-me",
            routing_key=queue,
            persistent=False,
            content_type="application/json",
            message_id="message-1",
            correlation_id="correlation-1",
            reply_to="reply.queue",
        )
        original = _get_message(client, queue)
        assert original is not None
        assert original.message_id == "message-1"
        assert original.correlation_id == "correlation-1"
        assert original.content_type == "application/json"
        assert original.reply_to == "reply.queue"
        client.ack(original)

        assert topology.publish_retry(original) is True
        retried = _get_message(client, f"{queue}.retry")
        assert retried is not None
        assert retried.body == b"retry-me"
        assert retried.headers["x-retries"] == 1
        assert retried.message_id == "message-1"
        assert retried.correlation_id == "correlation-1"
        assert retried.content_type == "application/json"
        assert retried.reply_to == "reply.queue"
        client.ack(retried)

        assert topology.publish_retry(retried) is False
        dead = _get_message(client, f"{queue}.dlq")
        assert dead is not None
        assert dead.body == b"retry-me"
        assert dead.message_id == "message-1"
        client.ack(dead)
    finally:
        RmqClient.close_named("verify-rmq-retry")


async def test_rabbitmq_async_flow() -> None:
    """异步 RabbitMQ: 声明队列、注册消费者、发布与消费、健康检查."""
    client = await RmqAsyncClient.open(_rmq_meta(), name="verify-rmq-async")
    queue = _unique("omni_rmq")
    try:
        assert RmqAsyncClient.lookup("verify-rmq-async") is client
        assert await client.declare_queue(queue, durable=False, auto_delete=True) == queue
        received = asyncio.Event()
        bodies: list[bytes] = []

        async def handler(message: Any) -> None:
            bodies.append(message.body)
            received.set()

        await client.consume(queue, handler, auto_declare=False)
        await client.publish(b"async-hello", routing_key=queue, persistent=False)
        await asyncio.wait_for(received.wait(), 5)
        assert bodies == [b"async-hello"]
        assert await client.ping() is True
        assert (await RmqAsyncClient.health_all())["verify-rmq-async"] is True
    finally:
        await RmqAsyncClient.aclose_named("verify-rmq-async")
