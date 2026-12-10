#!/usr/bin/env python3

# ruff: noqa: S106, S311, S608, PLR2004
# 压测脚本：docker-compose 的测试凭据、固定种子伪随机数与脚本生成的表名都不是安全风险.

"""外部服务接口压力测试：Redis / PostgreSQL / MySQL / RabbitMQ / HTTP.

默认参数面向本机 docker compose（docker-compose.yml 的宿主机端口）.
用真实客户端走完整调用链（连接池、重试、熔断、观测），验证吞吐、错误率与数据完整性.

用法::

    uv run python benchmarks/stress/network_stress.py redis --ops 100000000
    uv run python benchmarks/stress/network_stress.py sql --driver postgres --rows 10000000
    uv run python benchmarks/stress/network_stress.py rmq --messages 200000
    uv run python benchmarks/stress/network_stress.py http --requests 100000

结果只用于容量评估与性能回归对比；共享开发机噪声较大，不作为 CI 硬门禁.
"""

from __future__ import annotations

import argparse
import random
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any

from omniutils.client.httpx import HttpxClient, HttpxMeta
from omniutils.client.rds import RdsClient, RdsMeta
from omniutils.client.resilience import RetryPolicy
from omniutils.client.rmq import RmqClient, RmqMeta
from omniutils.client.sql import PgSqlClient, PgSqlMeta, SqlClient, SqlMeta


def _log(message: str) -> None:
    """立即输出进度."""
    print(message, flush=True)


def _rds_meta() -> RdsMeta:
    return RdsMeta(host="127.0.0.1", port=16379, db=0, password="", socket_timeout=5.0, socket_connect_timeout=5.0)


def _pg_meta() -> PgSqlMeta:
    return PgSqlMeta(
        host="127.0.0.1",
        port=15432,
        user="omniutils",
        password="omniutils",
        database="omniutils",
        min_size=1,
        max_size=4,
        connect_timeout=5.0,
        read_timeout=30.0,
        pool_timeout=10.0,
        ssl_mode="disable",
    )


def _mysql_meta() -> SqlMeta:
    return SqlMeta(
        driver="mysql",
        host="127.0.0.1",
        port=13306,
        user="omniutils",
        password="omniutils",
        database="omniutils",
        min_size=1,
        max_size=4,
        connect_timeout=5.0,
        read_timeout=30.0,
        pool_timeout=10.0,
    )


def _rmq_meta() -> RmqMeta:
    return RmqMeta(
        host="127.0.0.1",
        port=15673,
        user="omniutils",
        password="omniutils",
        heartbeat=10,
        connection_timeout=5.0,
    )


def _http_meta() -> HttpxMeta:
    return HttpxMeta(
        base_url="http://127.0.0.1:18080",
        timeout=5.0,
        connect_timeout=2.0,
        trust_env=False,
        retry=RetryPolicy(attempts=1),
    )


def _run_threads(count: int, func: Callable[[int], None]) -> list[BaseException]:
    """启动 `count` 个线程执行 `func(seed)` 并收集异常."""

    errors: list[BaseException] = []
    barrier = threading.Barrier(count)

    def wrapper(seed: int) -> None:
        barrier.wait()
        try:
            func(seed)
        except BaseException as err:  # noqa: BLE001 - 压测线程收集任何异常
            errors.append(err)

    threads = [threading.Thread(target=wrapper, args=(seed,)) for seed in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return errors


def stress_redis(ops: int, threads: int, keys: int) -> None:
    """Redis 读写混合：每个线程使用独立 key 段，结束后抽样校验最终值."""
    client = RdsClient.open(_rds_meta(), name=f"stress-redis-{uuid.uuid4().hex[:8]}")
    per_thread = ops // threads
    keys_per_thread = max(1, keys // threads)
    expected: list[dict[int, str]] = [{} for _ in range(threads)]
    started = time.perf_counter()

    def worker(seed: int) -> None:
        rng = random.Random(seed)
        base = seed * keys_per_thread
        local: dict[int, str] = {}
        for index in range(per_thread):
            key = base + rng.randrange(keys_per_thread)
            if index % 2:
                client.get(key)
            else:
                value = f"{seed}:{index}"
                client.set(key, value)
                local[key] = value
        expected[seed] = local

    errors = _run_threads(threads, worker)
    elapsed = time.perf_counter() - started
    if errors:
        raise errors[0]
    total = per_thread * threads
    _log(f"{'redis mixed set/get':<40} {total / elapsed:>14,.0f} ops/s  ({elapsed:7.1f}s)")

    mismatches = 0
    sampled = 0
    for seed in range(threads):
        local = expected[seed]
        sample_keys = random.Random(seed).sample(list(local), min(2_000, len(local)))
        for key in sample_keys:
            sampled += 1
            if client.get(key) != local[key]:
                mismatches += 1
    _log(f"redis verify: sampled={sampled:,d} mismatches={mismatches}")
    if mismatches:
        raise RuntimeError(f"redis value mismatches: {mismatches}")
    RdsClient.close_all()


def stress_sql(driver: str, rows: int, batch: int) -> None:
    """关系数据库写入 + 计数 + 全表扫描；每 10 万行提交一次."""
    client: Any = PgSqlClient(_pg_meta()) if driver == "postgres" else SqlClient(_mysql_meta())
    table = f"stress_{uuid.uuid4().hex[:8]}"
    # pymysql 与 psycopg 都使用 %s 占位符；占位符由驱动定义，客户端不做翻译.
    insert_sql = f"INSERT INTO {table} (id, bucket, payload) VALUES (%s, %s, %s)"
    client.start()
    try:
        client.execute(
            f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, bucket INT NOT NULL, payload VARCHAR(32) NOT NULL)"
        )
        started = time.perf_counter()
        written = 0
        while written < rows:
            chunk_end = min(written + 100_000, rows)
            with client.transaction() as tx:
                position = written
                while position < chunk_end:
                    size = min(batch, chunk_end - position)
                    tx.executemany(
                        insert_sql,
                        [
                            (position + offset + 1, (position + offset) % 1000, f"p-{position + offset:012d}")
                            for offset in range(size)
                        ],
                    )
                    position += size
            written = chunk_end
            if written % 1_000_000 == 0 or written == rows:
                elapsed = time.perf_counter() - started
                _log(f"  {driver} inserted {written:>11,d} rows  {written / elapsed:>10,.0f} rows/s")
        insert_seconds = time.perf_counter() - started

        count = client.fetch_value(f"SELECT COUNT(*) FROM {table}")
        if int(count) != rows:
            raise RuntimeError(f"row count mismatch: {count} != {rows}")

        started = time.perf_counter()
        last = 0
        scanned = 0
        while True:
            page = client.fetch_all(
                f"SELECT id, bucket, payload FROM {table} WHERE id > %s ORDER BY id LIMIT %s",
                (last, batch),
            )
            if not page:
                break
            last = int(page[-1]["id"])
            scanned += len(page)
        scan_seconds = time.perf_counter() - started
        if scanned != rows:
            raise RuntimeError(f"scan row count mismatch: {scanned} != {rows}")
        _log(
            f"{driver + ' insert':<40} {rows / insert_seconds:>14,.0f} rows/s  ({insert_seconds:7.1f}s)\n"
            f"{driver + ' scan':<40} {rows / scan_seconds:>14,.0f} rows/s  ({scan_seconds:7.1f}s)"
        )
    finally:
        client.execute(f"DROP TABLE IF EXISTS {table}")
        client.close()


def stress_rmq(messages: int, batch_report: int = 50_000) -> None:
    """RabbitMQ 发布 + 消费确认，验证不丢消息."""
    client = RmqClient.open(_rmq_meta(), name=f"stress-rmq-{uuid.uuid4().hex[:8]}")
    queue = f"stress_{uuid.uuid4().hex[:8]}"
    # 不用 auto_delete：消费者退出后队列会被自动删除，无法再验证"队列已空".
    client.declare_queue(queue, durable=False, auto_delete=False)
    started = time.perf_counter()
    for index in range(messages):
        client.publish(f"m-{index}".encode(), routing_key=queue, persistent=False)
        if index and index % batch_report == 0:
            elapsed = time.perf_counter() - started
            _log(f"  published {index:>10,d}  {index / elapsed:>10,.0f} msg/s")
    publish_seconds = time.perf_counter() - started
    _log(f"{'rmq publish':<40} {messages / publish_seconds:>14,.0f} msg/s  ({publish_seconds:7.1f}s)")

    consumed = 0
    lock = threading.Lock()

    def handler(message: Any) -> None:
        nonlocal consumed
        # consume 回调返回后由客户端统一 ack；handler 内不要再次 ack.
        with lock:
            consumed += 1
            if consumed >= messages:
                # 同步消费循环阻塞在调用线程上，必须由消费线程自己停止.
                client.stop_consuming()

    started = time.perf_counter()
    client.consume(queue, handler, prefetch=1000)
    consume_seconds = time.perf_counter() - started
    _log(f"{'rmq consume+ack':<40} {consumed / consume_seconds:>14,.0f} msg/s  ({consume_seconds:7.1f}s)")
    if consumed != messages:
        raise RuntimeError(f"message loss: consumed {consumed} of {messages}")
    if client.get(queue) is not None:
        raise RuntimeError("queue is not empty after consuming all messages")
    client.close()


def stress_http(requests: int, threads: int) -> None:
    """HTTP GET 并发吞吐：所有线程共享同一客户端连接池."""
    client = HttpxClient.open(_http_meta(), name=f"stress-http-{uuid.uuid4().hex[:8]}")
    per_thread = requests // threads
    statuses: list[int] = []
    status_lock = threading.Lock()
    started = time.perf_counter()

    def worker(seed: int) -> None:
        local: list[int] = []
        for index in range(per_thread):
            response = client.get(f"/get?thread={seed}&i={index}")
            local.append(response.status_code)
        with status_lock:
            statuses.extend(local)

    errors = _run_threads(threads, worker)
    elapsed = time.perf_counter() - started
    if errors:
        raise errors[0]
    total = per_thread * threads
    failures = sum(1 for code in statuses if code != 200)
    _log(f"{'http GET':<40} {total / elapsed:>14,.0f} req/s  ({elapsed:7.1f}s, non-200={failures})")
    if failures:
        raise RuntimeError(f"http failures: {failures}")
    HttpxClient.close_all()


def main() -> int:
    """解析子命令并执行对应压测."""
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="target", required=True)

    redis_parser = sub.add_parser("redis", help="Redis 读写混合")
    redis_parser.add_argument("--ops", type=int, default=100_000_000)
    redis_parser.add_argument("--threads", type=int, default=8)
    redis_parser.add_argument("--keys", type=int, default=1_000_000)

    sql_parser = sub.add_parser("sql", help="PostgreSQL / MySQL 写入与扫描")
    sql_parser.add_argument("--driver", choices=("postgres", "mysql"), default="postgres")
    sql_parser.add_argument("--rows", type=int, default=10_000_000)
    sql_parser.add_argument("--batch", type=int, default=5_000)

    rmq_parser = sub.add_parser("rmq", help="RabbitMQ 发布与消费")
    rmq_parser.add_argument("--messages", type=int, default=200_000)

    http_parser = sub.add_parser("http", help="HTTP GET 并发")
    http_parser.add_argument("--requests", type=int, default=100_000)
    http_parser.add_argument("--threads", type=int, default=16)

    args = parser.parse_args()
    if args.target == "redis":
        stress_redis(args.ops, args.threads, args.keys)
    elif args.target == "sql":
        stress_sql(args.driver, args.rows, args.batch)
    elif args.target == "rmq":
        stress_rmq(args.messages)
    else:
        stress_http(args.requests, args.threads)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
