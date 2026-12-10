# 压力测试

本目录用于在不同规模下压测 omniutils 的接口，验证吞吐、内存上界与数据完整性。
所有脚本都走真实客户端调用链（连接池、重试、熔断、观测、行转换），
不绕过库内部实现；结果用于容量评估与性能回归对比，不作为 CI 硬门禁。
2026-12-10 的 1 亿行 / 1 亿次操作实测结果见 `docs/代码审查.md` 同日记录。

## 前置条件

- 本机 Python 3.12+ 与项目虚拟环境；
- 外部服务压测前先启动 `docker-compose.yml` 中的服务：

```bash
docker compose up -d --wait
```

## 脚本

| 脚本 | 覆盖接口 | 默认规模 | 说明 |
|---|---|---|---|
| `inprocess_stress.py` | `TTLCache`、单例快路径、`TokenBucket`、日志转义、`StatsObserver` | 每项 1 亿次操作 | 进程内纯 CPU 路径，另含 8 线程竞争段 |
| `sqlite_stress.py` | `SqlClient` / `SqlAsyncClient`（SQLite） | 写入 1 亿行 | 批量插入、索引、计数、全表 keyset 扫描、100 万随机点读、异步扫描 |
| `network_stress.py redis` | `RdsClient` 读写混合 | 1 亿次操作（默认） | 每线程独立 key 段，结束后抽样校验最终值 |
| `network_stress.py sql` | `PgSqlClient` / `SqlClient`（MySQL） | 1000 万行（默认） | 批量插入、计数、全表扫描 |
| `network_stress.py rmq` | `RmqClient` | 20 万条消息 | 发布确认 + 消费确认，校验消息不丢失 |
| `network_stress.py http` | `HttpxClient` | 10 万请求 | 多线程共享连接池 |

## 示例

```bash
# 进程内热路径，每项 1 亿次
uv run python benchmarks/stress/inprocess_stress.py

# SQLite 数据接口，1 亿行（本机约 15-25 分钟，取决于磁盘）
uv run python benchmarks/stress/sqlite_stress.py --rows 100000000 --point-reads 1000000

# 外部服务（先启动 docker compose）
uv run python benchmarks/stress/network_stress.py redis --ops 1000000 --threads 8
uv run python benchmarks/stress/network_stress.py sql --driver postgres --rows 1000000
uv run python benchmarks/stress/network_stress.py rmq --messages 200000
uv run python benchmarks/stress/network_stress.py http --requests 100000
```

## 环境说明

- Docker Desktop 在 Windows 上的端口转发与虚拟磁盘会显著限制外部服务的吞吐：
  Redis 单次往返约 0.6-1ms，MySQL `pymysql.executemany` 逐行往返约 300-1000 行/秒。
  因此远程数据库的默认规模低于 SQLite；1 亿行全量压测在本机由 SQLite 完成，
  远程驱动只验证接口稳定性与可复现的吞吐基线。
- 压测会创建临时表 / 队列 / 键；SQLite 库默认在结束后删除（`--keep` 可保留），
  外部服务的测试表在 `finally` 中删除，RabbitMQ 队列随 compose 服务销毁。
