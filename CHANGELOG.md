# Changelog

本项目遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 与
[Semantic Versioning](https://semver.org/lang/zh-CN/).

## [0.1.1] - 2026-12-10

### Added

- `RmqClient.connection()`：线程内连接的上下文管理器，退出时只关闭当前线程连接。
- `CacheStats.abandoned_loads`：因等待名额超时被放弃的挂死加载数（替代 `evictions`）。
- `docs/关闭与取消契约.md`：统一各组件所有权、关闭、超时与取消语义。

### Changed

- 缓存失效改为按 key 生效：失效 key A 不再丢弃 key B 的并发回填；移除实例级
  失效代数与全局失效窗口。并发读仍允许拿到失效前的值，但旧值不会在失效返回后
  重新写回缓存。
- 缓存名额等待超时改为“放弃”语义：挂死加载释放名额、结果不写缓存，但加载本身
  不会被中断；`max_inflight` 是活跃登记上限，实际并发可短暂超出。
- `CacheStats.evictions` 更名为 `abandoned_loads`（未发布内部迭代，无迁移成本）。
- 同步 RMQ 移除后台回收线程：线程退出遗留的连接在下一次新连接登记或 `close()`
  时回收，泄漏窗口显式且有界。
- 单例关闭契约明确：`close()` 必须幂等且不依赖其它单例仍打开；逆创建序只是
  可复现的尽力顺序。
- SQL 查询结果含重复列名（如 `SELECT a.id, b.id`）且 `as_dict=True` 时改为抛
  `ClientOperationError` 并提示用 `AS` 别名消歧；此前会静默只保留一列，调用方
  在不知情中丢数据。`as_dict=False` 与无重复列名的查询行为不变。

### Fixed

- 异步两级缓存 key 锁表：等待多 key 时被取消会丢失已获取的锁并泄漏引用计数，
  导致该 key 永久死锁、锁表项永久残留；同步表在拿锁被中断时同样泄漏计数。
  现在逐项登记已获取的锁，并在取锁失败/被取消时回滚引用计数。
- RMQ 异步 channel 重建：恢复消费者途中被取消会留下“channel 未关闭但只有部分
  消费者”的状态，看护任务永远不会补做恢复；现在中断时丢弃该 channel，
  下一次操作或看护整体重建并恢复。
- RMQ 异步关闭超时：取消 `to_thread` 任务后同步线程仍在执行，结算会把
  “结果未知”当成取消并 `nack(requeue=True)`，与仍在运行的线程并发重复处理；
  现在保持未确认，由 broker 在 channel/连接关闭后重投。
- 同步注册表并发关闭：等待者可能把下一代关闭重置后的 `close_error` 误读成
  关闭成功；现在在锁内按关闭事件代际读取结果，被覆盖时继续等待当前一代。
- 单例 `shutdown_all()` 与在途 `aget()` 并发：快照看不到未发布的实例，
  初始化完成后仍会发布且从未被关闭；现在快照时作废在途初始化（推进 epoch 并
  尽力取消），实例在收尾时被关闭，`shutdown_all()` 返回后不再有实例被发布。
- `RedisTaskGuard` 所有权：获取与释放都显式禁用写重试，未知的 `SET NX` 结果
  不再被伪装成"租约被占用"跳过；释放改为所有权 token + Lua compare-and-delete，
  租约过期后被其他实例重新获取时，迟到释放不会删除新持有者的租约（此前会
  造成并发重复执行）。缺少原子 `eval` 的客户端在构造期即被拒绝。
- `TTLCache` 过期清扫：此前每 64 次写入在持锁状态下全表扫描一次，大容量缓存
  摊销成本 O(n)，百万条目时写入吞吐从百万级跌到无法完成初始化；现在按
  "TTL 固定时插入顺序即过期顺序"维护独立的过期顺序表，只处理真正过期的条目，
  摊销成本 O(1)，锁内工作量与缓存规模无关。外部行为与统计语义不变。

## [0.1.0] - 2026-12-05

首个可用版本：客户端注册表、HTTP / SQL / Redis / RabbitMQ 客户端、弹性策略、
缓存、调度、指标、配置、文件原子写入与测试工具。发布前集中修复了可靠性、
调度与可观测性缺陷，0.x 期间仍可能有破坏性变更，升级前请阅读下面的迁移说明。

### Added

- `TTLCache.delete(key)`：显式失效单条缓存，不影响命中/未命中统计。
- `SeenStore` / `AsyncSeenStore` 新增 `discard(key)`；`MemorySeenStore`、
  `RedisSeenStore` 与 `AsyncRedisSeenStore` 已实现。Redis 适配器的 `add_once` /
  `discard` 另支持可选 `token=`，用原子比较删除区分登记代际。
- `RmqMessage` 新增 `content_type`、`message_id`、`correlation_id`、`reply_to`，
  同步与异步消费端会从 AMQP 属性填充。
- `RmqMessage` 新增 `persistent` 与 `amqp_properties`，消费端保留原始
  `delivery_mode`、`expiration`、`priority`、`content_encoding`、`type` 等属性；
  `publish` 新增 `amqp_properties` 参数，重试与死信复投按原属性透传。
- `CircuitBreaker.before_call()` 返回世代票据，`record_success()` /
  `record_failure()` / `record_abandoned()` 接受可选票据。
- 注册表 `open()` 对同一名称的并发启动做单飞，只执行一次 `start()`。
- 调度器统计语义补充：`queued` 只统计活跃条目，取消项立即移出队列。

### Changed

- 幂等处理器在业务 handler 抛出异常时撤销本次去重标记，重投可以再次执行；
  撤销失败只记录日志，不覆盖原始异常。
- 同步 `Scheduler` 在注册期拒绝协程任务与协程 `on_error`；若任务运行期返回
  可等待对象则计为失败，不再静默丢弃。
- 同步与异步调度器拒绝 `next_after` 返回 `inf` 的表达式；运行期返回 `NaN`
  或不前进的值会移除任务并计入 `schedule_errors`。
- 一次性 `Delay` 投递遇到队列满时延迟重试，不再永久丢失。
- `overlap="replace"` 取消排队项后立即释放队列容量，新一轮不会被旧占位挤掉。
- `Bulkhead` / `AsyncBulkhead` 释放名额改为广播唤醒；等待超时或取消时转发唤醒，
  避免空闲名额无人接手。
- `RedisStore` / `AsyncRedisStore` 拒绝非正 TTL，不再静默改成 1 秒。
- `RdsClient.eval` / `RdsAsyncClient.aeval` 在拼接 `key_prefix` 之前校验原始键类型，
  防止非字符串键被前缀转换后绕过检查。
- `TieredCache` 只与等待者共享 `Exception`；leader 的
  `KeyboardInterrupt` / `SystemExit` / `CancelledError` 不再传给其它线程，
  等待者收到普通 `RuntimeError`。
- `ConfigBase.load_config` 也包装 `__post_init__` 抛出的 `ValueError`。
- `FaultInjector` 在构造期校验 `error_factory` 可调用。
- Prometheus 渲染拒绝 `\r` 等没有合法转义的控制字符；旧
  `StatsObserver.prometheus_lines()` 用 `?` 替换它们。额外标签现在也应用到
  `series_dropped_total`。
- `render_prometheus` 拒绝覆盖保留标签（`client`、`operation`、`outcome`、
  `error`、`le`）以及 `__*` 标签名。
- Windows 保留名校验新增 `CONIN$`、`CONOUT$`、`CLOCK$`，并识别 `CON:stream`
  形式的备用数据流。
- 分布式限流只在连接、超时或熔断打开时按 `fail_open` / `fail_closed` 降级；
  配置、状态、命令与脚本错误原样抛出。故障日志只记录键摘要。
- 熔断器按状态世代记账：熔断前放行的在途调用结果不再污染半开探测计数，
  不会提前闭合熔断或重新打开刚恢复的熔断。
- 注册表健康探测在锁外等待结果，慢探测不再阻塞其它名称的 `init/open/close`；
  `close_all()` 被 `KeyboardInterrupt` 等中断时恢复未处理名称的关闭标记。
- `ConfigBase.load_config` 在未传前缀且未显式传入 `environ` 时忽略进程环境，
  避免 `PATH` 等系统变量覆盖同名字段。
- `RedisStore` / `AsyncRedisStore` 要求客户端 `decode_responses=False`，
  否则缓存中的非 UTF-8 字节会在读取时失败；构造适配器时即报错。
- Redis 写入接口拒绝 `bool` 值与非法键类型；配置 `key_prefix` 时也不会再把
  `None` / `dict` 静默转成字符串键。
- 分布式限流脚本禁用写重试（Lua 扣减不是幂等的）；本地连接池耗尽单独归类，
  不再记录为“后端故障”。
- 畸形 `x-retries` 头按 0 重置重试计数而不是抛配置错误，避免 consumer 默认
  `requeue=True` 时无限热重投；不可用的幂等键降级为不去重并记录摘要告警。
- 异步幂等处理器在清理阶段继续传播 `CancelledError`；重复消息异常只带键摘要。
- 去重撤销改为所有权感知：Redis 使用 token + Lua 原子比较删除，内存实现同样防止
  迟到清理删除新一代标记；无法判断归属时跳过删除并记录原因。
- 异步 RMQ 的 Basic.Return 视为不可路由失败且不重试；驱动操作受 `connection_timeout`
  约束，消费者注册取消可撤销，handler 取消会先有界重投。同步 handler 在线程池执行，
  消息确认延迟到线程收尾以避免并发重复；显式 AMQP 名称增加校验与日志转义。
- 同步 HTTP / Redis 在关闭后拒绝新操作，在途关闭竞态转为不可重试的 `ClientStateError`；
  熔断日志异常不再占用半开名额。注册表启动等待可被关闭唤醒，后台清理固定使用原状态对象，
  有界关闭按 Future 实际完成结果收尾；HTTP 默认头在配置期校验 token 语法与 ASCII 值。
- HTTP 请求体不可重放（文件对象、生成器、异步迭代器）时禁用自动重试，
  避免用已读空的请求体重试造成静默截断；流式错误响应读取有限前缀写入异常。
- `HttpxMeta` 的 `base_url` 校验错误不再回显 DSN 中的口令或 token。
- SQL 事务获取连接时的本地池压力不再计入熔断失败；aiomysql 建连超时映射为
  连接超时，关闭池被取消或超时后保留引用以便重试。
- 异步调度器 `on_error` 支持协程回调并 `await`；墙钟回拨重算失败的任务会被移除；
  异步 `replace` 在 `guard.acquire` 期间取消子任务时会补偿释放租约。
- `Bulkhead` / `AsyncBulkhead` 的 `wait_timeout=0` 计入 `rejected` 而不是 `timed_out`。
- 原子写入在 Windows 上替换失败后会先恢复临时文件写权限再删除，避免累积只读
  `.omniutils-*.tmp`。
- 异步调度器运行期与墙钟回拨的 `next_after` 计算移到工作线程，阻塞表达式不再
  卡住事件循环；同步与异步运行期统一拒绝 `bool`、字符串等非法时间返回值。
- 非法 URL 统一返回 `<invalid-url>`，不再回显可能含凭据的片段；两级缓存用失效代数
  阻止远程读与在途 loader 在失效后重新污染缓存，降级日志只记录异常类型。
- 同步 `timeout` 新增 `max_workers=32` 有界并发，满载立即拒绝并继承 `contextvars`，
  不再为每次超时无限创建线程；结果与等待截止时间竞争时不再丢失成功结果。
  配置校验异常不再保留任意校验器消息或敏感异常链。
- Prometheus 直方图拒绝数值等价的重复边界，避免输出重复时间序列。
- 异步 MySQL 区分池饱和等待与建连等待，分别应用 `pool_timeout` 与 `connect_timeout`；
  SQLite 私有内存 URI 在构造期拒绝；异步 SQL 关闭单飞且取消后保持 `closing`。
- SQL 事务回滚中断时强制丢弃连接，回滚失败计入熔断；过期事务上下文可恢复，
  PostgreSQL SQLSTATE `57014` 映射为 `ClientTimeoutError`。
- Docker 集成测试的 RabbitMQ tmpfs 显式设置容器内属主与权限，避免 Erlang cookie
  因目录归 root 而触发 `eacces`。

### Migration

- 自定义 `SeenStore` 实现必须新增 `discard(key)`；异步实现为 `async discard(key)`。
  实现必须保证只撤销当前调用自己的登记，无法区分代际时跳过删除。
- 幂等语义从“标记写入后即使失败也跳过”变为“失败后释放标记”，
  依赖旧行为的调用方需要重新评估重复处理窗口；`add_once` 本身失败时结果不确定，
  不会撤销标记，可疑重复可能保留到 TTL。
- 异步 RMQ 的 `connection_timeout` 现在也约束发布确认、声明与消费者注册；
  consumer tag 改为客户端预生成的 `omniutils-*` 格式。同步 handler 在线程池执行，
  取消后消息确认会延迟到线程结束。
- HTTP / Redis 在途操作遇到客户端关闭时会抛 `ClientStateError` 而不是重试；
  调用方应在关闭前停止投递新请求，并等待在途请求结束。
- 同步调度器不能再接受协程函数；请迁移到 `AsyncScheduler`。
- 依赖 `RedisStore` 把非正 TTL 改成 1 秒的调用方，需要在调用前自行处理 TTL。
- `RdsClient.eval` 的键参数必须本身是 `str` / `bytes` / `int` / `float`；
  过去依赖前缀把其它类型转成字符串的用法会被拒绝。
- 使用 `RedisStore` / `AsyncRedisStore` 的客户端需要改成
  `RdsMeta(..., decode_responses=False)`；缓存值按任意字节处理。
- 依赖“空前缀时自动读取进程环境”的配置加载需要显式传 `env_prefix` 或 `environ`。
- Redis 写入参数不再接受 `bool`，请显式传 `0` / `1`。
- 自定义 `Schedule.next_after` 在调度线程的条件锁外执行；实现仍应保持快速，
  阻塞调用会延迟调度循环本身。异步调度器仅把运行期与回拨重算移到工作线程，
  `add()` 的首次计算仍会阻塞调用方。
- 同步 `timeout` 默认最多同时执行 32 个调用，满载时抛 `RuntimeError`；
  高并发调用方可通过 `max_workers=` 调整，超时后的后台调用仍占名额直到结束。
- `ConfigError` 不再保留自定义 `__post_init__` 的原始消息；需要字段级诊断时，
  校验器应提供不含敏感值的错误码，由调用方单独处理。
- SQLite 多连接内存库必须使用显式 `cache=shared` 的 URI；私有 `file::memory:` 配置
  会在构造期失败。异步 SQL 关闭期间请检查 `closing`，不要只看 `closed`。
