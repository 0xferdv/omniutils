#!/usr/bin/python3

# @Author : 0xfe
# @File   : guard.py
# @Time   : 2026/12/05

"""基于 Redis 的任务互斥租约.

职责：为调度器的 `TaskGuard` 协议提供跨进程实现：用 `SET NX EX` 获取租约，
用 `DEL` 释放租约. 同一任务名在同一时刻最多由一个实例执行.
依赖方向：依赖同步 `RdsClient`；不依赖异步客户端，也不被 `rds/__init__` 再导出，
调用方按 `omniutils.client.rds.guard.RedisTaskGuard` 导入.
关键取舍：这是“尽力而为”的租约，不是强一致的分布式锁：
租约 TTL 到期后 Redis 会自动删除键，任务执行时间必须短于 TTL；
释放是无条件 `DEL`，没有 token 级 compare-and-delete，因此如果租约在任务
结束前已被别的实例重新获取，`release()` 可能删掉对方的租约.
需要严格所有权时应在 Redis 侧用 Lua 脚本做 compare-and-delete，
本模块不引入该能力，也不在本地用“先 GET 再 DEL”伪装原子性.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from omniutils.client.meta import require_int, require_text

if TYPE_CHECKING:
    from omniutils.client.rds.client import RdsClient

# 租约键的值只用于可观测性，释放时不做比对.
_GUARD_VALUE: Final[str] = "1"

# 默认键前缀，调用方可覆盖以隔离不同应用或环境.
_DEFAULT_KEY_PREFIX: Final[str] = "omniutils:scheduler:guard:"


class RedisTaskGuard:
    """跨进程任务互斥守卫，基于 Redis `SET NX EX` 租约.

    设计逻辑：`acquire(name)` 以 `nx=True, expire=ttl` 写入租约键，
    只有键不存在时成功；`release(name)` 无条件删除该键.
    `RdsClient` 已负责前缀、重试、熔断与错误映射，本类只拼装业务键与参数.

    Args:
        client (RdsClient): 同步 Redis 客户端，可在线程间共享.
        ttl (int, optional): 租约自动过期秒数，默认 60；必须 `>= 1`.
        key_prefix (str, optional): 键前缀，默认 `omniutils:scheduler:guard:`；
            空串表示不额外加前缀，最终仍会经过 `RdsClient` 的统一前缀.

    Returns:
        RedisTaskGuard: 构造出的守卫实例.

    Raises:
        ClientConfigError: `ttl` 不是正整数，或 `key_prefix` 不是合法文本.

    Note:
        1. 任务执行时间超过 `ttl` 时，租约可能先过期，另一个实例可以并发执行；
           需要覆盖长任务时应设置足够大的 TTL，并在任务内部自行续租（本类不续租）.
        2. `release` 不做 token 校验，可能删除已过期后由其他实例重新获取的租约；
           这是有意接受的一致性缺口，不能作为严格互斥锁使用.
        3. `RdsClient` 默认不对写命令自动重试；若开启 `retry_writes`，
           第一次 `SET NX` 成功但响应丢失、第二次重试会返回 `False`，
           调用方会看到“未获取”而跳过本轮，属于重试语义的已知限制.
    """

    __slots__ = ("_client", "_key_prefix", "_ttl")

    def __init__(
        self,
        client: RdsClient,
        *,
        ttl: int = 60,
        key_prefix: str = _DEFAULT_KEY_PREFIX,
    ) -> None:
        """保存客户端与租约参数，构造阶段不访问 Redis.

        Args:
            client (RdsClient): 同步 Redis 客户端.
            ttl (int, optional): 租约过期秒数，默认 60.
            key_prefix (str, optional): 业务键前缀，默认 `omniutils:scheduler:guard:`.

        Returns:
            None: 构造函数无返回值.

        Raises:
            ClientConfigError: `ttl` 不是正整数，或 `key_prefix` 含非法字符.
        """
        self._client = client
        self._ttl = require_int(ttl, "RedisTaskGuard ttl", minimum=1)
        self._key_prefix = require_text(key_prefix, "RedisTaskGuard key_prefix", allow_empty=True)

    @property
    def ttl(self) -> int:
        """租约自动过期秒数.

        Returns:
            int: 构造时校验后的 TTL.
        """
        return self._ttl

    @property
    def key_prefix(self) -> str:
        """业务键前缀.

        Returns:
            str: 构造时传入的前缀.
        """
        return self._key_prefix

    def _key(self, name: str) -> str:
        """拼接租约键.

        Args:
            name (str): 任务名.

        Returns:
            str: `key_prefix + name`；`RdsClient` 还会在更外层追加统一前缀.

        设计逻辑：键的边界格式集中在一处，避免 `acquire` 与 `release` 看到
        不同键而释放失败；任务名本身不做转义，调用方应使用可读且唯一的名称.
        """
        return f"{self._key_prefix}{name}"

    def acquire(self, name: str) -> bool:
        """尝试获取任务租约.

        Args:
            name (str): 任务名，必须为非空文本.

        Returns:
            bool: 键不存在且写入成功为 `True`；已被占用为 `False`.

        Raises:
            ClientConfigError: `name` 不是合法文本.
            ClientError: Redis 连接、超时、熔断或命令失败.

        设计逻辑：`nx=True` 与 `expire=ttl` 在同一条 `SET` 中下发，
        服务端原子地完成“不存在才写入并设置过期”，不会出现先写后补 TTL 的窗口.
        """
        key_name = require_text(name, "RedisTaskGuard name")
        return self._client.set(self._key(key_name), _GUARD_VALUE, nx=True, expire=self._ttl)

    def release(self, name: str) -> None:
        """无条件释放任务租约.

        Args:
            name (str): 任务名，必须为非空文本.

        Returns:
            None: 无返回值；键不存在时 `DEL` 返回 0，仍视为成功.

        Raises:
            ClientConfigError: `name` 不是合法文本.
            ClientError: Redis 连接、超时、熔断或命令失败.

        设计逻辑：不先 `GET` 比对持有者，因为“先查后删”不是原子操作，
        在并发下仍会误删；要严格所有权需要 Lua compare-and-delete.
        调用方（调度器）会捕获并记录释放失败，避免影响任务结果.
        """
        key_name = require_text(name, "RedisTaskGuard name")
        self._client.delete(self._key(key_name))


__all__ = ("RedisTaskGuard",)
