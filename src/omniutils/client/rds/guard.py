#!/usr/bin/python3

# @Author : 0xfe
# @File   : guard.py
# @Time   : 2026/12/05

"""基于 Redis 的任务互斥租约.

职责：为调度器的 `TaskGuard` 协议提供跨进程实现：用 `SET NX EX` 获取租约，
用所有权 token + Lua compare-and-delete 释放租约.
同一任务名在同一时刻最多由一个实例执行.
依赖方向：依赖同步 `RdsClient`；不依赖异步客户端，也不被 `rds/__init__` 再导出，
调用方按 `omniutils.client.rds.guard.RedisTaskGuard` 导入.
关键取舍：这是带所有权校验的租约，不是强一致的分布式锁：
租约 TTL 到期后 Redis 会自动删除键，任务执行时间必须短于 TTL；
但释放只在键值仍是本次 `acquire` 写入的 token 时才删除，
因此"任务超时后租约被别的实例重新获取、旧实例迟到释放"不会删掉新持有者的租约.
需要覆盖长任务的严格互斥应设置足够大的 TTL 并在任务内部续租（本类不续租）.
"""

from __future__ import annotations

import threading
import uuid
from collections import deque
from typing import TYPE_CHECKING, Final

from omniutils.client.errors import ClientConfigError
from omniutils.client.meta import require_int, require_text

if TYPE_CHECKING:
    from omniutils.client.rds.client import RdsClient

# 默认键前缀，调用方可覆盖以隔离不同应用或环境.
_DEFAULT_KEY_PREFIX: Final[str] = "omniutils:scheduler:guard:"

# 原子比较删除：只有键值仍是本次 acquire 写入的 token 时才删除.
# 与 `omniutils.client.rds.reliability` 中的脚本语义一致；
# "先 GET 再 DEL" 不是原子操作，不能用来实现所有权校验.
_COMPARE_DELETE_SCRIPT: Final[str] = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


class RedisTaskGuard:
    """跨进程任务互斥守卫，基于 Redis `SET NX EX` 租约.

    设计逻辑：`acquire(name)` 以 `nx=True, expire=ttl` 写入带唯一 token 的租约键，
    只有键不存在时成功；`release(name)` 用 Lua compare-and-delete 只删除仍属于
    本实例的租约，租约已被 TTL 过期或被其他实例重新获取时保持无操作.
    `RdsClient` 已负责前缀、重试、熔断与错误映射，本类只拼装业务键与参数.
    本地 token 表按任务名保存未释放的 token，先进先出使用：正常执行时每个任务名
    至多一个条目；同进程内同一名称出现多代（上一代租约先过期）时，
    每次释放按获取顺序取走一个 token，比较删除只会在取走的 token 仍是当前键值时
    生效，因此不会误删更晚持有者的租约.

    Args:
        client (RdsClient): 同步 Redis 客户端，可在线程间共享.
        ttl (int, optional): 租约自动过期秒数，默认 60；必须 `>= 1`.
        key_prefix (str, optional): 键前缀，默认 `omniutils:scheduler:guard:`；
            空串表示不额外加前缀，最终仍会经过 `RdsClient` 的统一前缀.

    Returns:
        RedisTaskGuard: 构造出的守卫实例.

    Raises:
        ClientConfigError: `ttl` 不是正整数，`key_prefix` 不是合法文本，
            或客户端缺少 `set` / `eval` 可调用方法（释放需要原子 compare-and-delete）.

    Note:
        1. 任务执行时间超过 `ttl` 时，租约会在执行中途过期，另一个实例可以并发执行；
           需要覆盖长任务时应设置足够大的 TTL，并在任务内部自行续租（本类不续租）.
        2. 租约写入与比较删除都显式 `retry=False`：`SET NX EX` 的响应丢失后重试
           会把"本次已写入"误判为"租约被占用"，比较删除的响应丢失后重试无法区分
           "本次删除"与"租约已换代"；两种未知结果都向上抛出，由调度器计入
           `guard_errors` 并跳过本轮，不会被伪装成正常的"租约被占用"或"释放成功".
           释放失败后本地不再重试删除（比较删除只执行一次），残留租约由 TTL 兜底过期.
    """

    __slots__ = ("_client", "_key_prefix", "_tokens", "_tokens_lock", "_ttl")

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
            ClientConfigError: `ttl` 不是正整数，`key_prefix` 含非法字符，
                或客户端缺少 `set` / `eval` 方法.
        """
        if not callable(getattr(client, "set", None)):
            raise ClientConfigError("RedisTaskGuard requires a client with a callable set method")
        if not callable(getattr(client, "eval", None)):
            # 没有原子比较删除就无法安全释放：无条件 DEL 会误删已换代持有者的租约.
            raise ClientConfigError(
                "RedisTaskGuard requires a client with a callable eval method for atomic compare-and-delete release",
            )
        self._client = client
        self._ttl = require_int(ttl, "RedisTaskGuard ttl", minimum=1)
        self._key_prefix = require_text(key_prefix, "RedisTaskGuard key_prefix", allow_empty=True)
        # 任务名 -> 尚未释放的 token 队列；acquire/release 可能运行在不同线程（调度器
        # 通过 `to_thread` 调用），因此用锁保护.
        self._tokens: dict[str, deque[str]] = {}
        self._tokens_lock = threading.Lock()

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

    def _push_token(self, name: str, token: str) -> None:
        """记录一次成功获取的租约所有权.

        Args:
            name (str): 任务名.
            token (str): 本次写入租约键的唯一 token.

        Returns:
            None: 无返回值.
        """
        with self._tokens_lock:
            self._tokens.setdefault(name, deque()).append(token)

    def _pop_token(self, name: str) -> str | None:
        """按获取顺序取出一个待释放的 token.

        Args:
            name (str): 任务名.

        Returns:
            str | None: 最早未释放的 token；没有本地所有权记录时为 None.
        """
        with self._tokens_lock:
            tokens = self._tokens.get(name)
            if not tokens:
                return None
            token = tokens.popleft()
            if not tokens:
                del self._tokens[name]
            return token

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
        服务端原子地完成"不存在才写入并设置过期"，不会出现先写后补 TTL 的窗口.
        显式 `retry=False`：响应丢失时本次写入是否已生效是未知结果，
        抛出比把可能成功的写当成"租约被占用"更符合数据安全要求.
        """
        key_name = require_text(name, "RedisTaskGuard name")
        token = uuid.uuid4().hex
        acquired = bool(self._client.set(self._key(key_name), token, nx=True, expire=self._ttl, retry=False))
        if acquired:
            self._push_token(key_name, token)
        return acquired

    def release(self, name: str) -> None:
        """释放本实例持有的任务租约.

        Args:
            name (str): 任务名，必须为非空文本.

        Returns:
            None: 无返回值；没有本地所有权记录、租约已过期或已被其他实例
                重新获取时保持无操作.

        Raises:
            ClientConfigError: `name` 不是合法文本.
            ClientError: Redis 连接、超时、熔断或命令失败.

        设计逻辑：用 Lua compare-and-delete 原子地"值匹配才删除"，
        迟到释放不会删除后续持有者的租约（无条件 `DEL` 会造成并发重复执行）.
        先弹出本地 token 再执行删除：删除失败时本次所有权记录不再保留，
        避免旧 token 干扰后续代际的释放配对；残留租约由 TTL 兜底过期.
        调用方（调度器）会捕获并记录释放失败，避免影响任务结果.
        """
        key_name = require_text(name, "RedisTaskGuard name")
        token = self._pop_token(key_name)
        if token is None:
            # 本实例没有成功获取过（或所有权已随早先的释放尝试消费）：
            # 不做任何删除，避免误删其他实例的租约.
            return
        self._client.eval(_COMPARE_DELETE_SCRIPT, 1, self._key(key_name), token, retry=False)


__all__ = ("RedisTaskGuard",)
