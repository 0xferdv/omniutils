#!/usr/bin/python3

# @Author : 0xfe
# @File   : __init__.py
# @Time   : 2026/12/05

"""命名客户端注册表（同步 + 异步）.

本模块保留 `init` / `clt` 的调用习惯，但把状态收进每个客户端类自己的注册表.
查表方法叫 `lookup()` / `clt()` 而不是 `get()`：HTTP / Redis / RabbitMQ 客户端
本身都有 `get` 操作，同名方法会互相覆盖：

- 每个客户端类独立注册表（`__init_subclass__` 创建），不同客户端互不串名.
- 注册表只保护内存字典，连接/连接池的建立放在锁外，避免全局锁拖住启动.
- 同名同配置幂等复用，同名不同配置直接报 `ClientConfigError`.
- 异步 `open()` 用事件循环内的 Task 做单飞，避免并发建池.
- 异步实例记录首次使用的事件循环，跨 loop 复用直接报 `ClientStateError`.
- fork 出的子进程会清空注册表但不关闭继承的连接：`pika` 关闭连接时会向 broker
  发送 close 帧，会影响父进程正在使用的连接.
- 提供 `close_named()` / `close_all()`（异步为 `aclose_named()` / `aclose_all()`）.

实现拆在同级子模块：`helpers`（协议与助手）、`state`（每名称状态）、
`sync` / `aio`（两端注册表）.
`helpers` 不反向依赖注册表实现，避免循环导入；`state` 只依赖标准库.

没有使用 `SingletonMeta`：单例元类只能保证一个类一个实例，无法支持多个命名连接.
客户端需要的是“按名字的受管单例”，不是“按类的单例”.
"""

from __future__ import annotations

import os

from omniutils.client.registry.aio import AsyncClientRegistry
from omniutils.client.registry.state import (
    AsyncEntry,
    AsyncPending,
    AsyncRegistryState,
    SyncEntry,
    SyncRegistryState,
)
from omniutils.client.registry.sync import SyncClientRegistry


def _reset_registries_after_fork() -> None:
    """Fork 子进程入口：清空同步与异步注册表，强制子进程重新初始化客户端."""
    SyncClientRegistry._reset_after_fork()
    AsyncClientRegistry._reset_after_fork()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_registries_after_fork)


__all__ = (
    "AsyncClientRegistry",
    "AsyncEntry",
    "AsyncPending",
    "AsyncRegistryState",
    "SyncClientRegistry",
    "SyncEntry",
    "SyncRegistryState",
)
