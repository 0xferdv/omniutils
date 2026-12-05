#!/usr/bin/python3

# @Author : 0xfe
# @File   : protocols.py
# @Time   : 2026/12/05

"""跨层通用的最小协议，避免把具体日志框架引入依赖图.

依赖方向：只依赖标准库 `typing`；`wraps`、`profiler` 与 `client`
通过本协议接收日志器，因此调用方可以传入标准库 logger、第三方日志器或测试替身.
取舍：只声明四个最常用的级别，不追求覆盖完整 logging API；
协议越小，可替换实现越多.
"""

from __future__ import annotations

from typing import Any, Protocol


class LoggerLike(Protocol):
    """最小日志接口.

    任何提供 debug/info/warning/error 的日志器都可以直接传入：标准库
    logging.Logger 实例，或任何以类方法暴露日志接口的实现（传类或实例均可）.
    不传则回落到调用方模块 logger.

    刻意不声明为 logging.Logger：本层是通用工具，不把具体日志框架引入依赖图，
    也不在拿不到日志器时把异常写入 stdout.
    设计逻辑：用结构子类型（Protocol）表达能力，任何实现这四个方法的对象都能传入；
    调用方无需为测试替身或第三方日志器做适配.

    方法签名使用位置参数形式，只要求可被这样调用，不约束实现方的参数名.
    """

    def debug(self, /, *args: Any, **kwargs: Any) -> None:
        """记录 DEBUG 日志.

        设计逻辑：位置参数形式只约束“可这样调用”，不约束参数名；
        不同日志框架的签名差异因此不会阻断鸭子类型适配.
        调试日志在热路径上应避免先构造昂贵消息，交由实现方按级别过滤.

        Args:
            *args (Any): 消息与格式化参数，原样转发给实现方.
            **kwargs (Any): 实现方支持的扩展参数，如 `exc_info`、`extra`.

        Returns:
            None: 日志调用不返回值.
        """
        ...

    def info(self, /, *args: Any, **kwargs: Any) -> None:
        """记录 INFO 日志.

        设计逻辑：INFO 用于正常但值得记录的里程碑，不用于逐请求流水；
        是否落盘由实现方的级别配置决定，本协议不承担过滤职责.

        Args:
            *args (Any): 消息与格式化参数，原样转发给实现方.
            **kwargs (Any): 实现方支持的扩展参数，如 `exc_info`、`extra`.

        Returns:
            None: 日志调用不返回值.
        """
        ...

    def warning(self, /, *args: Any, **kwargs: Any) -> None:
        """记录 WARNING 日志.

        设计逻辑：WARNING 表示可恢复异常或降级；
        调用方应控制频率，避免每个请求重复刷同一条日志.

        Args:
            *args (Any): 消息与格式化参数，原样转发给实现方.
            **kwargs (Any): 实现方支持的扩展参数，如 `exc_info`、`extra`.

        Returns:
            None: 日志调用不返回值.
        """
        ...

    def error(self, /, *args: Any, **kwargs: Any) -> None:
        """记录 ERROR 日志.

        设计逻辑：ERROR 表示本次操作失败；调用方应携带异常信息，
        并保证同一错误在调用链上只记录一次，避免错误放大.

        Args:
            *args (Any): 消息与格式化参数，原样转发给实现方.
            **kwargs (Any): 实现方支持的扩展参数，如 `exc_info`、`extra`.

        Returns:
            None: 日志调用不返回值.
        """
        ...


__all__ = ("LoggerLike",)
