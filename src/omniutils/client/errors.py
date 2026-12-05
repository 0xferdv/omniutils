#!/usr/bin/python3

# @Author : 0xfe
# @File   : errors.py
# @Time   : 2026/10/23

"""客户端公共异常.

调用方按 `ClientError` 捕获即可覆盖运行期失败.
配置错误单独继承 `ValueError`，便于启动期与业务异常分开处理.

依赖方向：本模块只依赖标准库，被 `client` 下各子包引用，不反向依赖客户端实现.
设计取舍：异常层级按“调用方能否恢复”划分，而不是按具体数据库划分；
本地资源压力、后端故障与调用方错误分开后，重试、熔断、降级可以各看各的类型.
"""

from __future__ import annotations


class ClientError(RuntimeError):
    """客户端运行期错误基类.

    Args:
        message (str): 错误描述，调用方可直接展示或转写日志.

    设计逻辑：以单一根异常承载“对外可捕获”的契约，内部实现再按恢复方式细分；
    调用方只需 `except ClientError`，无需了解底层驱动，也避免泄漏实现细节.
    """


class ClientConfigError(ClientError, ValueError):
    """配置或调用参数不合法.

    Args:
        message (str): 具体哪个字段非法，通常由校验函数生成.

    设计逻辑：同时继承 `ValueError`，让启动期配置错误可以与业务运行期错误分开捕获；
    这类错误重试不会成功，因此不计入后端健康度，也不应触发熔断失败计数.
    """


class ClientStateError(ClientError):
    """客户端未启动、已关闭、跨事件循环或跨进程使用.

    Args:
        message (str): 违反的生命周期约束，如“已在事务中”.

    设计逻辑：状态错误表示调用方式有问题，不是后端结果；
    熔断器只会释放半开探测名额而不会改变失败计数，避免把误用误判成后端故障.
    """


class ClientConnectionError(ClientError):
    """建立连接失败，或连接中途断开.

    Args:
        message (str): 连接失败的原始原因.

    设计逻辑：只有连接类错误值得重试并计入熔断失败计数；
    驱动异常由 `sql.helpers._map_error` 归一到该类型，上层无需识别具体数据库.
    """


class ClientTimeoutError(ClientError):
    """建连或操作超时.

    Args:
        message (str): 超时的操作与原始异常文本.

    设计逻辑：超时通常意味着后端拥塞或不可达，与连接错误一起构成默认可重试集合；
    本地连接池等待超时使用其子类 `ClientPoolExhaustedError`，从而能单独排除在重试之外.
    """


class ClientPoolExhaustedError(ClientTimeoutError):
    """等待连接池空闲连接超时.

    Args:
        message (str): 等待时长与池状态描述.

    继承 `ClientTimeoutError`，只捕获超时的调用方也能覆盖到.
    该错误表示本地资源压力，不是后端故障：客户端内部不会自动重试，重试只会加剧排队，
    也不计入熔断失败计数.
    调用方可以调大 `pool_timeout`、提高 `max_size`，或对请求做限流与降级.
    设计逻辑：把“本地等不到槽位”与“后端响应超时”分开，才能让熔断与重试各自做正确决策.
    """


class ClientCircuitOpenError(ClientError):
    """熔断器处于打开状态，本次调用被快速拒绝.

    Args:
        message (str): 熔断器名称与剩余冷却时间.

    设计逻辑：快速失败发生在本地，不产生网络请求；
    调用方应据此降级而不是重试，因为重试只会继续命中同一熔断状态并制造无效流量.
    """


class ClientOperationError(ClientError):
    """后端返回错误或操作失败.

    Args:
        message (str): 操作名与驱动错误摘要.

    设计逻辑：SQL 语法错误、约束冲突等属于“后端已响应”，重试通常无意义；
    因此默认不进入重试集合，也不按连接类失败计入熔断，具体由客户端按映射结果决定.
    """


class ClientResponseError(ClientOperationError):
    """HTTP 响应状态码表示请求失败.

    Args:
        message (str): 报错正文.
        status_code (int): HTTP 状态码.
        method (str): 请求方法.
        url (str): 去掉查询串与片段后的 URL.
        body (str, optional): 响应体片段，默认空串.

    Attributes:
        status_code (int): 后端返回的状态码，调用方据此区分 4xx 与 5xx.
        method (str): 请求方法，便于在日志中还原调用意图.
        url (str): 已脱敏的 URL，避免令牌等敏感信息进入日志.
        body (str): 响应体片段，用于排障，长度由调用方控制.

    设计逻辑：把请求上下文固化到异常对象，日志与告警无需重新拼装请求信息；
    只保存脱敏后的 URL 与受控长度的正文，是为在可观测性与安全之间取舍.
    """

    def __init__(
        self,
        message: str,
        *,
        status_code: int,
        method: str,
        url: str,
        body: str = "",
    ) -> None:
        """构造响应错误并保存请求上下文.

        Args:
            message (str): 报错正文，作为异常消息.
            status_code (int): HTTP 状态码，不可为 None，表示后端确实给出了响应.
            method (str): 请求方法，大小写由调用方决定.
            url (str): 去掉查询串与片段后的 URL，调用方负责脱敏.
            body (str, optional): 响应体片段，默认空串；调用方应限制长度，避免大对象进内存.

        设计逻辑：扩展属性用关键字参数传入，避免位置参数顺序变化破坏兼容性；
        状态码等字段直接挂在异常上，让监控侧无需解析消息文本.
        """
        super().__init__(message)
        self.status_code = status_code
        self.method = method
        self.url = url
        self.body = body

    def __reduce__(self) -> tuple[object, tuple[object, ...]]:
        """保留消息与扩展属性，使异常可跨进程传递与拷贝.

        Returns:
            tuple[object, tuple[object, ...]]: 重建函数与其参数.

        设计逻辑：`Exception.__reduce__` 只保留 `args`，会丢掉状态码等属性；
        因此显式序列化 `__dict__`，保证 pickle / copy 后的异常仍可被日志完整读取.
        """
        return (_rebuild_response_error, (type(self), str(self), dict(self.__dict__)))


class ClientServerError(ClientResponseError):
    """后端自身故障（HTTP 5xx 一类），应计入熔断失败.

    Args:
        message (str): 报错正文.
        status_code (int): HTTP 状态码.
        method (str): 请求方法.
        url (str): 去掉查询串与片段后的 URL.
        body (str, optional): 响应体片段，默认空串.

    设计逻辑：区分客户端 4xx 与服务端 5xx，只有后者反映后端健康；
    是否计入熔断失败取决于调用方传给 `failure_on` 的集合，HTTP 客户端应显式加入本类型；
    继承 `ClientResponseError` 复用上下文字段，便于同时记录状态码与请求上下文.
    """


def _rebuild_response_error(
    cls: type[ClientResponseError],
    message: str,
    state: dict[str, object],
) -> ClientResponseError:
    """重建 `ClientResponseError`，供 pickle / copy 使用.

    Args:
        cls (type[ClientResponseError]): 目标异常类型.
        message (str): 异常消息.
        state (dict[str, object]): 原始 `__dict__`，包含状态码、方法、URL 与响应体.

    Returns:
        ClientResponseError: 重建后的异常.
    """
    err = cls.__new__(cls)
    BaseException.__init__(err, message)
    err.__dict__.update(state)
    return err


__all__ = (
    "ClientCircuitOpenError",
    "ClientConfigError",
    "ClientConnectionError",
    "ClientError",
    "ClientOperationError",
    "ClientPoolExhaustedError",
    "ClientResponseError",
    "ClientServerError",
    "ClientStateError",
    "ClientTimeoutError",
)
