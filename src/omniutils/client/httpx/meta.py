#!/usr/bin/python3

# @Author : 0xfe
# @File   : meta.py
# @Time   : 2026/12/05

"""HTTP 连接与策略配置.

职责：定义不可变的 `HttpxMeta`，把连接池上限、超时、TLS、代理、请求头与
重试/熔断策略收敛到一个可在进程内共享的对象.
依赖方向：只依赖客户端基类、校验工具与 resilience，不依赖具体客户端，
因此同步与异步实现都能复用同一份配置.
关键取舍：所有校验前移到构造期；URL 中的凭据与请求头不进入 repr；
`headers` 复制为只读映射，避免连接池建立后配置被外部修改.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any
from urllib.parse import urlsplit

from omniutils.client.errors import ClientConfigError
from omniutils.client.meta import MetaBase, require_bool, require_int, require_number, require_text
from omniutils.client.resilience import CircuitConfig, RetryPolicy
from omniutils.utils.log_safety import redact_url

_HEADER_NAME = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")


@dataclass(frozen=True)
class HttpxMeta(MetaBase):
    """HTTP 连接与策略配置.

    不可变 dataclass，所有校验在构造期完成，配置错误不会拖到第一次网络调用.
    `headers` 与 `proxy` 标记 `repr=False`，`describe()` 和异常日志不会输出
    请求头与代理地址；`headers` 在此复制成只读映射，调用方后续修改原字典
    不会影响已经建立的连接池.

    设计逻辑：配置和连接池生命周期解耦，`HttpxClient` 可在任意进程/线程
    持有同一份元数据；不可变对象也适合放进注册表做同名同配置比较.
    `base_url` 拒绝内嵌凭据，凭据只能通过请求头或代理传递，避免出现在日志.

    Args:
        base_url (str, optional): 基础地址，默认空串，表示调用时必须给绝对 URL.
        headers (Mapping[str, str], optional): 默认请求头，默认空映射；
            构造时复制并转为只读，键值必须是字符串且不能含控制字符.
        timeout (float, optional): 单次尝试的读写/池等待超时秒数，默认 10.0，
            必须大于 0；每次重试都会重新计时，不是整个调用链的总预算.
        connect_timeout (float, optional): 单次尝试的建连超时秒数，默认 5.0，
            必须大于 0；同样按每次尝试重新计时.
        max_connections (int, optional): 连接池上限，默认 100，必须大于 0.
        max_keepalive (int, optional): 空闲长连接上限，默认 20，
            必须在 `[0, max_connections]` 内.
        verify (bool | str | os.PathLike, optional): TLS 校验开关或 CA 路径，
            默认 `True`；路径不能为空.
        trust_env (bool, optional): 是否读取代理相关环境变量，默认 `True`.
        proxy (str | None, optional): 显式代理 URL，默认 `None`；
            只接受带主机的 `http`/`https` 地址.
        follow_redirects (bool, optional): 是否自动跟随重定向，默认 `False`.
        raise_for_status (bool, optional): 4xx/5xx 是否抛异常，默认 `True`.
        retry (RetryPolicy, optional): 重试策略，默认 `RetryPolicy()`.
        circuit (CircuitConfig, optional): 熔断策略，默认 `CircuitConfig()`.

    Returns:
        HttpxMeta: 校验通过后构造出的不可变配置实例.

    Raises:
        ClientConfigError: 任一字段不合法.

    Attributes:
        base_url (str): 基础地址，空串表示调用时必须给绝对 URL.
        headers (Mapping[str, str]): 默认请求头，构造时转成只读映射，不进日志.
        timeout (float): 单次尝试的读写/池等待超时秒数；重试按每次尝试重新计时.
        connect_timeout (float): 单次尝试的建连超时秒数.
        max_connections (int): 连接池上限.
        max_keepalive (int): 空闲长连接上限.
        verify (bool | str | os.PathLike): TLS 校验开关，或 CA 文件路径.
        trust_env (bool): 是否读取 HTTP_PROXY / NO_PROXY 等环境变量.
        proxy (str | None): 显式代理 URL，`None` 表示不指定，且不进日志.
        follow_redirects (bool): 是否自动跟随重定向.
        raise_for_status (bool): 非 2xx/3xx 是否抛 `ClientResponseError`.
        retry (RetryPolicy): 重试策略.
        circuit (CircuitConfig): 熔断策略.
    """

    base_url: str = ""
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    timeout: float = 10.0
    connect_timeout: float = 5.0
    max_connections: int = 100
    max_keepalive: int = 20
    verify: bool | str | os.PathLike[str] = True
    trust_env: bool = True
    proxy: str | None = field(default=None, repr=False)
    follow_redirects: bool = False
    raise_for_status: bool = True
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    circuit: CircuitConfig = field(default_factory=CircuitConfig)

    def __post_init__(self) -> None:
        """校验 URL、请求头与策略参数，`headers` 在此转成只读映射.

        设计逻辑：frozen dataclass 只在构造期有机会规范化，之后不可变；
        URL 凭据拒绝、请求头控制字符注入检查、`PathLike` 归一都集中在这里，
        保证运行期拿到的配置一定满足客户端假设.
        先把 `headers` 复制成普通 dict 再校验，最后替换为只读映射，
        调用方随后修改原字典不会影响本对象.

        Args:
            无.

        Returns:
            无.

        Raises:
            ClientConfigError: URL、请求头、超时、连接数、TLS、
                代理或重试/熔断策略任一不合法.
        """
        require_text(self.base_url, "HttpxMeta.base_url", allow_empty=True)
        if self.base_url and not self.base_url.startswith(("http://", "https://")):
            # 错误消息会进入启动日志；把 DSN 误传成 base_url 时不能回显口令.
            raise ClientConfigError(
                f"HttpxMeta.base_url must start with http:// or https://; got {redact_url(self.base_url)!r}"
            )
        parsed_base = None
        if self.base_url:
            try:
                parsed_base = urlsplit(self.base_url)
            except ValueError as err:
                raise ClientConfigError(f"HttpxMeta.base_url is not a valid URL: {err}") from err
        if parsed_base is not None and (parsed_base.username or parsed_base.password):
            raise ClientConfigError("HttpxMeta.base_url must not contain credentials; pass them via headers or proxy")
        if parsed_base is not None and not parsed_base.hostname:
            raise ClientConfigError(f"HttpxMeta.base_url has no host: {redact_url(self.base_url)!r}")
        if not isinstance(self.headers, Mapping):
            raise ClientConfigError(f"HttpxMeta.headers must be a mapping; got {type(self.headers).__name__}")
        normalized: dict[str, str] = {}
        for key, value in dict(self.headers).items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise ClientConfigError("HttpxMeta.headers keys and values must be strings")
            # 复用统一校验：拒绝空请求头名与 CR/LF/DEL 等控制字符，防止头注入.
            require_text(key, "HttpxMeta.headers key")
            require_text(value, "HttpxMeta.headers value", allow_empty=True)
            if _HEADER_NAME.fullmatch(key) is None:
                raise ClientConfigError("HttpxMeta.headers key must be a valid HTTP token")
            try:
                value.encode("ascii")
            except UnicodeEncodeError as err:
                # httpx 在编码请求头时使用 ASCII；配置期拒绝可避免首次请求泄露原始编码异常.
                raise ClientConfigError("HttpxMeta.headers value must contain ASCII characters only") from err
            normalized[key] = value
        object.__setattr__(self, "headers", MappingProxyType(normalized))
        require_number(self.timeout, "HttpxMeta.timeout", minimum=0, exclusive_min=True)
        require_number(self.connect_timeout, "HttpxMeta.connect_timeout", minimum=0, exclusive_min=True)
        require_int(self.max_connections, "HttpxMeta.max_connections", minimum=1)
        require_int(self.max_keepalive, "HttpxMeta.max_keepalive", minimum=0, maximum=self.max_connections)
        if isinstance(self.verify, os.PathLike):
            # httpx 只接受 str 路径；PathLike 统一转成 str，后续序列化/比较才不会因类型漂移.
            try:
                verify_path = os.fspath(self.verify)
            except TypeError as err:
                raise ClientConfigError("HttpxMeta.verify path cannot be converted to a string") from err
            if not isinstance(verify_path, str):
                raise ClientConfigError("HttpxMeta.verify does not support bytes paths")
            object.__setattr__(self, "verify", verify_path)
        if not isinstance(self.verify, (bool, str)):
            raise ClientConfigError("HttpxMeta.verify must be a bool or a CA file path")
        if isinstance(self.verify, str) and not self.verify.strip():
            raise ClientConfigError("HttpxMeta.verify path must not be empty")
        require_bool(self.trust_env, "HttpxMeta.trust_env")
        if self.proxy is not None:
            require_text(self.proxy, "HttpxMeta.proxy")
            try:
                parsed_proxy = urlsplit(self.proxy)
            except ValueError as err:
                raise ClientConfigError(f"HttpxMeta.proxy is not a valid URL: {err}") from err
            if parsed_proxy.scheme not in {"http", "https"} or not parsed_proxy.hostname:
                # 不输出完整代理 URL：错误消息会进入日志，URL 里可能带用户名/口令.
                raise ClientConfigError(
                    f"HttpxMeta.proxy must be an http(s) URL with a host; got scheme={parsed_proxy.scheme!r}"
                )
        require_bool(self.follow_redirects, "HttpxMeta.follow_redirects")
        require_bool(self.raise_for_status, "HttpxMeta.raise_for_status")
        if not isinstance(self.retry, RetryPolicy):
            raise ClientConfigError("HttpxMeta.retry must be a RetryPolicy")
        if not isinstance(self.circuit, CircuitConfig):
            raise ClientConfigError("HttpxMeta.circuit must be a CircuitConfig")

    def _state_without_headers(self) -> dict[str, Any]:
        """返回除 `headers` 外的字段状态，供拷贝与序列化重建使用.

        设计逻辑：`headers` 单独以普通 dict 传递，重建时才不会把
        `mappingproxy` 带进反序列化路径，也不会重复出现在构造参数里.

        Args:
            无.

        Returns:
            dict[str, Any]: 其余全部字段组成的浅拷贝字典.
        """
        state = dict(self.__dict__)
        state.pop("headers", None)
        return state

    def __hash__(self) -> int:
        """按字段内容计算哈希；`headers` 用排序后的条目参与计算.

        设计逻辑：`headers` 是映射，默认不可哈希；排序后转成 tuple，
        既保证相同配置得到相同哈希，也让映射的插入顺序不影响结果.
        该哈希用于注册表比对同名配置，不用于持久化，进程重启后不保证稳定.

        Args:
            无.

        Returns:
            int: 由全部字段内容派生的哈希值.
        """
        return hash(
            (
                self.base_url,
                tuple(sorted(self.headers.items())),
                self.timeout,
                self.connect_timeout,
                self.max_connections,
                self.max_keepalive,
                self.verify,
                self.trust_env,
                self.proxy,
                self.follow_redirects,
                self.raise_for_status,
                self.retry,
                self.circuit,
            )
        )

    def __deepcopy__(self, memo: dict[int, Any]) -> HttpxMeta:
        """深拷贝：重建 headers 字典，避免共享 mappingproxy.

        设计逻辑：`MappingProxyType` 不能被 `copy.deepcopy()` 复制，
        直接暴露给通用拷贝逻辑会报错；这里显式重建，保持对象不可变语义，
        同时让副本拥有独立的 headers 字典.

        Args:
            memo (dict[int, Any]): `copy` 模块的已复制对象映射，本实现无需使用.

        Returns:
            HttpxMeta: 校验过后重建的新实例.
        """
        return _rebuild_httpx_meta(dict(self.headers), self._state_without_headers())

    def __reduce__(self) -> tuple[Any, ...]:
        """序列化时把 mappingproxy 转成普通 dict，反序列化后重新校验.

        设计逻辑：`mappingproxy` 不可 pickle；重建函数强制再走一次
        `__post_init__`，反序列化不会绕过 URL、请求头等安全校验，
        也不会把不可变对象反序列化成可被静默篡改的状态.

        Args:
            无.

        Returns:
            tuple[Any, ...]: 重建函数及其参数（headers 字典与非 headers 状态）.
        """
        return (_rebuild_httpx_meta, (dict(self.headers), self._state_without_headers()))


def _rebuild_httpx_meta(headers: Mapping[str, str], state: dict[str, Any]) -> HttpxMeta:
    """用普通 dict 重建 `HttpxMeta`，确保 `__post_init__` 再次执行.

    设计逻辑：pickle 与深拷贝共用此入口，反序列化不直接恢复 `__dict__`，
    而是重新走构造流程，避免旧版本或被篡改的序列化数据绕过校验.

    Args:
        headers (Mapping[str, str]): 待恢复的请求头.
        state (dict[str, Any]): 除 `headers` 外的其余字段.

    Returns:
        HttpxMeta: 校验后重建的实例.
    """
    return HttpxMeta(headers=headers, **state)
