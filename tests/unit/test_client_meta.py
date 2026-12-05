"""客户端配置对象的校验、脱敏与异常层级."""

from __future__ import annotations

import copy
import pickle
from pathlib import Path

import pytest

from omniutils.client.errors import (
    ClientConfigError,
    ClientPoolExhaustedError,
    ClientResponseError,
    ClientServerError,
    ClientTimeoutError,
)
from omniutils.client.httpx import HttpxMeta
from omniutils.client.rds import RdsMeta
from omniutils.client.rmq import RmqMeta
from omniutils.client.sql import PgSqlMeta, SqlMeta


def test_sql_meta_sqlite_validation() -> None:
    """SQLite 的驱动组合约束."""
    memory = SqlMeta(driver="sqlite", database=":memory:", max_size=1)
    assert memory.port == 0
    with pytest.raises(ClientConfigError):
        SqlMeta(driver="sqlite", database=":memory:", max_size=2)
    with pytest.raises(ClientConfigError):
        SqlMeta(driver="sqlite", database="x.db", host="h")
    with pytest.raises(ClientConfigError):
        SqlMeta(driver="mysql", database="d", host="", user="u", port=3306)


def test_pg_meta_defaults() -> None:
    """PostgreSQL 覆盖 driver/port, 并校验 ssl_mode."""
    meta = PgSqlMeta(database="d", host="h", user="u", password="p")
    assert (meta.driver, meta.port, meta.ssl_mode) == ("postgres", 5432, "prefer")
    with pytest.raises(ClientConfigError):
        PgSqlMeta(database="d", host="h", user="u", password="p", ssl_mode="bogus")


def test_meta_from_mapping_rejects_unknown_and_missing() -> None:
    """from_mapping 严格拒绝未知键与缺失必填键."""
    with pytest.raises(ClientConfigError, match="unknown keys"):
        SqlMeta.from_mapping({"driver": "sqlite", "database": "x", "extra": 1})
    with pytest.raises(ClientConfigError, match="missing required keys"):
        RdsMeta.from_mapping({})


def test_describe_hides_credentials() -> None:
    """配置摘要不输出 repr=False 的字段."""
    meta = SqlMeta(driver="mysql", database="d", host="h", user="u", password="secret", port=3306)
    assert "secret" not in meta.describe()
    assert "password" not in meta.describe()


def test_httpx_meta_masks_headers_and_validates() -> None:
    """默认请求头不进 repr/describe, 非法 URL 与换行头被拒绝."""
    meta = HttpxMeta(base_url="https://example.test", headers={"Authorization": "Bearer secret"})
    assert "secret" not in repr(meta)
    assert "secret" not in meta.describe()
    with pytest.raises(ClientConfigError):
        HttpxMeta(base_url="ftp://example.test")
    with pytest.raises(ClientConfigError):
        HttpxMeta(headers={"X-Test": "bad\nvalue"})
    with pytest.raises(ClientConfigError):
        HttpxMeta(headers={"": "value"})


def test_httpx_meta_rejects_non_ascii_and_invalid_header_names() -> None:
    """请求头必须在配置期满足 httpx 的 ASCII 与 token 约束."""
    with pytest.raises(ClientConfigError, match="ASCII"):
        HttpxMeta(headers={"X-Test": "café"})
    with pytest.raises(ClientConfigError, match="token"):
        HttpxMeta(headers={"Bad Header": "value"})


def test_httpx_meta_proxy_error_does_not_echo_credentials() -> None:
    """代理 URL 非法时错误消息不回显用户名/口令."""
    with pytest.raises(ClientConfigError) as info:
        HttpxMeta(proxy="ftp://user:secret@proxy.test")
    message = str(info.value)
    assert "secret" not in message
    assert "user" not in message


def test_httpx_meta_pickle_deepcopy_and_hash() -> None:
    """配置可跨进程传递/深拷贝, 只读请求头重建后内容不变."""
    meta = HttpxMeta(
        base_url="https://example.test",
        headers={"X-Token": "abc"},
        proxy="http://proxy.test:8080",
    )
    restored = pickle.loads(pickle.dumps(meta))
    assert restored == meta
    assert dict(restored.headers) == {"X-Token": "abc"}
    cloned = copy.deepcopy(meta)
    assert cloned == meta
    assert dict(cloned.headers) == {"X-Token": "abc"}
    assert hash(restored) == hash(meta)
    assert hash(cloned) == hash(meta)


def test_httpx_meta_accepts_pathlike_verify(tmp_path: Path) -> None:
    """CA 路径接受 PathLike，并归一化成 str 以便序列化与比较."""
    ca = tmp_path / "ca.pem"
    meta = HttpxMeta(verify=ca)
    assert meta.verify == str(ca)
    with pytest.raises(ClientConfigError):
        HttpxMeta(verify="")
    with pytest.raises(ClientConfigError):
        HttpxMeta(verify=b"ca.pem")  # type: ignore[arg-type]


def test_response_error_pickle_and_copy_preserve_fields() -> None:
    """响应异常跨进程/拷贝后保留状态码、方法与脱敏 URL."""
    err = ClientServerError("GET /x 返回 503", status_code=503, method="GET", url="/x", body="busy")
    for rebuilt in (pickle.loads(pickle.dumps(err)), copy.copy(err), copy.deepcopy(err)):
        assert type(rebuilt) is ClientServerError
        assert str(rebuilt) == "GET /x 返回 503"
        assert rebuilt.status_code == 503
        assert rebuilt.method == "GET"
        assert rebuilt.url == "/x"
        assert rebuilt.body == "busy"
    plain = ClientResponseError("bad", status_code=400, method="POST", url="/y")
    assert pickle.loads(pickle.dumps(plain)).status_code == 400


def test_rds_and_rmq_meta_validation() -> None:
    """Redis / RabbitMQ 的端口与 TLS 组合约束."""
    with pytest.raises(ClientConfigError):
        RdsMeta(host="h", port=0, db=0, password="")
    assert RdsMeta(host="h", port=6379, db=0, password="p").ssl is False
    with pytest.raises(ClientConfigError):
        RmqMeta(host="h", user="u", password="p", ssl_keyfile="key.pem")


def test_error_hierarchy() -> None:
    """连接池耗尽属于超时, 调用方可按超时统一捕获."""
    assert issubclass(ClientPoolExhaustedError, ClientTimeoutError)
