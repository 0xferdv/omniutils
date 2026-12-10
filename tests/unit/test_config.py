"""配置加载的优先级、类型转换与密钥脱敏."""

from __future__ import annotations

import traceback
from dataclasses import dataclass
from pathlib import Path

import pytest

from omniutils.config import ConfigBase, ConfigError, load_config, mask_secret


@dataclass(frozen=True)
class SampleConfig(ConfigBase):
    """测试用配置，覆盖四种简单标量与可选字段."""

    host: str = "localhost"
    port: int = 8000
    ratio: float = 0.5
    debug: bool = False
    note: str | None = None


@dataclass(frozen=True)
class RequiredConfig(ConfigBase):
    """测试缺少必填字段时的报错."""

    name: str


def test_toml_values_are_loaded_and_converted(tmp_path: Path) -> None:
    """TOML 提供字段值，int 写入 float 字段时统一为 float."""
    path = tmp_path / "config.toml"
    path.write_text(
        'host = "example"\nport = 9000\nratio = 1\ndebug = true\n',
        encoding="utf-8",
    )

    config = SampleConfig.load_config(toml_path=path, environ={})

    assert config == SampleConfig(host="example", port=9000, ratio=1.0, debug=True)


def test_environment_overrides_toml(tmp_path: Path) -> None:
    """环境变量优先级高于 TOML，且前缀去掉后匹配大写字段名."""
    path = tmp_path / "config.toml"
    path.write_text('host = "from-toml"\nport = 1\n', encoding="utf-8")

    config = SampleConfig.load_config(
        env_prefix="APP_",
        toml_path=path,
        environ={"APP_HOST": "from-env", "APP_PORT": "2", "APP_DEBUG": "yes"},
    )

    assert config.host == "from-env"
    assert config.port == 2
    assert config.debug is True


def test_process_environment_is_ignored_without_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    """默认不读进程环境：PATH 等系统变量不能静默覆盖同名字段."""
    monkeypatch.setenv("PATH", "0")
    monkeypatch.setenv("PORT", "0")

    @dataclass(frozen=True)
    class EnvConfig(ConfigBase):
        path: int = 1
        port: int = 2

    config = EnvConfig.load_config()
    assert config.path == 1
    assert config.port == 2


def test_empty_prefix_requires_exact_uppercase_name() -> None:
    """空前缀只接受字段名大写形式，大小写不匹配的变量被忽略."""
    config = SampleConfig.load_config(environ={"PORT": "7000", "port": "1", "UNRELATED": "x"})

    assert config.port == 7000


def test_environment_converts_simple_types() -> None:
    """bool、int、float 从文本转换；字符串保持原样."""
    config = SampleConfig.load_config(
        env_prefix="CFG_",
        environ={
            "CFG_HOST": " host ",
            "CFG_PORT": " 42 ",
            "CFG_RATIO": "1.5",
            "CFG_DEBUG": "OFF",
            "CFG_NOTE": "kept",
        },
    )

    assert config.host == " host "
    assert config.port == 42
    assert config.ratio == 1.5
    assert config.debug is False
    assert config.note == "kept"


@pytest.mark.parametrize("raw", ["true", "1", "YES", "On"])
def test_truthy_environment_tokens(raw: str) -> None:
    """常见真值文本都解析为 True."""
    config = SampleConfig.load_config(env_prefix="CFG_", environ={"CFG_DEBUG": raw})

    assert config.debug is True


def test_invalid_float_environment_value_is_a_config_error() -> None:
    """float 环境变量无法解析时抛 ConfigError，而不是 UnboundLocalError."""
    with pytest.raises(ConfigError):
        SampleConfig.load_config(env_prefix="CFG_", environ={"CFG_RATIO": "abc"})


def test_toml_float_overflow_is_a_config_error(tmp_path: Path) -> None:
    """超出 float 范围的 TOML 整数按类型转换失败处理，不向调用方漏 OverflowError."""
    path = tmp_path / "config.toml"
    path.write_text(f"ratio = {10**400}\n", encoding="utf-8")

    with pytest.raises(ConfigError):
        SampleConfig.load_config(toml_path=path, environ={})


def test_unknown_toml_key_is_rejected(tmp_path: Path) -> None:
    """TOML 未知键直接报错，帮助发现拼写错误."""
    path = tmp_path / "config.toml"
    path.write_text("prot = 1\n", encoding="utf-8")

    with pytest.raises(ConfigError, match="unknown keys"):
        SampleConfig.load_config(toml_path=path, environ={})


def test_unknown_prefixed_environment_variable_is_rejected() -> None:
    """带前缀的未知字段视为配置错误."""
    with pytest.raises(ConfigError, match="unknown environment variable"):
        SampleConfig.load_config(env_prefix="APP_", environ={"APP_NOPE": "1"})


def test_unrelated_environment_variables_are_ignored() -> None:
    """前缀不匹配的变量不影响加载."""
    config = SampleConfig.load_config(
        env_prefix="APP_",
        environ={"OTHER_PORT": "1", "APP_PORT": "2"},
    )

    assert config.port == 2


def test_toml_type_mismatch_is_rejected(tmp_path: Path) -> None:
    """TOML 类型不匹配在构造前报 ConfigError."""
    path = tmp_path / "config.toml"
    path.write_text('port = "9000"\n', encoding="utf-8")

    with pytest.raises(ConfigError, match="port must be an integer"):
        SampleConfig.load_config(toml_path=path, environ={})


def test_invalid_environment_value_is_rejected() -> None:
    """无法解析的环境变量文本报 ConfigError."""
    with pytest.raises(ConfigError, match="port must be an integer"):
        SampleConfig.load_config(env_prefix="APP_", environ={"APP_PORT": "not-a-number"})

    with pytest.raises(ConfigError, match="debug must be a boolean"):
        SampleConfig.load_config(env_prefix="APP_", environ={"APP_DEBUG": "maybe"})


def test_missing_required_field_is_rejected() -> None:
    """没有默认值且来源缺失的字段报 ConfigError."""
    with pytest.raises(ConfigError, match="missing required config fields: name"):
        RequiredConfig.load_config(environ={})


def test_missing_toml_file_is_rejected(tmp_path: Path) -> None:
    """显式传入的 TOML 文件必须存在."""
    with pytest.raises(ConfigError, match="cannot read config file"):
        SampleConfig.load_config(toml_path=tmp_path / "missing.toml", environ={})


def test_invalid_toml_is_rejected(tmp_path: Path) -> None:
    """TOML 语法错误转换为 ConfigError."""
    path = tmp_path / "config.toml"
    path.write_text("port = [\n", encoding="utf-8")

    with pytest.raises(ConfigError, match="invalid TOML"):
        SampleConfig.load_config(toml_path=path, environ={})


def test_non_dataclass_is_rejected() -> None:
    """基类只能绑定 dataclass 子类."""

    class NotAConfig(ConfigBase):
        pass

    with pytest.raises(ConfigError, match="must be a dataclass"):
        NotAConfig.load_config(environ={})


def test_unsupported_environment_field_type_is_rejected() -> None:
    """复杂类型无法从环境变量文本安全转换."""

    @dataclass(frozen=True)
    class ComplexConfig(ConfigBase):
        items: tuple[str, ...] = ()

    with pytest.raises(ConfigError, match="unsupported type"):
        ComplexConfig.load_config(env_prefix="APP_", environ={"APP_ITEMS": "a,b"})


def test_post_init_error_does_not_retain_sensitive_text() -> None:
    """校验异常只保留类型，不在消息、context 或格式化 traceback 中泄露密钥."""
    sensitive_text = "s3cret-value"

    @dataclass(frozen=True)
    class TokenConfig(ConfigBase):
        token: str = ""

        def __post_init__(self) -> None:
            if self.token != "valid":  # noqa: S105 - 测试用固定校验值，不是真实凭据
                raise ValueError(f"invalid token: {self.token}")

    with pytest.raises(ConfigError, match="details suppressed") as info:
        TokenConfig.load_config(environ={"TOKEN": sensitive_text})
    error = info.value
    assert error.__cause__ is None
    assert error.__context__ is None
    rendered = "".join(traceback.format_exception(type(error), error, error.__traceback__))
    assert sensitive_text not in str(error)
    assert sensitive_text not in rendered


def test_environment_parse_error_does_not_retain_raw_input() -> None:
    """整数转换失败不得在异常链中保留原始环境变量."""
    sensitive_text = "s3cret-value"
    with pytest.raises(ConfigError, match="port must be an integer") as info:
        SampleConfig.load_config(environ={"PORT": sensitive_text})
    error = info.value
    assert error.__cause__ is None
    assert error.__context__ is None
    rendered = "".join(traceback.format_exception(type(error), error, error.__traceback__))
    assert sensitive_text not in rendered


def test_module_level_load_config_delegates() -> None:
    """模块级入口接受配置类型，行为与类方法一致."""
    config = load_config(SampleConfig, environ={"HOST": "dynamic"})

    assert config.host == "dynamic"


def test_mask_secret_never_exposes_original_value() -> None:
    """脱敏占位符不含原值，也不区分长度."""
    assert mask_secret("super-secret") == "***"
    assert mask_secret("x") == "***"
    assert mask_secret("") == ""
    assert mask_secret(None) == ""
    assert "super-secret" not in mask_secret("super-secret")
