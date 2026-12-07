import json
import logging

import pytest

from retailflow.config import ConfigError, load_settings
from retailflow.logging_utils import JsonFormatter


def test_defaults_to_demo_mode():
    settings = load_settings(env={})
    assert settings.is_demo
    assert settings.snowflake is None
    assert settings.duckdb_path.name == "retailflow.duckdb"


def test_rejects_unknown_mode():
    with pytest.raises(ConfigError, match="RETAILFLOW_MODE"):
        load_settings(env={"RETAILFLOW_MODE": "postgres"})


def test_snowflake_mode_lists_missing_variables():
    with pytest.raises(ConfigError) as exc:
        load_settings(env={"RETAILFLOW_MODE": "snowflake", "SNOWFLAKE_ACCOUNT": "acc"})
    message = str(exc.value)
    assert "SNOWFLAKE_USER" in message
    assert "SNOWFLAKE_PRIVATE_KEY_PATH or SNOWFLAKE_PASSWORD" in message


def test_snowflake_errors_never_echo_secret_values():
    env = {
        "RETAILFLOW_MODE": "snowflake",
        "SNOWFLAKE_ACCOUNT": "acc",
        "SNOWFLAKE_USER": "svc",
        "SNOWFLAKE_WAREHOUSE": "wh",
        "SNOWFLAKE_DATABASE": "db",
        "SNOWFLAKE_PRIVATE_KEY_PATH": "/nonexistent/secret-key-path.p8",
    }
    with pytest.raises(ConfigError) as exc:
        load_settings(env=env)
    assert "secret-key-path" not in str(exc.value)


def test_snowflake_key_pair_config(tmp_path):
    key = tmp_path / "rsa_key.p8"
    key.write_text("dummy")
    env = {
        "RETAILFLOW_MODE": "snowflake",
        "SNOWFLAKE_ACCOUNT": "acc",
        "SNOWFLAKE_USER": "svc",
        "SNOWFLAKE_WAREHOUSE": "wh",
        "SNOWFLAKE_DATABASE": "db",
        "SNOWFLAKE_PRIVATE_KEY_PATH": str(key),
    }
    settings = load_settings(env=env)
    kwargs = settings.snowflake.connect_kwargs(settings.snowflake.loader_role)
    assert kwargs["role"] == "RETAILFLOW_LOADER"
    assert kwargs["private_key_file"] == str(key)
    assert "password" not in kwargs


def test_json_formatter_includes_extra_fields():
    record = logging.makeLogRecord(
        {"msg": "file_loaded", "levelname": "INFO", "name": "t", "batch_id": "b1", "rows": 3}
    )
    payload = json.loads(JsonFormatter().format(record))
    assert payload["event"] == "file_loaded"
    assert payload["batch_id"] == "b1"
    assert payload["rows"] == 3
