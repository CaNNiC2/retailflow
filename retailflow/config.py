"""Runtime configuration loaded from environment variables (and an optional .env file).

Two modes:
- demo: everything runs against a local DuckDB file. Useful without a Snowflake account.
- snowflake: ingestion, dbt and the dashboard use a real Snowflake account.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
VALID_MODES = ("demo", "snowflake")
REQUIRED_SNOWFLAKE_VARS = (
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_WAREHOUSE",
    "SNOWFLAKE_DATABASE",
)


class ConfigError(ValueError):
    """Raised when configuration is missing or invalid. Never includes secret values."""


@dataclass(frozen=True)
class SnowflakeConfig:
    account: str
    user: str
    warehouse: str
    database: str
    private_key_path: str | None
    private_key_passphrase: str | None
    password: str | None
    loader_role: str
    transformer_role: str
    analyst_role: str

    def connect_kwargs(self, role: str) -> dict:
        """Keyword arguments for snowflake.connector.connect()."""
        kwargs = {
            "account": self.account,
            "user": self.user,
            "warehouse": self.warehouse,
            "database": self.database,
            "role": role,
            "enable_server_session_keep_alive_auto_detection": True,
        }
        if self.private_key_path:
            kwargs["private_key_file"] = self.private_key_path
            if self.private_key_passphrase:
                kwargs["private_key_password"] = self.private_key_passphrase
        else:
            kwargs["password"] = self.password
        return kwargs


@dataclass(frozen=True)
class Settings:
    mode: str
    landing_dir: Path
    duckdb_path: Path
    snowflake: SnowflakeConfig | None

    @property
    def is_demo(self) -> bool:
        return self.mode == "demo"


def _resolve(path: str) -> Path:
    p = Path(path)
    return p if p.is_absolute() else PROJECT_ROOT / p


def load_settings(env: dict[str, str] | None = None, load_env_file: bool = True) -> Settings:
    """Build Settings from a mapping (defaults to os.environ) and validate it."""
    if env is None:
        if load_env_file:
            load_dotenv(PROJECT_ROOT / ".env", override=False)
        env = dict(os.environ)

    mode = env.get("RETAILFLOW_MODE", "demo").strip().lower()
    if mode not in VALID_MODES:
        raise ConfigError(f"RETAILFLOW_MODE must be one of {VALID_MODES}, got {mode!r}")

    snowflake = None
    if mode == "snowflake":
        missing = [name for name in REQUIRED_SNOWFLAKE_VARS if not env.get(name)]
        key_path = env.get("SNOWFLAKE_PRIVATE_KEY_PATH") or None
        password = env.get("SNOWFLAKE_PASSWORD") or None
        if not key_path and not password:
            missing.append("SNOWFLAKE_PRIVATE_KEY_PATH or SNOWFLAKE_PASSWORD")
        if missing:
            raise ConfigError("Missing Snowflake settings: " + ", ".join(missing))
        if key_path and not Path(key_path).expanduser().is_file():
            raise ConfigError("SNOWFLAKE_PRIVATE_KEY_PATH does not point to a file")
        snowflake = SnowflakeConfig(
            account=env["SNOWFLAKE_ACCOUNT"],
            user=env["SNOWFLAKE_USER"],
            warehouse=env["SNOWFLAKE_WAREHOUSE"],
            database=env["SNOWFLAKE_DATABASE"],
            private_key_path=str(Path(key_path).expanduser()) if key_path else None,
            private_key_passphrase=env.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None,
            password=password,
            loader_role=env.get("SNOWFLAKE_LOADER_ROLE", "RETAILFLOW_LOADER"),
            transformer_role=env.get("SNOWFLAKE_TRANSFORMER_ROLE", "RETAILFLOW_TRANSFORMER"),
            analyst_role=env.get("SNOWFLAKE_ANALYST_ROLE", "RETAILFLOW_ANALYST"),
        )

    return Settings(
        mode=mode,
        landing_dir=_resolve(env.get("RETAILFLOW_LANDING_DIR", "data/landing")),
        duckdb_path=_resolve(env.get("RETAILFLOW_DUCKDB_PATH", "data/retailflow.duckdb")),
        snowflake=snowflake,
    )
