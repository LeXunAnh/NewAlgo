"""
config.py — Tải cấu hình tự động từ .env 
========================================================================

"""
from ssi_sdk import Config
from dotenv import load_dotenv
import os, re
from dataclasses import dataclass, field
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

load_dotenv(".env")

""" Config no OTP for market data"""
config1 = Config(
    client_id=os.getenv("SSI_CLIENT_ID"),
    api_key=os.getenv("SSI_API_KEY"),
    api_secret=os.getenv("SSI_API_SECRET"),
    log_level="DEBUG",
    max_retries=3,
    retry_delay_ms=1.0,
    rate_limit_per_second=5
)

""" Config must have OTP for streaming/trading data"""
config2 = Config(
    client_id=os.getenv("SSI_CLIENT_ID"),
    api_key=os.getenv("SSI_API_KEY"),
    api_secret=os.getenv("SSI_API_SECRET"),
    private_key=os.getenv("SSI_PRIVATE_KEY"),
    log_level="DEBUG",
    max_retries=3,
    retry_delay_ms=1.0,
    rate_limit_per_second=5
)

# ---- Database ---------------------------------------------------------
class ConfigError(ValueError):
    """Invalid or missing configuration. Messages never contain secrets."""


_SCHEMA_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")


@dataclass(frozen=True)
class DbSettings:
    # repr=False: the URI contains the password and must never reach logs/tracebacks.
    uri: str = field(repr=False)
    schema: str = "public"
    pool_size: int = 5
    max_overflow: int = 5
    connect_timeout_s: int = 5
    statement_timeout_ms: int = 10_000

    @property
    def safe_url(self) -> str:
        """URL with the password masked, safe to log and display."""
        return make_url(self.uri).render_as_string(hide_password=True)


def _int_env(name: str, default: int, minimum: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer, got {raw!r}.") from None
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}.")
    return value


def load_db_settings() -> DbSettings:
    """Read and validate DB settings from the environment (.env).

    Required: DB_URI, e.g. postgresql+psycopg2://user:password@localhost:5432/stockdb
    Optional: DB_SCHEMA (default public), DB_POOL_SIZE, DB_MAX_OVERFLOW,
              DB_CONNECT_TIMEOUT_S, DB_STATEMENT_TIMEOUT_MS.
    """
    uri = (os.getenv("DB_URI") or "").strip()
    if not uri:
        raise ConfigError(
            "DB_URI is not set. Add it to .env, e.g. "
            "DB_URI=postgresql+psycopg2://user:password@localhost:5432/stockdb"
        )
    try:
        url = make_url(uri)
    except ArgumentError:
        # Do not chain: the original message may echo part of the URI.
        raise ConfigError(
            "DB_URI is not a valid database URL. Percent-encode special characters "
            "in the password (e.g. '@' -> %40, ':' -> %3A, '/' -> %2F)."
        ) from None
    if url.drivername != "postgresql+psycopg2":
        raise ConfigError(
            f"DB_URI driver must be 'postgresql+psycopg2', got {url.drivername!r}."
        )
    if not url.database:
        raise ConfigError("DB_URI must include a database name (.../stockdb).")

    schema = (os.getenv("DB_SCHEMA") or "public").strip()
    if not _SCHEMA_RE.fullmatch(schema):
        raise ConfigError(f"DB_SCHEMA is not a valid identifier: {schema!r}.")

    return DbSettings(
        uri=uri,
        schema=schema,
        pool_size=_int_env("DB_POOL_SIZE", 5, 1),
        max_overflow=_int_env("DB_MAX_OVERFLOW", 5, 0),
        connect_timeout_s=_int_env("DB_CONNECT_TIMEOUT_S", 5, 1),
        statement_timeout_ms=_int_env("DB_STATEMENT_TIMEOUT_MS", 10_000, 100),
    )
