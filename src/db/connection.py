"""PostgreSQL connection owner (SQLAlchemy + psycopg2).

psycopg2 is synchronous, so every database call runs in a worker thread via
asyncio.to_thread() and never blocks the NiceGUI event loop.

Lifecycle (owned by main.py):
    app.on_startup(db.start)   -> builds the engine, runs one ping, never raises
    app.on_shutdown(db.close)  -> disposes the pool

Only read helpers live here (ping / list_tables / preview_table). Repositories
for orders, fills and positions should be added in db/ on top of `Database.engine`.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import MetaData, Table, create_engine, inspect, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from config import DbSettings

logger = logging.getLogger(__name__)

MAX_PREVIEW_ROWS = 200
MAX_CELL_CHARS = 200


class DbError(RuntimeError):
    """A database operation failed. The message is short and safe to show in the UI."""


@dataclass(frozen=True)
class DbHealth:
    ok: bool
    checked_at: datetime  # timezone-aware (UTC)
    latency_ms: float | None = None
    database: str | None = None
    server_version: str | None = None
    error: str | None = None


@dataclass(frozen=True)
class TableInfo:
    name: str
    estimated_rows: int | None  # planner estimate; None = never analyzed. NOT an exact count.


@dataclass(frozen=True)
class TablePreview:
    table: str
    columns: list[str]
    rows: list[list[str]]
    limit: int


def short_error(exc: BaseException) -> str:
    """First line of the driver message, truncated. Never includes the connection URI."""
    inner = getattr(exc, "orig", None) or exc
    lines = str(inner).strip().splitlines()
    message = lines[0] if lines else type(inner).__name__
    return message[:200]


def format_cell(value: Any) -> str:
    """Render a DB value for display. NULL stays distinguishable from an empty string."""
    if value is None:
        return "NULL"
    text_value = str(value)
    if len(text_value) > MAX_CELL_CHARS:
        return text_value[: MAX_CELL_CHARS - 1] + "\u2026"
    return text_value


_TABLES_SQL = text(
    """
    SELECT c.relname, c.reltuples::bigint
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = :schema AND c.relkind IN ('r', 'p')
    ORDER BY c.relname
    """
)


class Database:
    def __init__(self, settings: DbSettings) -> None:
        self._settings = settings
        self._engine: Engine | None = None
        self._startup_error: str | None = None

    # ---- lifecycle -------------------------------------------------
    @property
    def startup_error(self) -> str | None:
        return self._startup_error

    @property
    def schema(self) -> str:
        return self._settings.schema

    @property
    def engine(self) -> Engine:
        """For repositories in db/. Raises DbError if the engine could not be built."""
        return self._require_engine()

    async def start(self) -> None:
        """Build the pool and run one health check. Does not raise: the page shows the failure."""
        if self._engine is not None:
            return
        s = self._settings
        try:
            self._engine = create_engine(
                s.uri,
                pool_size=s.pool_size,
                max_overflow=s.max_overflow,
                pool_pre_ping=True,
                pool_recycle=1800,
                connect_args={
                    "connect_timeout": s.connect_timeout_s,
                    "options": f"-c statement_timeout={s.statement_timeout_ms}",
                },
            )
        except (SQLAlchemyError, ImportError) as exc:  # e.g. psycopg2 not installed
            self._startup_error = short_error(exc)
            logger.exception("Database engine could not be created: %s", s.safe_url)
            return
        self._startup_error = None
        health = await self.ping()
        if health.ok:
            logger.info("Database connected: %s (PostgreSQL %s, %.0f ms)", s.safe_url, health.server_version, health.latency_ms or 0)
        else:
            logger.warning("Database not reachable at startup: %s: %s", s.safe_url, health.error)

    async def close(self) -> None:
        engine, self._engine = self._engine, None
        if engine is not None:
            await asyncio.to_thread(engine.dispose)
            logger.info("Database pool closed")

    def _require_engine(self) -> Engine:
        if self._engine is None:
            raise DbError(self._startup_error or "Database not started.")
        return self._engine

    # ---- operations (async facade over sync implementations) --------
    async def ping(self) -> DbHealth:
        return await asyncio.to_thread(self._ping_sync)

    async def list_tables(self) -> list[TableInfo]:
        return await asyncio.to_thread(self._list_tables_sync)

    async def preview_table(self, table: str, limit: int = 50) -> TablePreview:
        return await asyncio.to_thread(self._preview_sync, table, limit)

    def _ping_sync(self) -> DbHealth:
        now = datetime.now(timezone.utc)
        if self._engine is None:
            return DbHealth(False, now, error=self._startup_error or "Database not started.")
        started = time.perf_counter()
        try:
            with self._engine.connect() as conn:
                name, version = conn.execute(
                    text("SELECT current_database(), current_setting('server_version')")
                ).one()
        except SQLAlchemyError as exc:
            logger.warning("Database ping failed: %s", type(exc).__name__)
            return DbHealth(False, now, error=short_error(exc))
        latency = (time.perf_counter() - started) * 1000
        return DbHealth(True, now, latency_ms=latency, database=name, server_version=version)

    def _list_tables_sync(self) -> list[TableInfo]:
        engine = self._require_engine()
        try:
            with engine.connect() as conn:
                rows = conn.execute(_TABLES_SQL, {"schema": self._settings.schema}).all()
        except SQLAlchemyError as exc:
            logger.exception("Listing tables failed")
            raise DbError(short_error(exc)) from exc
        return [TableInfo(name, count if count >= 0 else None) for name, count in rows]

    def _preview_sync(self, table: str, limit: int) -> TablePreview:
        engine = self._require_engine()
        limit = max(1, min(int(limit), MAX_PREVIEW_ROWS))
        schema = self._settings.schema
        try:
            with engine.connect() as conn:
                # Allow-list: only names that really exist in the schema are accepted.
                if table not in set(inspect(conn).get_table_names(schema=schema)):
                    raise DbError(f"Unknown table: {table!r}.")
                tbl = Table(table, MetaData(), schema=schema, autoload_with=conn)
                result = conn.execute(select(tbl).limit(limit)).all()
                columns = [c.name for c in tbl.columns]
        except SQLAlchemyError as exc:
            logger.exception("Previewing table failed: %s", table)
            raise DbError(short_error(exc)) from exc
        rows = [[format_cell(v) for v in row] for row in result]
        return TablePreview(table=table, columns=columns, rows=rows, limit=limit)