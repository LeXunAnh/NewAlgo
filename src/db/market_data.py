"""Persistence for SSI market-data ingestion (SQLAlchemy Core, psycopg2, worker threads).

Owns the `ingest_run` audit rows and idempotent upserts. It knows nothing about SSI.

Transaction model (one ingest run = three short transactions):
  1. create_run  -> INSERT ingest_run ('running'), committed at once, so a failure is never invisible.
  2. save_batch  -> upsert rows + mark the run succeeded/partial, ATOMIC: rows exist <=> run says so.
  3. fail_run    -> only on failure, in a separate transaction (step 2 was rolled back).
A run left in 'running' after a crash is visible in ingest_run and means "outcome unknown".
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from db.connection import DbError, short_error

if TYPE_CHECKING:
    from db.connection import Database

logger = logging.getLogger(__name__)

CHUNK_SIZE = 1000
MAX_ERROR_CHARS = 2000
_IDENT_RE = re.compile(r"[a-z_][a-z0-9_]*")


@dataclass(frozen=True)
class UpsertSpec:
    """Which table to upsert into and how conflicts resolve.

    columns:        data columns written by the caller.
    conflict:       unique key used by ON CONFLICT.
    update_columns: columns refreshed on conflict (default: columns not in `conflict`).
    provenance:     the table has `fetched_at` / `ingest_run_id`: rows must carry `fetched_at`
                    and the repository fills `ingest_run_id`.
    touch_column:   column set to now() whenever an existing row is updated (e.g. updated_at).
    """

    table: str
    columns: tuple[str, ...]
    conflict: tuple[str, ...]
    update_columns: tuple[str, ...] | None = None
    provenance: bool = True
    touch_column: str | None = None

    def __post_init__(self) -> None:
        # Identifiers are interpolated into SQL: they must be code constants, never user input.
        names = (self.table, *self.columns, *self.conflict, *(self.update_columns or ()), *filter(None, [self.touch_column]))
        for name in names:
            if not _IDENT_RE.fullmatch(name):
                raise ValueError(f"Unsafe SQL identifier: {name!r}")

    @property
    def update(self) -> tuple[str, ...]:
        if self.update_columns is not None:
            return self.update_columns
        return tuple(c for c in self.columns if c not in self.conflict)

    @property
    def write_columns(self) -> tuple[str, ...]:
        return (*self.columns, "fetched_at", "ingest_run_id") if self.provenance else self.columns


def upsert_sql(schema: str, spec: UpsertSpec) -> str:
    """INSERT ... ON CONFLICT DO UPDATE that skips rewrites when nothing changed."""
    sets = [f"{c} = EXCLUDED.{c}" for c in spec.update]
    if spec.provenance:
        sets += ["fetched_at = EXCLUDED.fetched_at", "ingest_run_id = EXCLUDED.ingest_run_id"]
    if spec.touch_column:
        sets.append(f"{spec.touch_column} = now()")
    old = ", ".join(f"t.{c}" for c in spec.update)
    new = ", ".join(f"EXCLUDED.{c}" for c in spec.update)
    return (
        f'INSERT INTO "{schema}"."{spec.table}" AS t ({", ".join(spec.write_columns)}) '
        f'VALUES ({", ".join(":" + c for c in spec.write_columns)}) '
        f'ON CONFLICT ({", ".join(spec.conflict)}) DO UPDATE SET {", ".join(sets)} '
        f"WHERE ({old}) IS DISTINCT FROM ({new})"
    )


class MarketDataRepository:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def create_run(self, endpoint: str, params: Mapping[str, Any]) -> int:
        return await asyncio.to_thread(self._create_run, endpoint, params)

    async def save_batch(
        self,
        batches: Sequence[tuple[UpsertSpec, Sequence[Mapping[str, Any]]]],
        run_id: int,
        *,
        status: str,
        rows_received: int,
        rows_written: int,
        error: str | None,
    ) -> None:
        """Upsert every (spec, rows) pair IN ORDER (parents before children) and finish the run
        in ONE transaction. status: succeeded | partial."""
        await asyncio.to_thread(self._save_batch, batches, run_id, status, rows_received, rows_written, error)

    async def fail_run(self, run_id: int, error: str, rows_received: int = 0) -> None:
        await asyncio.to_thread(self._fail_run, run_id, error, rows_received)

    # ---- sync implementations (run in worker threads) ----------------
    def _create_run(self, endpoint: str, params: Mapping[str, Any]) -> int:
        sql = text(
            f'INSERT INTO "{self._db.schema}".ingest_run (endpoint, params) '
            "VALUES (:endpoint, CAST(:params AS jsonb)) RETURNING run_id"
        )
        try:
            with self._db.engine.begin() as conn:
                return int(conn.execute(sql, {"endpoint": endpoint, "params": json.dumps(params, default=str)}).scalar_one())
        except SQLAlchemyError as exc:
            logger.exception("create_run failed: endpoint=%s", endpoint)
            raise DbError(short_error(exc)) from exc

    def _save_batch(
        self, batches: Sequence[tuple[UpsertSpec, Sequence[Mapping[str, Any]]]], run_id: int,
        status: str, rows_received: int, rows_written: int, error: str | None,
    ) -> None:
        if status not in ("succeeded", "partial"):
            raise ValueError(f"save_batch status must be succeeded or partial, got {status!r}")
        try:
            with self._db.engine.begin() as conn:
                for spec, rows in batches:
                    if not rows:
                        continue
                    stmt = text(upsert_sql(self._db.schema, spec))
                    payload = [self._params(spec, row, run_id) for row in rows]
                    for i in range(0, len(payload), CHUNK_SIZE):
                        conn.execute(stmt, payload[i : i + CHUNK_SIZE])
                self._finish(conn, run_id, status, rows_received, rows_written, error)
        except SQLAlchemyError as exc:
            logger.exception("save_batch failed: run_id=%s tables=%s", run_id, [s.table for s, _ in batches])
            raise DbError(short_error(exc)) from exc

    @staticmethod
    def _params(spec: UpsertSpec, row: Mapping[str, Any], run_id: int) -> dict[str, Any]:
        params = {c: row[c] for c in spec.columns}
        if spec.provenance:
            params["fetched_at"] = row["fetched_at"]
            params["ingest_run_id"] = run_id
        return params

    def _fail_run(self, run_id: int, error: str, rows_received: int) -> None:
        try:
            with self._db.engine.begin() as conn:
                self._finish(conn, run_id, "failed", rows_received, 0, error)
        except SQLAlchemyError as exc:
            logger.exception("fail_run failed: run_id=%s", run_id)
            raise DbError(short_error(exc)) from exc

    def _finish(self, conn: Any, run_id: int, status: str, received: int, written: int, error: str | None) -> None:
        conn.execute(
            text(
                f'UPDATE "{self._db.schema}".ingest_run SET finished_at = now(), status = :status, '
                "rows_received = :received, rows_written = :written, error = :error WHERE run_id = :run_id"
            ),
            {"status": status, "received": received, "written": written,
             "error": error[:MAX_ERROR_CHARS] if error else None, "run_id": run_id},
        )
