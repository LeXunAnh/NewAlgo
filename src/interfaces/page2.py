"""Database connection page (NiceGUI), served at /db.

Shows PostgreSQL connection health and lets the operator browse tables.

Design rules (same as page1):
- Credentials come from config/env. They are never entered or displayed here.
- Strictly read-only: health check, table list, first rows of a table. No writes,
  no free-form SQL, no trading action.
- All DB calls go through Database (worker threads), so the UI loop is never blocked.
- Row counts are planner estimates, not exact counts.
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from nicegui import ui

from datapipe.market_data_ingest import MarketDataIngest
from db.connection import Database, DbError, DbHealth
from interfaces.upsert_panel import render_upsert_panel

logger = logging.getLogger(__name__)

MARKET_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
REFRESH_SECONDS = 15.0
PREVIEW_LIMIT = 50


# ---- pure helpers (unit-testable) ------------------------------------
def badge_for_health(health: DbHealth | None, startup_error: str | None) -> tuple[str, str]:
    """Return (label, quasar color)."""
    if startup_error:
        return "Unavailable", "negative"
    if health is None:
        return "Checking", "grey"
    return ("Connected", "positive") if health.ok else ("Unreachable", "negative")


def format_rows(estimate: int | None) -> str:
    return "not analyzed" if estimate is None else f"~{estimate:,}"


def format_checked_at(health: DbHealth) -> str:
    return health.checked_at.astimezone(MARKET_TZ).strftime("%Y-%m-%d %H:%M:%S %Z")


# ---- UI --------------------------------------------------------------
def register_db_page(db: Database, ingest: MarketDataIngest | None = None) -> None:
    """Register the database page at '/db'."""

    @ui.page("/db")
    def page() -> None:
        state: dict[str, Any] = {"busy": False, "health": None, "tables": None, "tables_error": None}

        @ui.refreshable
        def health_view() -> None:
            health: DbHealth | None = state["health"]
            text, color = badge_for_health(health, db.startup_error)
            ui.badge(text, color=color)
            if db.startup_error:
                ui.label(f"Startup failed: {db.startup_error}").classes("text-caption text-negative")
                return
            if health is None:
                return
            if health.ok:
                ui.label(f"Database: {health.database}").classes("text-caption")
                ui.label(f"PostgreSQL {health.server_version}").classes("text-caption")
                ui.label(f"Round trip: {health.latency_ms:.0f} ms").classes("text-caption")
            else:
                ui.label(health.error or "Unknown error").classes("text-caption text-negative")
                ui.label("Check that PostgreSQL is running and DB_URI in .env is correct.").classes("text-caption")
            ui.label(f"Checked: {format_checked_at(health)}").classes("text-caption text-grey")

        @ui.refreshable
        def tables_view() -> None:
            if state["tables_error"]:
                ui.label(f"Cannot list tables: {state['tables_error']}").classes("text-caption text-negative")
                return
            tables = state["tables"]
            if tables is None:
                ui.label("Tables load once the database is reachable.").classes("text-grey")
                return
            if not tables:
                ui.label(f"No tables in schema '{db.schema}'. Run the migrations first.").classes("text-grey")
                return
            table = ui.table(
                columns=[
                    {"name": "name", "label": "Table", "field": "name", "align": "left"},
                    {"name": "rows", "label": "Rows (estimate)", "field": "rows", "align": "right"},
                ],
                rows=[{"name": t.name, "rows": format_rows(t.estimated_rows)} for t in tables],
                row_key="name",
            ).props("dense flat").classes("w-full cursor-pointer")
            table.on("rowClick", lambda e: open_table(e.args[1]["name"]))

        async def refresh(load_tables: bool) -> None:
            """Ping the DB; (re)load the table list on demand or when it was never loaded."""
            if state["busy"]:
                return
            state["busy"] = True
            refresh_button.set_enabled(False)
            try:
                health = await db.ping()
                state["health"] = health
                if health.ok and (load_tables or state["tables"] is None):
                    try:
                        state["tables"] = await db.list_tables()
                        state["tables_error"] = None
                    except DbError as exc:
                        state["tables_error"] = str(exc)
            finally:
                state["busy"] = False
                refresh_button.set_enabled(True)
            health_view.refresh()
            tables_view.refresh()

        async def open_table(name: str) -> None:
            try:
                preview = await db.preview_table(name, PREVIEW_LIMIT)
            except DbError as exc:
                ui.notify(f"Cannot read {name}: {exc}", type="negative")
                return
            columns = [
                {"name": f"c{i}", "label": col, "field": f"c{i}", "align": "left"}
                for i, col in enumerate(preview.columns)
            ]
            rows = [
                {"_i": n, **{f"c{i}": value for i, value in enumerate(row)}}
                for n, row in enumerate(preview.rows)
            ]
            with ui.dialog() as dialog, ui.card().style("width: 64rem; max-width: 95vw"):
                ui.label(f"{name} - first {len(rows)} rows (read-only)").classes("text-subtitle1")
                ui.table(columns=columns, rows=rows, row_key="_i").props(
                    "dense flat no-data-label='Table is empty'"
                ).classes("w-full")
                ui.button("Close", on_click=dialog.close).props("flat")
            dialog.on("hide", dialog.delete)  # do not accumulate dialogs in the page
            dialog.open()
        
        #header page
        with ui.header().classes("items-center justify-between"):
            with ui.row().classes("items-center gap-6"):
                ui.label("Database").classes("text-h6")
                ui.button("Broker Connections",on_click=lambda: ui.navigate.to("/")
                          ).style(
                            "background-color: #17365D; "
                            "color: white; "
                            "border: 1px solid #ffffff; "
                            "border-radius: 6px; "
                            "font-weight: 600;"
                            )
                
        with ui.label(
            "PostgreSQL connection status and a read-only table browser. "
            "The connection string is loaded from DB_URI and is never shown here."
        ).classes("text-grey"):
            pass

        with ui.row().classes("w-full items-start gap-4 flex-wrap"):
            # LEFT: Database connection and table browser
            with ui.column().classes("flex-1 min-w-80"):
                with ui.card().classes("w-full"):
                    ui.label("Connection").classes("text-subtitle1 text-weight-bold")
                    ui.label(db_label(db)).classes("text-caption text-grey")
                    health_view()

                    refresh_button = ui.button(
                        "Refresh", icon="refresh", on_click=lambda: refresh(True)
                    ).props("flat dense")

                ui.label("Tables").classes("text-subtitle1")
                ui.label(
                    "Click a table to preview its first rows."
                ).classes("text-caption text-grey")

                with ui.column().classes("w-full"):
                    tables_view()

            # RIGHT: Upsert market data
            with ui.column().classes("flex-1 min-w-80"):
                render_upsert_panel(ingest)

        ui.timer(0.1, lambda: refresh(True), once=True)
        ui.timer(REFRESH_SECONDS, lambda: refresh(False))


def db_label(db: Database) -> str:
    """Safe, password-free description of the target (host/db), e.g. for the card subtitle."""
    return f"schema: {db.schema}"