"""'Upsert data' tab of the database page: run market-data ingest jobs (SSI -> PostgreSQL).

Design rules (same as page2):
- Reads from the broker's read-only data endpoints and writes only market-data tables.
  No order, risk or trading action. Credentials are never entered or shown here.
- All work goes through MarketDataIngest; this file only renders the form and the result.
- Input is validated server-side by the service (InvalidQuery), not by the widgets.
"""
from __future__ import annotations

import logging
from typing import Any

from nicegui import ui

from broker.market_data import InvalidQuery, ParamKind
from datapipe.market_data_ingest import IngestReport, MarketDataIngest

logger = logging.getLogger(__name__)

STATUS_COLOR = {"succeeded": "positive", "partial": "warning", "failed": "negative"}


def render_upsert_panel(ingest: MarketDataIngest | None) -> None:
    if ingest is None:
        ui.label("Market-data ingest is not configured.").classes("text-grey")
        return

    jobs = {job.key: job for job in ingest.jobs()}
    state: dict[str, Any] = {"busy": False, "report": None}
    inputs: dict[str, ui.element] = {}

    @ui.refreshable
    def params_view() -> None:
        inputs.clear()
        job = jobs[job_select.value]
        ui.label(job.form.description).classes("text-caption text-grey")
        for param in job.form.params:
            if param.kind is ParamKind.CHOICE:
                inputs[param.name] = ui.select(
                    list(param.choices), label=param.label, value=param.default or param.choices[0]
                ).props("dense outlined")
            else:
                inputs[param.name] = ui.input(param.label, placeholder=param.hint).props("dense outlined")

    @ui.refreshable
    def report_view() -> None:
        report: IngestReport | None = state["report"]
        if report is None:
            ui.label("No run yet in this session. Past runs are stored in the ingest_run table.").classes("text-grey")
            return
        ui.badge(report.status.upper(), color=STATUS_COLOR.get(report.status, "grey"))
        ui.label(report.message)
        ui.label(
            f"run_id={report.run_id} | received {report.rows_received} | upserted {report.rows_upserted} "
            f"| rejected {report.rows_rejected} | {report.elapsed_ms / 1000:.1f} s"
        ).classes("text-caption font-mono")
        for note in report.notes:
            ui.label(note).classes("text-caption text-warning")

    async def run() -> None:
        if state["busy"]:
            return
        raw = {name: str(element.value or "") for name, element in inputs.items()}
        state["busy"] = True
        run_button.set_enabled(False)
        spinner.set_visibility(True)
        try:
            report = await ingest.run(job_select.value, raw)
        except InvalidQuery as exc:
            ui.notify(str(exc), type="warning")
            return
        except Exception:  # UI boundary: the service already recorded the failure; log + safe message
            logger.exception("Ingest job crashed: %s", job_select.value)
            report = IngestReport(job_select.value, "failed", "Unexpected error. See server logs.")
        finally:
            state["busy"] = False
            run_button.set_enabled(True)
            spinner.set_visibility(False)
        state["report"] = report
        report_view.refresh()
        ui.notify(report.message, type={"succeeded": "positive", "partial": "warning"}.get(report.status, "negative"))

    with ui.card().classes("w-full max-w-3xl"):
        ui.label("Upsert market data").classes("text-subtitle1 text-weight-bold")
        ui.label(
            "Fetch data from the broker and upsert it into PostgreSQL. Re-running is safe: "
            "existing rows are updated only when their values changed."
        ).classes("text-caption text-grey")
        job_select = ui.select(
            {key: job.form.label for key, job in jobs.items()},
            label="What to upsert",
            value=next(iter(jobs)),
            on_change=lambda _: params_view.refresh(),
        ).props("dense outlined").classes("w-full")
        params_view()
        with ui.row().classes("items-center gap-2"):
            run_button = ui.button("Upsert", icon="cloud_download", on_click=run).props("color=primary dense")
            spinner = ui.spinner(size="sm")
            spinner.set_visibility(False)

    ui.label("Result").classes("text-subtitle1")
    with ui.column().classes("w-full max-w-3xl"):
        report_view()
