"""Market-data query panel (NiceGUI), embedded in the broker connections page.

Read-only. The form is generated from the selected broker adapter's
EndpointSpec list, so this module has no SSI (or any broker SDK) knowledge.
Input is validated server-side by broker.market_data.validate_params.
"""
from __future__ import annotations

import logging
from typing import Any
from zoneinfo import ZoneInfo

from nicegui import ui

from broker.market_data import (
    EndpointSpec,
    InvalidQuery,
    MarketDataProvider,
    MarketDataResult,
    ParamKind,
    validate_params,
)
from broker.registry import BrokerConnection, BrokerRegistry

logger = logging.getLogger(__name__)

MARKET_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


# ---- pure helpers (unit-testable) ------------------------------------
def format_value(value: Any) -> str:
    """NULL stays distinguishable from an empty string and from zero."""
    return "NULL" if value is None else str(value)


def table_rows(result: MarketDataResult) -> list[dict[str, str]]:
    return [
        {"_i": str(n), **{col: format_value(rec.get(col)) for col in result.columns}}
        for n, rec in enumerate(result.records)
    ]


def table_columns(result: MarketDataResult) -> list[dict[str, Any]]:
    return [{"name": c, "label": c, "field": c, "align": "left", "sortable": True} for c in result.columns]


def providers_of(registry: BrokerRegistry) -> dict[str, tuple[BrokerConnection, MarketDataProvider]]:
    """Connections whose service exposes a `market_data` provider."""
    found: dict[str, tuple[BrokerConnection, MarketDataProvider]] = {}
    for conn in registry.connections():
        provider = getattr(conn.service, "market_data", None)
        if isinstance(provider, MarketDataProvider):
            found[conn.connection_id] = (conn, provider)
    return found


# ---- UI --------------------------------------------------------------
def render_market_data_panel(registry: BrokerRegistry) -> None:
    """Render the panel. Call from inside a @ui.page function."""
    available = providers_of(registry)
    ui.label("Market data").classes("text-subtitle1")
    if not available:
        ui.label("No registered broker connection exposes market data.").classes("text-grey")
        return

    state: dict[str, Any] = {
        "cid": next(iter(available)),
        "endpoint": None,
        "busy": False,
        "result": None,
        "inputs": {},
    }

    def spec_for(cid: str, key: str | None) -> EndpointSpec | None:
        specs = {s.key: s for s in available[cid][1].endpoints()}
        return specs.get(key) if key else None

    @ui.refreshable
    def form_view() -> None:
        state["inputs"] = {}
        spec = spec_for(state["cid"], state["endpoint"])
        if spec is None:
            ui.label("Choose an endpoint.").classes("text-grey")
            return
        ui.label(spec.description).classes("text-caption text-grey")
        with ui.row().classes("w-full items-start gap-2"):
            for param in spec.params:
                if param.kind is ParamKind.CHOICE:
                    options = list(param.choices) if param.default else ["", *param.choices]
                    element: Any = ui.select(options, value=param.default or "", label=param.label)
                    element.props("dense outlined options-dense")
                else:
                    element = ui.input(param.label, placeholder=param.hint).props("dense outlined")
                    element.on("keydown.enter", run_query)
                state["inputs"][param.name] = element

    @ui.refreshable
    def result_view() -> None:
        result: MarketDataResult | None = state["result"]
        if result is None:
            ui.label("No query run yet.").classes("text-grey")
            return
        if not result.ok:
            ui.label(result.message).classes("text-negative")
            return
        stamp = result.fetched_at.astimezone(MARKET_TZ).strftime("%Y-%m-%d %H:%M:%S %Z")
        took = f" in {result.elapsed_ms:.0f} ms" if result.elapsed_ms is not None else ""
        ui.label(f"{result.message} Fetched {stamp}{took}.").classes(
            "text-caption " + ("text-warning" if result.truncated else "text-grey")
        )
        if result.records:
            ui.table(
                columns=table_columns(result), rows=table_rows(result), row_key="_i",
                pagination={"rowsPerPage": 25},
            ).props("dense flat").classes("w-full")

    async def run_query() -> None:
        if state["busy"]:
            return
        cid, key = state["cid"], state["endpoint"]
        spec = spec_for(cid, key)
        conn, provider = available[cid]
        if spec is None:
            ui.notify("Choose an endpoint first.", type="warning")
            return
        if registry.is_disconnected(cid):
            ui.notify("Connection is disconnected. Reconnect first.", type="warning")
            return
        raw = {name: (el.value or "") for name, el in state["inputs"].items()}
        try:
            validate_params(spec, raw)  # fail fast in the UI; the adapter validates again
        except InvalidQuery as exc:
            ui.notify(str(exc), type="warning")
            return
        state["busy"] = True
        run_button.set_enabled(False)
        try:
            state["result"] = await provider.query(key, raw)
        except Exception:  # UI boundary: log full context, show a safe message
            logger.exception("Market data query failed: conn=%s endpoint=%s", cid, key)
            state["result"] = MarketDataResult(False, "Unexpected error. See server logs.")
        finally:
            state["busy"] = False
            run_button.set_enabled(True)
        result_view.refresh()

    def on_connection(event: Any) -> None:
        state["cid"] = event.value
        state["endpoint"] = None
        state["result"] = None
        endpoint_select.set_options(endpoint_options(), value=None)
        form_view.refresh()
        result_view.refresh()

    def on_endpoint(event: Any) -> None:
        state["endpoint"] = event.value
        state["result"] = None
        form_view.refresh()
        result_view.refresh()

    def endpoint_options() -> dict[str, str]:
        return {s.key: s.label for s in available[state["cid"]][1].endpoints()}

    with ui.card().classes("w-full"):
        with ui.row().classes("w-full items-center gap-2"):
            ui.select(
                {cid: conn.label for cid, (conn, _) in available.items()},
                value=state["cid"], label="Connection", on_change=on_connection,
            ).props("dense outlined").classes("w-72")
            endpoint_select = ui.select(
                endpoint_options(), value=None, label="Endpoint", on_change=on_endpoint
            ).props("dense outlined").classes("w-72")
            run_button = ui.button("Query", icon="search", on_click=run_query).props("color=primary dense")
        form_view()
        ui.separator()
        result_view()