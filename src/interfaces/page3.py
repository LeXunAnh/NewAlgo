"""Live market-data page (NiceGUI), served at /market.

Design rules (same as page1/page2):
- Read-only: market data only. No order, risk or trading action lives on this page.
- Credentials are never entered or displayed. The session comes from Broker Connections: press
  Connect there first; this page only opens the WebSocket on top of that session.
- Each connection has ONE shared stream (the broker limits sockets per client), so every browser
  sees the same data. Ticks are never pushed to the browser one by one: a timer renders the
  latest snapshot, which keeps the UI loop free however fast the feed is.
"""
from __future__ import annotations

import logging
import re
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from nicegui import ui

from broker.market_data import InvalidQuery
from broker.market_stream import (
    MAX_SYMBOLS,
    MarketStreamProvider,
    StreamSnapshot,
    StreamState,
    normalize_symbols,
)
from broker.registry import BrokerConnection, BrokerRegistry

logger = logging.getLogger(__name__)

MARKET_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
REFRESH_SECONDS = 1.0
RECENT_SHOWN = 50

STATE_BADGE = {
    StreamState.LIVE: ("Live", "positive"),
    StreamState.CONNECTING: ("Connecting", "grey"),
    StreamState.RECONNECTING: ("Reconnecting", "warning"),
    StreamState.FAILED: ("Failed", "negative"),
    StreamState.STOPPED: ("Stopped", "grey"),
}

LATEST_FIELDS = (
    ("symbol", "Symbol"), ("price", "Last"), ("qty", "Qty"), ("side", "Side"), ("volume", "Volume"),
    ("bid", "Bid"), ("bid_qty", "Bid qty"), ("ask", "Ask"), ("ask_qty", "Ask qty"),
    ("source_time", "Trade time (source)"), ("received", "Received"), ("age", "Age"),
)
RECENT_FIELDS = (
    ("received", "Received"), ("symbol", "Symbol"), ("price", "Price"),
    ("qty", "Qty"), ("side", "Side"), ("volume", "Volume"),
)


def _columns(fields: tuple[tuple[str, str], ...]) -> list[dict[str, Any]]:
    return [{"name": n, "label": label, "field": n, "align": "left"} for n, label in fields]


# ---- pure helpers (unit-testable) ------------------------------------
def badge_for_stream(state: StreamState, disconnected: bool = False) -> tuple[str, str]:
    """Return (label, quasar color). 'Live' = socket open; it says nothing about data freshness."""
    return ("Disconnected", "orange") if disconnected else STATE_BADGE[state]


def fmt_num(value: Decimal | int | None) -> str:
    """Missing data ('-') stays distinguishable from a real zero."""
    return "-" if value is None else f"{value:,}"


def fmt_time(at: datetime | None) -> str:
    return "-" if at is None else at.astimezone(MARKET_TZ).strftime("%H:%M:%S")


def fmt_age(at: datetime | None, now: datetime) -> str:
    if at is None:
        return "-"
    seconds = max(0, int((now - at).total_seconds()))
    return f"{seconds}s" if seconds < 120 else f"{seconds // 60}m"


def latest_rows(snap: StreamSnapshot, now: datetime) -> list[dict[str, str]]:
    """One row per subscribed symbol, in subscription order. A silent symbol shows '-'."""
    rows = []
    for symbol in snap.symbols:
        tick, quote = snap.ticks.get(symbol), snap.quotes.get(symbol)
        last = max((m.received_at for m in (tick, quote) if m is not None), default=None)
        rows.append({
            "symbol": symbol,
            "price": fmt_num(tick.price) if tick else "-",
            "qty": fmt_num(tick.quantity) if tick else "-",
            "side": tick.side if tick else "-",
            "volume": fmt_num(tick.total_volume) if tick else "-",
            "bid": fmt_num(quote.bid_price) if quote else "-",
            "bid_qty": fmt_num(quote.bid_volume) if quote else "-",
            "ask": fmt_num(quote.ask_price) if quote else "-",
            "ask_qty": fmt_num(quote.ask_volume) if quote else "-",
            "source_time": (tick.source_time or "-") if tick else "-",
            "received": fmt_time(tick.received_at) if tick else "-",
            "age": fmt_age(last, now),
        })
    return rows


def recent_rows(snap: StreamSnapshot) -> list[dict[str, str]]:
    return [
        {
            "_i": str(n), "received": fmt_time(t.received_at), "symbol": t.symbol, "price": fmt_num(t.price),
            "qty": fmt_num(t.quantity), "side": t.side, "volume": fmt_num(t.total_volume),
        }
        for n, t in enumerate(snap.recent[:RECENT_SHOWN])
    ]


def info_text(snap: StreamSnapshot, now: datetime) -> str:
    return (
        f"Symbols: {len(snap.symbols)}/{MAX_SYMBOLS} | Messages: {snap.messages:,} | "
        f"Last message: {fmt_time(snap.last_message_at)} ({fmt_age(snap.last_message_at, now)} ago) | "
        f"Reconnects: {snap.reconnects}"
    )


def streams_of(registry: BrokerRegistry) -> dict[str, tuple[BrokerConnection, MarketStreamProvider]]:
    """Connections whose service exposes a `market_stream` provider."""
    found: dict[str, tuple[BrokerConnection, MarketStreamProvider]] = {}
    for conn in registry.connections():
        provider = getattr(conn.service, "market_stream", None)
        if isinstance(provider, MarketStreamProvider):
            found[conn.connection_id] = (conn, provider)
    return found


# ---- UI --------------------------------------------------------------
def register_market_page(registry: BrokerRegistry) -> None:
    """Register the live market-data page at '/market'."""

    @ui.page("/market")
    def page() -> None:
        available = streams_of(registry)
        state: dict[str, Any] = {"cid": next(iter(available), None), "busy": False}

        with ui.header().classes("items-center justify-between"):
            ui.label("Market").classes("text-h6")
            with ui.row().classes("gap-4"):
                ui.link("Broker connections", "/").classes("text-white")
                ui.link("Database", "/db").classes("text-white")
        ui.label(
            "Live market data (read-only). Authenticate on Broker Connections first, then press Connect here."
        ).classes("text-grey")
        if not available:
            ui.label("No registered broker connection exposes a live market stream.").classes("text-grey")
            return

        def provider() -> MarketStreamProvider:
            return available[state["cid"]][1]

        def render() -> None:
            cid = state["cid"]
            snap = provider().snapshot()
            now = datetime.now(timezone.utc)
            disconnected = registry.is_disconnected(cid)
            label, color = badge_for_stream(snap.state, disconnected)
            status.set_text(label)
            status.props(f"color={color}")
            info.set_text(info_text(snap, now))
            error.set_text(snap.error or "")
            usable = not state["busy"] and not disconnected
            connect_button.set_enabled(usable and snap.state in (StreamState.STOPPED, StreamState.FAILED))
            disconnect_button.set_enabled(not state["busy"] and snap.state is not StreamState.STOPPED)
            for button in (subscribe_button, unsubscribe_button):
                button.set_enabled(usable and snap.state is StreamState.LIVE)
            latest_table.rows = latest_rows(snap, now)
            recent_table.rows = recent_rows(snap)

        async def act(call: Callable[[], Awaitable[str | None]]) -> bool:
            """Run one provider call: block double-clicks, show its error, re-render. True on success."""
            if state["busy"]:
                return False
            if registry.is_disconnected(state["cid"]):
                ui.notify("Connection is disconnected. Reconnect first.", type="warning")
                return False
            state["busy"] = True
            render()
            try:
                failure = await call()
            except Exception:  # UI boundary: log full context, show a safe message
                logger.exception("Market stream action failed: conn=%s", state["cid"])
                failure = "Unexpected error. See server logs."
            finally:
                state["busy"] = False
            if failure:
                ui.notify(failure, type="negative")
            render()
            return failure is None

        def symbols_from_input() -> list[str] | None:
            try:  # fail fast in the UI; the provider validates again
                return normalize_symbols(re.split(r"[\s,;]+", symbols_input.value or ""))
            except InvalidQuery as exc:
                ui.notify(str(exc), type="warning")
                return None

        async def connect() -> None:
            await act(provider().connect)

        async def disconnect() -> None:
            await act(provider().disconnect)

        async def subscribe() -> None:
            if (symbols := symbols_from_input()) is not None and await act(lambda: provider().subscribe(symbols)):
                symbols_input.set_value("")

        async def unsubscribe() -> None:
            if (symbols := symbols_from_input()) is not None:
                await act(lambda: provider().unsubscribe(symbols))

        def on_connection(event: Any) -> None:
            state["cid"] = event.value
            render()

        with ui.card().classes("w-full"):
            with ui.row().classes("w-full items-center gap-2"):
                ui.select(
                    {cid: conn.label for cid, (conn, _) in available.items()},
                    value=state["cid"], label="Connection", on_change=on_connection,
                ).props("dense outlined").classes("w-72")
                status = ui.badge("Stopped", color="grey")
                connect_button = ui.button("Connect", icon="power", on_click=connect).props("color=primary dense")
                disconnect_button = ui.button("Disconnect", icon="power_off", on_click=disconnect).props("flat dense")
            with ui.row().classes("w-full items-center gap-2"):
                symbols_input = ui.input("Symbols", placeholder="e.g. VNM, SSI, FPT").props("dense outlined").classes("w-96")
                symbols_input.on("keydown.enter", subscribe)
                subscribe_button = ui.button("Subscribe", icon="add", on_click=subscribe).props("color=primary dense")
                unsubscribe_button = ui.button("Unsubscribe", icon="remove", on_click=unsubscribe).props("flat dense")
            info = ui.label().classes("text-caption text-grey")
            error = ui.label().classes("text-caption text-negative")
            ui.label(
                "'Live' means the socket is open. Quotes and trades only arrive during trading sessions."
            ).classes("text-caption text-grey")

        ui.label("Latest per symbol").classes("text-subtitle1")
        latest_table = ui.table(columns=_columns(LATEST_FIELDS), rows=[], row_key="symbol").props("dense flat").classes("w-full")
        ui.label(f"Recent trades (last {RECENT_SHOWN})").classes("text-subtitle1")
        recent_table = ui.table(columns=_columns(RECENT_FIELDS), rows=[], row_key="_i").props("dense flat").classes("w-full")

        render()
        ui.timer(REFRESH_SECONDS, render)