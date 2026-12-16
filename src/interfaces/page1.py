"""Broker connection management page (NiceGUI).
Design rules:
- Credentials come from config/env. They are never entered or displayed here.
- No order, risk or trading action lives on this page. Disconnecting does NOT
  cancel open orders or close positions at the broker.
"""

from __future__ import annotations

import logging
import re
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from zoneinfo import ZoneInfo

from nicegui import ui

from broker.base import AuthResult, TokenStatus
from broker.registry import BrokerConnection, BrokerRegistry
from interfaces.market_data_panel import render_market_data_panel

logger = logging.getLogger(__name__)

MARKET_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
OTP_RE = re.compile(r"\d{6}")
REFRESH_SECONDS = 5.0
ACTIVITY_SIZE = 100

RecordFn = Callable[[str, str, AuthResult], None]


@dataclass(frozen=True)
class ActivityEntry:
    at: datetime
    connection_id: str
    action: str
    ok: bool
    message: str


# ---- pure helpers (unit-testable) ------------------------------------
def format_expiry(raw: str) -> str:
    """Render an epoch-seconds string in market time; fall back to the raw value."""
    try:
        return datetime.fromtimestamp(float(raw), tz=MARKET_TZ).strftime("%Y-%m-%d %H:%M:%S %Z")
    except (ValueError, OverflowError, OSError):
        return raw


def badge_for(status: TokenStatus | None, problem: str | None, disconnected: bool = False) -> tuple[str, str]:
    """Return (label, quasar color). 'Authenticated' = valid token, not a live stream."""
    if disconnected:
        return "Disconnected", "orange"
    if problem is not None:
        return "Unavailable", "negative"
    if status is None or not status.has_token:
        return "Not authenticated", "grey"
    if status.is_expired:
        return ("Expired - refreshable" if status.has_refresh_token else "Expired"), "warning"
    return "Authenticated", "positive"


def read_status(registry: BrokerRegistry, conn: BrokerConnection) -> tuple[TokenStatus | None, str | None]:
    startup_error = registry.startup_error(conn.connection_id)
    if startup_error:
        return None, f"Startup failed: {startup_error}"
    try:
        return conn.service.get_token_status(), None
    except RuntimeError as exc:  # session not started
        return None, str(exc)


# ---- UI --------------------------------------------------------------
def render_connection_card(registry: BrokerRegistry, conn: BrokerConnection, record: RecordFn) -> Callable[[], None]:
    """Render one card. Returns a sync() callback that re-reads state and updates the card."""
    controls: list[ui.button] = []
    state = {"busy": False}
    cid = conn.connection_id

    def is_disconnected() -> bool:
        return registry.is_disconnected(cid)

    def apply_enabled() -> None:
        usable = not state["busy"] and not is_disconnected()
        for button in controls:
            button.set_enabled(usable)

    @ui.refreshable
    def status_block() -> None:
        if is_disconnected():
            text, color = badge_for(None, None, disconnected=True)
            ui.badge(text, color=color)
            ui.label("Session closed. Reconnect to resume.").classes("text-caption")
            for problem in (registry.disconnect_error(cid), registry.startup_error(cid)):
                if problem:
                    ui.label(f"Error: {problem}").classes("text-caption text-negative")
            return
        status, problem = read_status(registry, conn)
        text, color = badge_for(status, problem)
        ui.badge(text, color=color)
        if problem:
            ui.label(problem).classes("text-caption text-negative")
        if status is not None and status.has_token:
            ui.label(f"Access token: {status.access_token_masked}").classes("text-caption")
            ui.label(f"Expires: {format_expiry(status.expires_at)}").classes("text-caption")
            ui.label(f"Refresh token: {'yes' if status.has_refresh_token else 'no'}").classes("text-caption")

    def sync() -> None:
        status_block.refresh()
        apply_enabled()
        reconnect_button.set_visibility(is_disconnected())
        if is_disconnected():
            approval_button.set_visibility(False)

    async def run(action: str, call: Callable[[], Awaitable[AuthResult]]) -> None:
        """Run one action: block double-clicks, record the outcome, notify, refresh."""
        if state["busy"]:
            return
        if is_disconnected():
            ui.notify("Connection is disconnected. Reconnect first.", type="warning")
            return
        state["busy"] = True
        apply_enabled()
        try:
            result = await call()
        except Exception:  # UI boundary: log full context, show a safe message
            logger.exception("Broker action failed: conn=%s action=%s", cid, action)
            result = AuthResult(False, "Unexpected error. See server logs.")
        finally:
            state["busy"] = False
        record(cid, action, result)
        if action == "request_otp":
            approval_button.set_visibility(result.ok and result.needs_approval)
        elif action in ("approval", "connect") and result.ok:
            approval_button.set_visibility(False)
        ui.notify(result.message, type="positive" if result.ok else ("warning" if result.needs_otp else "negative"))
        sync()

    async def connect() -> None:
        code = (otp.value or "").strip()
        if code and not OTP_RE.fullmatch(code):
            ui.notify("OTP must be exactly 6 digits.", type="warning")
            return
        otp.set_value("")  # OTPs are single-use; do not keep them in the page
        await run("connect", lambda: conn.service.connect_from_cache(code or None))

    async def reconnect() -> None:
        if state["busy"]:
            return
        state["busy"] = True
        reconnect_button.set_enabled(False)
        try:
            error = await registry.reconnect(cid)
        finally:
            state["busy"] = False
            reconnect_button.set_enabled(True)
        result = AuthResult(
            error is None,
            "Session restarted. Press Connect to authenticate." if error is None else f"Reconnect failed: {error}",
        )
        record(cid, "reconnect", result)
        ui.notify(result.message, type="positive" if result.ok else "negative")
        sync()

    async def show_account() -> None:
        holder: dict[str, object] = {}

        async def call() -> AuthResult:
            holder["info"] = await conn.service.get_account_info()
            return AuthResult(True, "Account info retrieved (read-only).")

        await run("account_info", call)
        if "info" in holder:
            with ui.dialog() as dialog, ui.card().style("width: 32rem; max-width: 90vw"):
                ui.label(f"Account info - {conn.label}").classes("text-subtitle1")
                ui.label(str(holder["info"])).classes("font-mono text-caption whitespace-pre-wrap break-all")
                ui.button("Close", on_click=dialog.close).props("flat")
            dialog.open()

    with ui.card().classes("w-96"):
        ui.label(conn.label).classes("text-subtitle1 text-weight-bold")
        ui.label(f"{conn.broker} \u00b7 {cid}").classes("text-caption text-grey")
        status_block()

        otp = (
            ui.input("OTP (6 digits)", password=True, password_toggle_button=True)
            .props("maxlength=6 inputmode=numeric dense outlined autocomplete=off")
            .classes("w-full")
            .on("keydown.enter", connect)
        )
        with ui.row().classes("w-full gap-2"):
            controls.append(ui.button("Connect", on_click=connect).props("color=primary dense"))
            controls.append(
                ui.button("Request OTP", on_click=lambda: run("request_otp", conn.service.request_otp)).props(
                    "flat dense"
                )
            )
            approval_button = ui.button(
                "Wait for approval", on_click=lambda: run("approval", conn.service.wait_for_approval)
            ).props("flat dense")
            approval_button.set_visibility(False)  # shown only after Request OTP returns needs_approval
            controls.append(approval_button)
            controls.append(
                ui.button("Refresh", on_click=lambda: run("refresh", conn.service.refresh)).props("flat dense")
            )
            controls.append(ui.button("Account", on_click=show_account).props("flat dense"))
            reconnect_button = ui.button("Reconnect", on_click=reconnect).props("color=orange dense").mark("reconnect")

    sync()
    ui.timer(REFRESH_SECONDS, sync)
    return sync


def register_auth_page(registry: BrokerRegistry) -> None:
    """Register the broker connections page at '/'."""
    activity: deque[ActivityEntry] = deque(maxlen=ACTIVITY_SIZE)  # shared by all clients

    @ui.page("/")
    def page() -> None:
        syncs: list[Callable[[], None]] = []

        @ui.refreshable
        def activity_view() -> None:
            if not activity:
                ui.label("No activity yet.").classes("text-grey")
                return
            for entry in reversed(activity):
                color = "text-positive" if entry.ok else "text-negative"
                ui.label(
                    f"{entry.at:%H:%M:%S} [{entry.connection_id}] {entry.action}: {entry.message}"
                ).classes(f"text-caption font-mono {color}")

        def record(connection_id: str, action: str, result: AuthResult) -> None:
            activity.append(ActivityEntry(datetime.now(MARKET_TZ), connection_id, action, result.ok, result.message))
            logger.info("Broker action: conn=%s action=%s ok=%s", connection_id, action, result.ok)
            activity_view.refresh()

        async def disconnect_all() -> None:
            confirm_dialog.close()
            results = await registry.disconnect_all()
            for connection_id, error in results.items():
                record(
                    connection_id,
                    "disconnect",
                    AuthResult(error is None, "Disconnected." if error is None else f"Disconnect error: {error}"),
                )
            for sync in syncs:
                sync()
            failed = [connection_id for connection_id, error in results.items() if error]
            if failed:
                ui.notify(
                    f"Disconnect FAILED for: {', '.join(failed)}. Verify the session in the broker app.",
                    type="negative",
                    close_button=True,
                    timeout=0,
                )
            else:
                ui.notify("All broker APIs disconnected.", type="positive")

        with ui.dialog() as confirm_dialog, ui.card().style("max-width: 28rem"):
            ui.label("Disconnect all broker APIs?").classes("text-h6")
            ui.label(
                "Every broker session is closed immediately and API actions are blocked until you "
                "reconnect each connection."
            )
            ui.label(
                "This does NOT cancel open orders or close positions at the broker. "
                "Do that in the broker's own app."
            ).classes("text-negative text-weight-bold")
            with ui.row().classes("w-full justify-end"):
                ui.button("Cancel", on_click=confirm_dialog.close).props("flat")
                ui.button("Disconnect all", on_click=disconnect_all).props("color=negative").mark("confirm-disconnect")

        connections = registry.connections()
        with ui.header().classes("items-center justify-between"):
            with ui.row().classes("items-center gap-6"):
                ui.label("Broker Connections").classes("text-h6")
                ui.button("Market", on_click=lambda: ui.navigate.to("/market")
                          ).style(
                              "background-color: #17365D; "
                              "color: white; "
                              "border: 1px solid #ffffff; "
                              "border-radius: 6px; "
                              "font-weight: 600;"
                              )
                
                ui.button("Database", on_click=lambda: ui.navigate.to("/db")
                          ).style(
                            "background-color: #17365D; "
                            "color: white; "
                            "border: 1px solid #ffffff; "
                            "border-radius: 6px; "
                            "font-weight: 600;"
                            )
                
            ui.button("Disconnect all", icon="power_settings_new", on_click=confirm_dialog.open).props(
                "color=negative"
            ).mark("disconnect-all").set_enabled(bool(connections))

        ui.label(
            "Manage broker authentication sessions. Credentials are loaded from environment "
            "variables and are never entered or shown here."
        ).classes("text-grey")

        if not connections:
            ui.label("No broker connections registered.").classes("text-grey")
        with ui.row().classes("w-full items-start gap-4"):
            for conn in connections:
                syncs.append(render_connection_card(registry, conn, record))

        ui.separator()
        ui.label("Recent activity").classes("text-subtitle1")
        activity_view()
        ui.timer(REFRESH_SECONDS, activity_view.refresh)

        ui.separator()
        render_market_data_panel(registry)