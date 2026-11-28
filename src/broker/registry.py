"""Registry of broker connections. Owns lifecycle (start/close) of every session."""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

from broker.base import BrokerAuthService

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BrokerConnection:
    connection_id: str  # unique, stable, e.g. "ssi-trading"
    broker: str  # display name of the broker, e.g. "SSI"
    label: str  # human-friendly label for the UI
    service: BrokerAuthService


class BrokerRegistry:
    """Explicit owner of broker sessions; one failing broker never blocks the others."""

    def __init__(self) -> None:
        self._connections: dict[str, BrokerConnection] = {}
        self._startup_errors: dict[str, str] = {}
        self._disconnected: set[str] = set()
        self._disconnect_errors: dict[str, str] = {}

    def register(self, connection: BrokerConnection) -> None:
        if connection.connection_id in self._connections:
            raise ValueError(f"Duplicate broker connection id: {connection.connection_id!r}")
        self._connections[connection.connection_id] = connection

    def connections(self) -> list[BrokerConnection]:
        return list(self._connections.values())

    def get(self, connection_id: str) -> BrokerConnection:
        return self._connections[connection_id]

    def startup_error(self, connection_id: str) -> str | None:
        return self._startup_errors.get(connection_id)

    def is_disconnected(self, connection_id: str) -> bool:
        return connection_id in self._disconnected

    def disconnect_error(self, connection_id: str) -> str | None:
        return self._disconnect_errors.get(connection_id)

    async def disconnect(self, connection_id: str) -> str | None:
        """Close one broker session. Returns an error text, or None on a clean close.

        The connection is flagged disconnected BEFORE closing (fail-safe): even if close()
        raises, nothing may treat the session as usable. It never cancels orders.
        """
        conn = self._connections[connection_id]
        self._disconnected.add(connection_id)
        try:
            await conn.service.close()
        except Exception as exc:  # reported to the operator, never swallowed
            logger.exception("Broker connection %s failed to close on disconnect", connection_id)
            error = f"{type(exc).__name__}: {exc}"
            self._disconnect_errors[connection_id] = error
            return error
        self._disconnect_errors.pop(connection_id, None)
        logger.warning("Broker connection %s disconnected by operator", connection_id)
        return None

    async def disconnect_all(self) -> dict[str, str | None]:
        """Disconnect every connection concurrently (emergency path: do not serialise)."""
        ids = list(self._connections)
        errors = await asyncio.gather(*(self.disconnect(i) for i in ids))
        return dict(zip(ids, errors))

    async def reconnect(self, connection_id: str) -> str | None:
        """Explicitly restart a disconnected session (no authentication). Error text or None."""
        conn = self._connections[connection_id]
        try:
            await conn.service.start()
        except Exception as exc:
            logger.exception("Broker connection %s failed to restart", connection_id)
            error = f"{type(exc).__name__}: {exc}"
            self._startup_errors[connection_id] = error
            return error  # stays flagged disconnected
        self._startup_errors.pop(connection_id, None)
        self._disconnect_errors.pop(connection_id, None)
        self._disconnected.discard(connection_id)
        logger.info("Broker connection %s session restarted by operator", connection_id)
        return None

    async def start_all(self) -> None:
        for conn in self._connections.values():
            try:
                await conn.service.start()
            except Exception as exc:  # isolate per-broker failure; surfaced in UI + logs
                logger.exception("Broker connection %s failed to start", conn.connection_id)
                self._startup_errors[conn.connection_id] = f"{type(exc).__name__}: {exc}"
            else:
                self._startup_errors.pop(conn.connection_id, None)

    async def close_all(self) -> None:
        for conn in reversed(list(self._connections.values())):
            try:
                await conn.service.close()
            except Exception:  # keep closing the remaining sessions
                logger.exception("Broker connection %s failed to close cleanly", conn.connection_id)
