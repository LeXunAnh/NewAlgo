"""Registry of broker connections. Owns lifecycle (start/close) of every session."""
from __future__ import annotations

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
