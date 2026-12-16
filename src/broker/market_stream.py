"""Broker-neutral live market-data stream contract (read-only).

A broker adapter (broker/<name>/market_stream.py) implements ``MarketStreamProvider``. The UI and,
later, datafeed/ import only these types, never a broker SDK. Nothing here can place, change or
cancel an order.
"""
from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Protocol, runtime_checkable

from broker.market_data import InvalidQuery

# App-level guard (the SSI SDK documents no per-socket topic limit): keeps memory and the UI bounded.
MAX_SYMBOLS = 50
_SYMBOL_RE = re.compile(r"[A-Z0-9]{1,20}")


class StreamState(str, Enum):
    STOPPED = "stopped"
    CONNECTING = "connecting"
    LIVE = "live"
    RECONNECTING = "reconnecting"  # the socket dropped; the SDK is re-opening it
    FAILED = "failed"  # unrecoverable (e.g. a new OTP is needed); press Connect again


@dataclass(frozen=True)
class Tick:
    """One matched trade. A missing price is None, never 0."""

    symbol: str
    price: Decimal | None
    quantity: int
    side: str  # the broker's side code; "U" = unknown
    total_volume: int  # cumulative volume of the day
    source_time: str  # exactly as the broker sent it (format and timezone are not normalised)
    received_at: datetime  # timezone-aware UTC: when this process received it


@dataclass(frozen=True)
class Quote:
    """Best bid / best ask. None = that side is empty or not a number."""

    symbol: str
    bid_price: Decimal | None
    bid_volume: int | None
    ask_price: Decimal | None
    ask_volume: int | None
    source_time: str
    received_at: datetime


@dataclass(frozen=True)
class StreamSnapshot:
    """A consistent copy of the stream state, safe to render while new messages arrive."""

    state: StreamState = StreamState.STOPPED
    symbols: tuple[str, ...] = ()
    ticks: dict[str, Tick] = field(default_factory=dict)  # latest trade per symbol
    quotes: dict[str, Quote] = field(default_factory=dict)  # latest best bid/ask per symbol
    recent: tuple[Tick, ...] = ()  # newest first, bounded
    messages: int = 0
    last_message_at: datetime | None = None
    reconnects: int = 0
    error: str | None = None


@runtime_checkable
class MarketStreamProvider(Protocol):
    """Every mutating call returns an error text, or None on success. None of them raises for an
    expected failure (not connected, bad input, network)."""

    async def connect(self) -> str | None: ...

    async def disconnect(self) -> str | None: ...

    async def subscribe(self, symbols: Sequence[str]) -> str | None: ...

    async def unsubscribe(self, symbols: Sequence[str]) -> str | None: ...

    def snapshot(self) -> StreamSnapshot: ...


def normalize_symbols(items: Iterable[str]) -> list[str]:
    """Upper-case, de-duplicate (order kept) and validate symbols. Raises InvalidQuery."""
    symbols = list(dict.fromkeys(s.strip().upper() for s in items if s and s.strip()))
    if not symbols:
        raise InvalidQuery("Enter at least one symbol.")
    bad = [s for s in symbols if not _SYMBOL_RE.fullmatch(s)]
    if bad:
        raise InvalidQuery(f"Invalid symbol(s): {', '.join(bad[:5])}. Letters and digits only (max 20).")
    return symbols