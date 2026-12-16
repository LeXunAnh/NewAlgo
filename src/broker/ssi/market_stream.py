"""SSI live market-data stream (read-only), built on ssi_sdk.AsyncStream.

Subscribes to the DATA channel only (trade.<symbol> and quote.<symbol>). It never touches the
TRADING channel (orders, portfolio) and has no order capability.

One WebSocket per process: the server allows 10 sockets per client and every browser page shares
this object. ssi_sdk 3.3.2 re-opens a dropped socket with a fresh token and re-sends the
subscriptions by itself; this class only mirrors that state (on_connection). The async client calls
every callback on the event loop, so the state below needs no extra locking.

Verified against ssi_sdk 3.3.2 source (AsyncStream, AsyncStreamingService, AsyncWebSocketClient,
TradeMessage, QuoteMessage). Check your installed version with `pip show ssi-sdk`.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
from collections import deque
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from ssi_sdk import AsyncStream
from ssi_sdk.exceptions import SSIError
from ssi_sdk.models import QuoteMessage, TradeMessage

from broker.market_data import InvalidQuery
from broker.market_stream import (
    MAX_SYMBOLS,
    Quote,
    StreamSnapshot,
    StreamState,
    Tick,
    normalize_symbols,
)

logger = logging.getLogger(__name__)

# The websockets library logs the handshake headers, including "Authorization: Bearer <token>", at DEBUG.
# Keep it above DEBUG even when the root logger is set to DEBUG while debugging.
logging.getLogger("websockets").setLevel(logging.INFO)

RECENT_TICKS = 200  # bounded history; older ticks are dropped
MAX_ERROR_CHARS = 200


def _price(value: Any) -> Decimal | None:
    """The SDK turns a missing or unparsable number into 0 and a traded price is never 0, so 0 -> None."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    return number if number.is_finite() and number != 0 else None


def _best(prices: Sequence[Any], volumes: Sequence[Any]) -> tuple[Decimal | None, int | None]:
    """Best level of one side of the book (the SDK keeps the server's best-first order)."""
    if not prices:
        return None, None
    return _price(prices[0]), (volumes[0] if volumes else None)


def _short(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"[:MAX_ERROR_CHARS]


class SSIMarketStream:
    """MarketStreamProvider for SSI.

    auth_provider returns the live AsyncAuth (it raises RuntimeError if the session is not started).
    stream_factory is injectable for tests.
    """

    def __init__(
        self,
        auth_provider: Callable[[], Any],
        stream_factory: Callable[[Any], Any] = AsyncStream,
    ) -> None:
        self._auth_provider = auth_provider
        self._stream_factory = stream_factory
        self._stream: Any = None
        self._lock = asyncio.Lock()  # serialises connect / subscribe / disconnect
        self._state = StreamState.STOPPED
        self._symbols: dict[str, None] = {}  # insertion-ordered set
        self._ticks: dict[str, Tick] = {}
        self._quotes: dict[str, Quote] = {}
        self._recent: deque[Tick] = deque(maxlen=RECENT_TICKS)
        self._messages = 0
        self._last_message_at: datetime | None = None
        self._reconnects = 0
        self._error: str | None = None

    # ---- public API --------------------------------------------------
    async def connect(self) -> str | None:
        async with self._lock:
            if self._stream is not None:
                if self._state is not StreamState.FAILED:
                    return None  # already connected or reconnecting
                await self._teardown()  # failed: drop the dead stream, then start a fresh one
            try:
                auth = self._auth_provider()
            except RuntimeError as exc:  # session not started or closed
                return str(exc)
            if auth.token is None or auth.is_token_expired:
                return "Token missing or expired. Press Connect or Refresh on Broker Connections first."
            self._reset(StreamState.CONNECTING)
            stream = self._stream_factory(auth)
            stream.streaming.on_data = self._on_data
            stream.streaming.on_connection = self._on_connection
            try:
                await stream.streaming.connect()
            except (SSIError, OSError) as exc:
                logger.warning("SSI stream connect failed: %s", type(exc).__name__)
                self._reset(StreamState.FAILED, _short(exc))
                with contextlib.suppress(SSIError, OSError):
                    await stream.streaming.disconnect()
                return self._error
            self._stream = stream
            if self._state is StreamState.CONNECTING:  # the SDK's "connected" event normally got here first
                self._state = StreamState.LIVE
            logger.info("SSI market stream connected")
            return None

    async def disconnect(self) -> str | None:
        async with self._lock:
            return await self._teardown()

    async def subscribe(self, symbols: Sequence[str]) -> str | None:
        try:
            wanted = normalize_symbols(symbols)
        except InvalidQuery as exc:
            return str(exc)
        async with self._lock:
            stream = self._stream
            if stream is None or self._state is StreamState.FAILED:
                return "Stream is not connected. Press Connect first."
            new = [s for s in wanted if s not in self._symbols]
            if not new:
                return None
            if len(self._symbols) + len(new) > MAX_SYMBOLS:
                return f"At most {MAX_SYMBOLS} symbols at once ({len(self._symbols)} subscribed)."
            self._symbols.update(dict.fromkeys(new))  # before sending: the first tick may arrive during the await
            try:
                await stream.streaming.subscribe_symbol_trade(new, self._on_ack)
                await stream.streaming.subscribe_symbol_quote(new, self._on_ack)
            except (SSIError, OSError) as exc:
                logger.warning("SSI stream subscribe failed: %s", type(exc).__name__)
                for symbol in new:
                    del self._symbols[symbol]
                with contextlib.suppress(SSIError, OSError):
                    await stream.streaming.unsubscribe_symbol_trade(new)  # undo a half-done subscribe
                return _short(exc)
            return None

    async def unsubscribe(self, symbols: Sequence[str]) -> str | None:
        try:
            wanted = normalize_symbols(symbols)
        except InvalidQuery as exc:
            return str(exc)
        async with self._lock:
            stream = self._stream
            if stream is None or self._state is StreamState.FAILED:
                return "Stream is not connected."
            old = [s for s in wanted if s in self._symbols]
            if not old:
                return None
            try:
                await stream.streaming.unsubscribe_symbol_trade(old)
                await stream.streaming.unsubscribe_symbol_quote(old)
            except (SSIError, OSError) as exc:
                logger.warning("SSI stream unsubscribe failed: %s", type(exc).__name__)
                return _short(exc)
            for symbol in old:
                del self._symbols[symbol]
                self._ticks.pop(symbol, None)
                self._quotes.pop(symbol, None)
            return None

    def snapshot(self) -> StreamSnapshot:
        return StreamSnapshot(
            state=self._state,
            symbols=tuple(self._symbols),
            ticks=dict(self._ticks),
            quotes=dict(self._quotes),
            recent=tuple(reversed(self._recent)),
            messages=self._messages,
            last_message_at=self._last_message_at,
            reconnects=self._reconnects,
            error=self._error,
        )

    # ---- internals ---------------------------------------------------
    def _reset(self, state: StreamState, error: str | None = None) -> None:
        """Forget all data: a reconnect or a restart must never show stale rows as live."""
        self._state = state
        self._symbols.clear()
        self._ticks.clear()
        self._quotes.clear()
        self._recent.clear()
        self._messages = 0
        self._last_message_at = None
        self._reconnects = 0
        self._error = error

    async def _teardown(self) -> str | None:
        stream, self._stream = self._stream, None
        self._reset(StreamState.STOPPED)  # first, so late frames are ignored
        if stream is None:
            return None
        try:
            await stream.streaming.disconnect()
        except (SSIError, OSError) as exc:
            logger.warning("SSI stream disconnect failed: %s", type(exc).__name__)
            return _short(exc)
        logger.info("SSI market stream disconnected")
        return None

    def _on_data(self, msg: Any) -> None:
        """DATA-channel callback. Acks, flags and other topics are not part of this view."""
        now = datetime.now(timezone.utc)
        symbol = (getattr(msg, "symbol", "") or "").upper()
        if symbol not in self._symbols:  # unsubscribed, or not a symbol message
            return
        if isinstance(msg, TradeMessage):
            tick = Tick(symbol, _price(msg.price), msg.quantity, msg.side, msg.total_volume, msg.trading_time, now)
            self._ticks[symbol] = tick
            self._recent.append(tick)
        elif isinstance(msg, QuoteMessage):
            bid_price, bid_volume = _best(msg.bid_prices, msg.bid_volumes)
            ask_price, ask_volume = _best(msg.ask_prices, msg.ask_volumes)
            self._quotes[symbol] = Quote(symbol, bid_price, bid_volume, ask_price, ask_volume, msg.trading_time, now)
        else:
            return
        self._messages += 1
        self._last_message_at = now

    def _on_connection(self, event: Any) -> None:
        """ConnectionEvent callback: connected / reconnected / disconnected / failed."""
        if self._state is StreamState.STOPPED:
            return  # we closed it ourselves
        self._reconnects = int(event.reconnect_count)
        if event.state in ("connected", "reconnected"):
            self._state = StreamState.LIVE
            self._error = None
        elif event.state == "disconnected":
            self._state = StreamState.RECONNECTING
        elif event.state == "failed":
            self._state = StreamState.FAILED
            self._error = _short(event.error) if event.error else "Connection failed."

    def _on_ack(self, ack: dict[str, Any]) -> None:
        """Subscribe acknowledgement: surface a refusal (e.g. unknown symbol) instead of staying silent."""
        if str(ack.get("status", "")).lower() == "error":
            self._error = f"Server refused a request: {str(ack.get('message') or 'error')[:MAX_ERROR_CHARS]}"