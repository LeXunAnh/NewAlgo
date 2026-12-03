"""SSI market-data adapter (read-only), built on ssi_sdk.AsyncData.

Maps the SSI REST data endpoints onto the broker-neutral MarketDataProvider:

    data-securitiesByBoard -> securitiesByBoard   data-masterData       -> masterData
    data-securitiesSummary -> securitiesSummary   data-corporateActions -> corporateActions
    data-indexList         -> indexList           data-ohlc             -> ohlc
    data-indexSummary      -> indexSummary

NOT covered: data-marketFile and data-marketFileDownload. ssi_sdk 3.3.2 has no
endpoint constant or method for them (and download_ohlc_* raises
NotImplementedError), so they are intentionally absent rather than guessed.

Verified against ssi_sdk 3.3.2 source. Check your installed version with
`pip show ssi-sdk`.
"""
from __future__ import annotations

import dataclasses
import logging
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from ssi_sdk import AsyncData
from ssi_sdk.enums import Board, Timeframe
from ssi_sdk.exceptions import AuthenticationError, RateLimitError, SSIError, ValidationError

from broker.market_data import (
    EndpointSpec,
    InvalidQuery,
    MarketDataResult,
    ParamKind,
    ParamSpec,
    validate_params,
)

logger = logging.getLogger(__name__)

# App-level guard so one query cannot flood the browser or the rate limit.
MAX_ROWS = 5000

REST_BOARDS = ("HOSE", "HNX", "UPCOM")  # DERIVATIVES is not served by the REST data endpoints
OHLC_TIMEFRAMES = ("1d", "1h", "15m", "5m", "3m", "1m")  # == ssi_sdk ALLOWED_TIMEFRAMES

_SYMBOL = ParamSpec("symbol", "Symbol", hint="e.g. VNM")
_INDEX = ParamSpec("index", "Index", hint="e.g. VN30")
_BOARD = ParamSpec("board", "Board", ParamKind.CHOICE, REST_BOARDS)
_FROM = ParamSpec("from_date", "From date", ParamKind.DATE, hint="YYYY/MM/DD")
_TO = ParamSpec("to_date", "To date", ParamKind.DATE, hint="YYYY/MM/DD")

ENDPOINTS: tuple[EndpointSpec, ...] = (
    EndpointSpec(
        "securitiesByBoard", "data-securitiesByBoard",
        "Security reference info for one symbol, one index or one board.",
        params=(_SYMBOL, _INDEX, _BOARD), exactly_one=("symbol", "index", "board"),
    ),
    EndpointSpec(
        "securitiesSummary", "data-securitiesSummary",
        "Daily trading summary for a symbol or an index's members. No dates = today.",
        params=(_SYMBOL, _INDEX, _FROM, _TO), exactly_one=("symbol", "index"), together=("from_date", "to_date"),
    ),
    EndpointSpec(
        "indexList", "data-indexList",
        "List of market indexes, optionally for one board.",
        params=(_BOARD,),
    ),
    EndpointSpec(
        "indexSummary", "data-indexSummary",
        "Summary of an index or a board. No date = latest.",
        params=(_INDEX, _BOARD, ParamSpec("trading_date", "Trading date", ParamKind.DATE, hint="YYYY/MM/DD")),
        exactly_one=("index", "board"),
    ),
    EndpointSpec(
        "ohlc", "data-ohlc",
        f"OHLC bars for one symbol, newest first, newest {MAX_ROWS} at most. No dates = today.",
        params=(_SYMBOL, ParamSpec("timeframe", "Timeframe", ParamKind.CHOICE, OHLC_TIMEFRAMES, default="1d"), _FROM, _TO),
        required=("symbol", "timeframe"), together=("from_date", "to_date"),
    ),
    EndpointSpec(
        "masterData", "data-masterData",
        "Ceiling / floor / reference prices for all symbols. No dates = today.",
        params=(_FROM, _TO), together=("from_date", "to_date"),
    ),
    EndpointSpec(
        "corporateActions", "data-corporateActions",
        "Dividends, bonus shares, rights issues. No dates = today; SSI allows at most 5 days.",
        params=(_SYMBOL, _FROM, _TO, ParamSpec("language", "Language", ParamKind.CHOICE, ("vn", "en"), default="vn")),
        together=("from_date", "to_date"),
    ),
)
_SPECS = {spec.key: spec for spec in ENDPOINTS}

Handler = Callable[[Any, Mapping[str, str]], Awaitable[Sequence[Any]]]


def _as_list(value: Any) -> list[Any]:
    return [] if value is None else [value]


async def _securities_by_board(md: Any, p: Mapping[str, str]) -> Sequence[Any]:
    if "symbol" in p:
        return _as_list(await md.get_securities_info(p["symbol"]))
    if "index" in p:
        return await md.get_securities_info_by_index(p["index"])
    return await md.get_securities_info_by_board(Board(p["board"]))


async def _securities_summary(md: Any, p: Mapping[str, str]) -> Sequence[Any]:
    dated = "from_date" in p
    if "symbol" in p:
        if dated:
            return await md.get_securities_summary_historical(p["symbol"], p["from_date"], p["to_date"])
        return await md.get_securities_summary(p["symbol"])
    if dated:
        return await md.get_securities_summary_by_index_historical(p["index"], p["from_date"], p["to_date"])
    return await md.get_securities_summary_by_index(p["index"])


async def _index_list(md: Any, p: Mapping[str, str]) -> Sequence[Any]:
    if "board" in p:
        return await md.get_indexes_by_board(Board(p["board"]))
    return await md.get_indexes()


async def _index_summary(md: Any, p: Mapping[str, str]) -> Sequence[Any]:
    dated = "trading_date" in p
    if "index" in p:
        if dated:
            return _as_list(await md.get_index_summary_historical(p["index"], p["trading_date"]))
        return _as_list(await md.get_index_summary(p["index"]))
    board = Board(p["board"])
    if dated:
        return _as_list(await md.get_board_summary_historical(board, p["trading_date"]))
    return _as_list(await md.get_board_summary(board))


async def _ohlc(md: Any, p: Mapping[str, str]) -> Sequence[Any]:
    bars: list[Any] = []
    # iter_ohlc stops at the first short page; we also stop at MAX_ROWS + 1 to detect truncation.
    async for bar in md.iter_ohlc(
        p["symbol"], Timeframe(p["timeframe"]), p.get("from_date"), p.get("to_date")
    ):
        bars.append(bar)
        if len(bars) > MAX_ROWS:
            break
    return bars


async def _master_data(md: Any, p: Mapping[str, str]) -> Sequence[Any]:
    if "from_date" in p:
        return await md.get_master_data_historical(p["from_date"], p["to_date"])
    return await md.get_master_data()


async def _corporate_actions(md: Any, p: Mapping[str, str]) -> Sequence[Any]:
    language = p.get("language", "vn")
    if "from_date" in p:
        return await md.get_corporate_actions_historical(
            p["from_date"], p["to_date"], p.get("symbol"), language
        )
    return await md.get_corporate_actions(p.get("symbol"), language)


_HANDLERS: dict[str, Handler] = {
    "securitiesByBoard": _securities_by_board,
    "securitiesSummary": _securities_summary,
    "indexList": _index_list,
    "indexSummary": _index_summary,
    "ohlc": _ohlc,
    "masterData": _master_data,
    "corporateActions": _corporate_actions,
}


def to_record(item: Any) -> dict[str, Any]:
    """SDK model -> flat dict with enums unwrapped. None stays None (missing != zero)."""
    raw = dataclasses.asdict(item) if dataclasses.is_dataclass(item) else dict(vars(item))
    return {k: (v.value if isinstance(v, Enum) else v) for k, v in raw.items()}


class SSIMarketData:
    """MarketDataProvider for SSI.

    auth_provider returns the live AsyncAuth (it should raise RuntimeError if
    the session has not started). data_factory is injectable for tests.
    """

    def __init__(
        self,
        auth_provider: Callable[[], Any],
        data_factory: Callable[[Any], Any] = AsyncData,
    ) -> None:
        self._auth_provider = auth_provider
        self._data_factory = data_factory

    def endpoints(self) -> Sequence[EndpointSpec]:
        return ENDPOINTS

    async def query(self, endpoint: str, params: Mapping[str, str]) -> MarketDataResult:
        spec = _SPECS.get(endpoint)
        if spec is None:
            return self._fail(f"Unsupported endpoint: {endpoint}")
        try:
            clean = validate_params(spec, params)
            auth = self._auth_provider()
        except InvalidQuery as exc:
            return self._fail(str(exc))
        except RuntimeError as exc:  # session not started
            return self._fail(str(exc))
        if auth.token is None or auth.is_token_expired:
            return self._fail("Token missing or expired. Press Connect or Refresh first.")

        started = time.perf_counter()
        try:
            async with self._data_factory(auth) as data:
                items = await _HANDLERS[endpoint](data.market_data, clean)
        except ValidationError as exc:
            return self._fail(f"Rejected by SDK: {exc}")
        except RateLimitError:
            return self._fail("Rate limited by SSI. Wait a moment and retry.")
        except AuthenticationError as exc:
            return self._fail(f"Authentication problem: {exc}")
        except SSIError as exc:
            logger.warning("SSI market data error: endpoint=%s type=%s", endpoint, type(exc).__name__)
            return self._fail(f"SSI error: {exc}")

        truncated = len(items) > MAX_ROWS
        records = tuple(to_record(i) for i in items[:MAX_ROWS])
        elapsed = (time.perf_counter() - started) * 1000
        logger.info("SSI market data: endpoint=%s rows=%d truncated=%s %.0f ms", endpoint, len(records), truncated, elapsed)
        if not records:
            message = "No rows returned."
        elif truncated:
            message = f"Showing the first {MAX_ROWS} rows; more exist. Narrow the query."
        else:
            message = f"{len(records)} rows."
        return MarketDataResult(True, message, records, truncated, datetime.now(timezone.utc), elapsed)

    @staticmethod
    def _fail(message: str) -> MarketDataResult:
        return MarketDataResult(False, message)