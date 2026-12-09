"""Market-data ingestion: provider query -> normalise -> upsert into PostgreSQL.

Broker-neutral: depends only on the MarketDataProvider protocol (read-only toward the broker).
Adding a job = one IngestJob entry (+ a TableMapping if it targets a new table).

Normalisation rules (priority: data integrity):
- "" / None -> NULL. A real "0" stays 0. Nothing is ever defaulted to zero.
- Keys are matched ignoring case and underscores, so camelCase REST names and snake_case SDK
  names both work. A missing REQUIRED field fails the query; a missing optional field is
  reported as a warning (never silently turned into NULL).
- ssi_sdk coerces blank/missing numbers of SecuritiesSummary to 0.0 (the information is lost before
  we see it). For price columns (zero_is_null) a 0 is therefore stored as NULL: a traded price is never 0.
  Volumes and values keep a real 0; derivative-only columns (open_interest) cannot be told apart.
- A row that cannot be parsed is rejected and counted; the other rows are still written and the
  run is marked 'partial'. Nothing is "fixed" silently.
"""
from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from broker.market_data import EndpointSpec, InvalidQuery, MarketDataProvider, ParamKind, ParamSpec, validate_params
from db.connection import DbError
from db.market_data import MarketDataRepository, UpsertSpec

logger = logging.getLogger(__name__)

MARKET_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
MAX_REJECT_SAMPLES = 10

# Index codes whose members are "all HOSE" / "all HNX" symbols. UNVERIFIED assumption: confirm
# against real data (see the coverage query in the tests/README) before relying on completeness.
ALL_DAILY_INDEXES = ("VNINDEX", "HNXINDEX")
LIST_BOARDS = ("HOSE", "HNX")


class IngestError(ValueError):
    """The provider returned data that cannot be mapped. The message is safe to show in the UI."""


# ---- parsers: raw (str or native) -> typed value or None ---------------
def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def parse_text(value: Any) -> str | None:
    return None if _blank(value) else str(value).strip()


def parse_upper(value: Any) -> str | None:
    text = parse_text(value)
    return None if text is None else text.upper()


def parse_symbol(value: Any) -> str | None:
    symbol = parse_text(value)
    if symbol is None:
        return None
    symbol = symbol.upper()
    if not re.fullmatch(r"[A-Z0-9]{1,20}", symbol):
        raise ValueError(f"invalid symbol {symbol!r}")
    return symbol


def parse_decimal(value: Any) -> Decimal | None:
    if _blank(value):
        return None
    if isinstance(value, bool):
        raise ValueError("boolean is not a number")
    try:
        number = Decimal(str(value).strip())  # no comma handling on purpose: "1,5" must not become 15
    except InvalidOperation:
        raise ValueError(f"not a number: {value!r}") from None
    if not number.is_finite():
        raise ValueError(f"not a finite number: {value!r}")
    return number


def parse_int(value: Any) -> int | None:
    number = parse_decimal(value)
    if number is None:
        return None
    if number != number.to_integral_value():
        raise ValueError(f"not a whole number: {value!r}")
    return int(number)


_YMD_RE = re.compile(r"(\d{4})[/-](\d{2})[/-](\d{2})")
_DMY_RE = re.compile(r"(\d{2})/(\d{2})/(\d{4})")


def parse_date(value: Any) -> date | None:
    """Accepts date/datetime, YYYY/MM/DD, YYYY-MM-DD and DD/MM/YYYY (the year position is unambiguous)."""
    if _blank(value):
        return None
    if isinstance(value, datetime):
        return (value.astimezone(MARKET_TZ) if value.tzinfo else value).date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    try:
        if (m := _YMD_RE.fullmatch(text)) is not None:
            return date(int(m[1]), int(m[2]), int(m[3]))
        if (m := _DMY_RE.fullmatch(text)) is not None:
            return date(int(m[3]), int(m[2]), int(m[1]))
    except ValueError:
        raise ValueError(f"not a real calendar date: {value!r}") from None
    raise ValueError(f"unrecognised date format: {value!r}")


# ---- table mappings -----------------------------------------------------
Parser = Callable[[Any], Any]


@dataclass(frozen=True)
class Col:
    name: str  # database column
    source: str  # provider field (matched ignoring case/underscores)
    parse: Parser
    required: bool = False
    non_negative: bool = False
    alt: tuple[str, ...] = ()  # other spellings of the field, e.g. the SDK's renamed snake_case attributes
    zero_is_null: bool = False  # price columns: ssi_sdk turns a blank into 0.0 and a real price is never 0


@dataclass(frozen=True)
class Sink:
    """One target table fed from the parsed rows. Sinks are written in order (parents first)."""

    upsert: UpsertSpec
    project: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None  # None = copy upsert.columns


@dataclass(frozen=True)
class TableMapping:
    """cols parse each provider record into one row (a superset); sinks pick what each table needs."""

    cols: tuple[Col, ...]
    sinks: tuple[Sink, ...]
    validate: Callable[[dict[str, Any]], None] | None = None
    primary: int = 0  # index of the sink whose row count is reported


def _key(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


_D, _I = parse_decimal, parse_int

_SUMMARY_COLS = (
    Col("symbol", "symbol", parse_symbol, required=True),
    Col("trading_date", "tradingDate", parse_date, required=True),
    Col("price_change", "priceChange", _D),
    Col("price_change_pct", "priceChangePercentage", _D, alt=("priceChangePercent",)),
    Col("open", "open", _D, alt=("openPrice",), zero_is_null=True),
    Col("high", "high", _D, alt=("highPrice",), zero_is_null=True),
    Col("low", "low", _D, alt=("lowPrice",), zero_is_null=True),
    Col("close", "close", _D, alt=("closePrice",), zero_is_null=True),
    Col("average", "average", _D, alt=("averagePrice",), zero_is_null=True),
    Col("total_match", "totalMatch", _I, non_negative=True),
    Col("total_match_value", "totalMatchValue", _D, non_negative=True),
    Col("total_buy", "totalBuy", _I), Col("total_trade_buy", "totalTradeBuy", _I),
    Col("total_sell", "totalSell", _I), Col("total_trade_sell", "totalTradeSell", _I),
    Col("total_foreign_buy", "totalForeignBuy", _I), Col("total_foreign_buy_value", "totalForeignBuyValue", _D),
    Col("total_foreign_sell", "totalForeignSell", _I), Col("total_foreign_sell_value", "totalForeignSellValue", _D),
    Col("remain_foreign_room", "remainForeignRoom", _I), Col("total_foreign_room", "totalForeignRoom", _I),
    Col("total_deal", "totalDeal", _I), Col("total_deal_value", "totalDealValue", _D),
    Col("open_interest", "openInterest", _I), Col("settlement_price", "settlementPrice", _D, zero_is_null=True),
)


def _check_summary(row: dict[str, Any]) -> None:
    if row["high"] is not None and row["low"] is not None and row["high"] < row["low"]:
        raise ValueError("high < low")


SUMMARY_MAPPING = TableMapping(
    _SUMMARY_COLS,
    (Sink(UpsertSpec("security_daily_summary", tuple(c.name for c in _SUMMARY_COLS), ("symbol", "trading_date"))),),
    _check_summary,
)

_CA_COLS = (
    Col("symbol", "symbol", parse_symbol, required=True),
    Col("event_title", "eventTitle", parse_text, required=True),
    Col("exright_date", "exrightDate", parse_date),
    Col("record_date", "recordDate", parse_date),
    Col("issue_date", "issueDate", parse_date),
    Col("exchange", "exchange", parse_text),
    Col("ratio", "ratio", _D),
)

# dedup_key is a GENERATED column (never inserted); on conflict only the mutable fields are refreshed.
CORPORATE_ACTION_MAPPING = TableMapping(
    _CA_COLS,
    (Sink(UpsertSpec("corporate_action", tuple(c.name for c in _CA_COLS), ("dedup_key",),
                     update_columns=("issue_date", "exchange", "ratio"))),),
)

# ---- symbol list -> icb_industry (parent) + instrument (current) + instrument_snapshot (history)
_BOARDS = ("HOSE", "HNX", "UPCOM", "DERIVATIVES")  # same set as the instrument.board CHECK
_INSTRUMENT_COLS = (
    Col("symbol", "symbol", parse_symbol, required=True),
    Col("name_vi", "symbolNameVi", parse_text), Col("name_en", "symbolNameEn", parse_text),
    Col("board", "board", parse_upper),
    Col("lot_size", "lotSize", _I),
    Col("first_trading_date", "firstTradingDate", parse_date),
    Col("last_trading_date", "lastTradingDate", parse_date),
    Col("maturity_date", "maturityDate", parse_date),
    Col("cw_underlying_symbol", "cwUnderlyingSymbol", parse_text),
    Col("cw_exercise_price", "cwExercisePrice", _D), Col("cw_execution_ratio", "cwExecutionRatio", _D),
    Col("listed_share", "listedShare", _I, non_negative=True, alt=("listedShares",)),
    Col("icb_code", "icbCode", parse_text), Col("icb_name", "icbName", parse_text),
    Col("i_index", "iIndex", parse_text), Col("i_nav", "iNav", _D),
    Col("open_interest", "openInterest", _I), Col("settlement_price", "settlementPrice", _D),
)


def _check_instrument(row: dict[str, Any]) -> None:
    if row["board"] is not None and row["board"] not in _BOARDS:
        raise ValueError(f"unknown board {row['board']!r}")
    if row["lot_size"] is not None and row["lot_size"] <= 0:
        raise ValueError("lot_size must be > 0")
    first, last = row["first_trading_date"], row["last_trading_date"]
    if first is not None and last is not None and first > last:
        raise ValueError("first_trading_date is after last_trading_date")
    if row["icb_code"] and not row["icb_name"]:  # would break the instrument -> icb_industry foreign key
        raise ValueError("icbCode without icbName")


def _icb_row(row: dict[str, Any]) -> dict[str, Any] | None:
    if not row["icb_code"]:
        return None
    return {"icb_code": row["icb_code"], "icb_name": row["icb_name"]}


def _snapshot_row(row: dict[str, Any]) -> dict[str, Any]:
    """Reference data as observed on this market day (Asia/Ho_Chi_Minh date of the fetch)."""
    out = {c: row[c] for c in ("symbol", "board", "lot_size", "listed_share", "icb_code")}
    out["snapshot_date"] = row["fetched_at"].astimezone(MARKET_TZ).date()
    return out


_INSTRUMENT_DATA = tuple(c.name for c in _INSTRUMENT_COLS if c.name != "icb_name")
INSTRUMENT_MAPPING = TableMapping(
    _INSTRUMENT_COLS,
    (
        Sink(UpsertSpec("icb_industry", ("icb_code", "icb_name"), ("icb_code",),
                        provenance=False, touch_column="updated_at"), _icb_row),
        Sink(UpsertSpec("instrument", _INSTRUMENT_DATA, ("symbol",))),
        Sink(UpsertSpec("instrument_snapshot",
                        ("symbol", "snapshot_date", "board", "lot_size", "listed_share", "icb_code"),
                        ("symbol", "snapshot_date")), _snapshot_row),
    ),
    _check_instrument,
    primary=1,
)


@dataclass(frozen=True)
class MappedRecords:
    rows: list[dict[str, Any]]
    rejected: int
    samples: list[str]
    warnings: list[str]


def map_records(mapping: TableMapping, records: Sequence[Mapping[str, Any]], fetched_at: datetime) -> MappedRecords:
    """Normalise provider records into rows for `mapping.upsert`. Raises IngestError if unmappable."""
    if not records:
        return MappedRecords([], 0, [], [])
    present = {_key(k) for k in records[0]}

    def names(col: Col) -> list[str]:
        return [_key(n) for n in (col.source, *col.alt)]

    missing = [c.source for c in mapping.cols if c.required and not any(n in present for n in names(c))]
    if missing:
        raise IngestError(f"provider records have no field(s) {missing}; got {sorted(records[0])}")
    warnings = [
        f"field '{c.source}' not provided by the SDK; column {c.name} stays NULL"
        for c in mapping.cols if not c.required and not any(n in present for n in names(c))
    ]
    rows: list[dict[str, Any]] = []
    rejected = 0
    samples: list[str] = []
    for index, record in enumerate(records, start=1):
        by_key = {_key(k): v for k, v in record.items()}
        row: dict[str, Any] = {}
        try:
            for col in mapping.cols:
                raw = next((by_key[n] for n in names(col) if n in by_key), None)
                try:
                    value = col.parse(raw)
                except ValueError as exc:
                    raise ValueError(f"{col.name}: {exc}") from None
                if col.zero_is_null and value == 0:
                    value = None
                if value is None and col.required:
                    raise ValueError(f"{col.name}: required value is empty")
                if col.non_negative and value is not None and value < 0:
                    raise ValueError(f"{col.name}: negative value {value}")
                row[col.name] = value
            if mapping.validate is not None:
                mapping.validate(row)
        except ValueError as exc:
            rejected += 1
            if len(samples) < MAX_REJECT_SAMPLES:
                samples.append(f"record {index}: {exc}")
            continue
        row["fetched_at"] = fetched_at
        rows.append(row)
    return MappedRecords(rows, rejected, samples, warnings)


def project_rows(mapping: TableMapping, rows: Sequence[dict[str, Any]]) -> list[tuple[UpsertSpec, list[dict[str, Any]]]]:
    """Split parsed rows into one row list per sink, in sink (write) order. Always one entry per sink."""
    out: list[tuple[UpsertSpec, list[dict[str, Any]]]] = []
    for sink in mapping.sinks:
        projected: list[dict[str, Any]] = []
        for row in rows:
            item = sink.project(row) if sink.project else {c: row[c] for c in sink.upsert.columns}
            if item is None:
                continue
            if sink.upsert.provenance:
                item = {**item, "fetched_at": row["fetched_at"]}
            projected.append(item)
        out.append((sink.upsert, projected))
    return out


def _dedupe(spec: UpsertSpec, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Last row wins per unique key (e.g. many symbols share one ICB industry)."""
    if not all(c in spec.columns for c in spec.conflict):
        return rows
    return list({tuple(r[c] for c in spec.conflict): r for r in rows}.values())


# ---- jobs -----------------------------------------------------------------
Plan = Callable[[Mapping[str, str]], list[tuple[str, dict[str, str]]]]

_SYMBOL = ParamSpec("symbol", "Symbol", hint="e.g. VNM")
_FROM = ParamSpec("from_date", "From date", ParamKind.DATE, hint="YYYY/MM/DD (empty = today)")
_TO = ParamSpec("to_date", "To date", ParamKind.DATE, hint="YYYY/MM/DD (empty = today)")


def _dates(p: Mapping[str, str]) -> dict[str, str]:
    return {k: v for k, v in p.items() if k in ("from_date", "to_date")}


@dataclass(frozen=True)
class IngestJob:
    form: EndpointSpec  # parameters the UI asks for (same contract as the market-data panel)
    endpoint: str  # recorded in ingest_run.endpoint
    mapping: TableMapping
    plan: Plan  # validated params -> [(provider endpoint, provider params), ...]

    @property
    def key(self) -> str:
        return self.form.key


JOBS: tuple[IngestJob, ...] = (
    IngestJob(
        EndpointSpec("symbol_daily", "Daily data of one symbol",
                     "Daily trading summary of one symbol. Dates empty = today; otherwise both From and To.",
                     params=(_SYMBOL, _FROM, _TO), required=("symbol",), together=("from_date", "to_date")),
        "securitiesSummary", SUMMARY_MAPPING,
        lambda p: [("securitiesSummary", dict(p))],
    ),
    IngestJob(
        EndpointSpec("all_daily", "Daily data of all symbols (HOSE + HNX)",
                     f"Daily trading summary of the members of {', '.join(ALL_DAILY_INDEXES)}. "
                     "Dates empty = today; otherwise both From and To (long ranges hit the 5000-row limit).",
                     params=(_FROM, _TO), together=("from_date", "to_date")),
        "securitiesSummary", SUMMARY_MAPPING,
        lambda p: [("securitiesSummary", {"index": ix, **_dates(p)}) for ix in ALL_DAILY_INDEXES],
    ),
    IngestJob(
        EndpointSpec("corporate_actions_today", "Today's corporate actions (all symbols)",
                     "Dividends, bonus shares and rights issues that SSI returns for today."),
        "corporateActions", CORPORATE_ACTION_MAPPING,
        lambda p: [("corporateActions", {})],
    ),
    IngestJob(
        EndpointSpec("instruments_all", "Symbol list (HOSE + HNX)",
                     f"Reference data of every symbol on {', '.join(LIST_BOARDS)} (name, lot size, listing dates, "
                     "listed shares, industry). Updates instrument and adds a dated instrument_snapshot row."),
        "securitiesByBoard", INSTRUMENT_MAPPING,
        lambda p: [("securitiesByBoard", {"board": b}) for b in LIST_BOARDS],
    ),
)


# ---- service ----------------------------------------------------------------
@dataclass(frozen=True)
class IngestReport:
    job: str
    status: str  # succeeded | partial | failed
    message: str
    run_id: int | None = None
    rows_received: int = 0
    rows_upserted: int = 0  # valid rows submitted; rows identical to the stored ones are no-ops
    rows_rejected: int = 0
    notes: tuple[str, ...] = ()
    elapsed_ms: float = 0.0


class MarketDataIngest:
    """Runs one ingest job at a time (a lock guards against double clicks from several browsers)."""

    def __init__(self, provider: MarketDataProvider, repo: MarketDataRepository,
                 jobs: Sequence[IngestJob] = JOBS) -> None:
        self._provider = provider
        self._repo = repo
        self._jobs = {job.key: job for job in jobs}
        self._lock = asyncio.Lock()

    def jobs(self) -> list[IngestJob]:
        return list(self._jobs.values())

    async def run(self, job_key: str, raw_params: Mapping[str, str | None]) -> IngestReport:
        """Raises InvalidQuery for bad input. Expected failures come back as status='failed'."""
        job = self._jobs.get(job_key)
        if job is None:
            raise InvalidQuery(f"Unknown job: {job_key}.")
        params = validate_params(job.form, raw_params)
        if self._lock.locked():
            return IngestReport(job_key, "failed", "Another ingest is already running. Wait for it to finish.")
        async with self._lock:
            return await self._run(job, params)

    async def _run(self, job: IngestJob, params: dict[str, str]) -> IngestReport:
        started = time.perf_counter()
        try:
            run_id = await self._repo.create_run(job.endpoint, {"job": job.key, **params})
        except DbError as exc:
            return IngestReport(job.key, "failed", f"Cannot record the run, nothing was fetched: {exc}")
        try:
            return await self._execute(job, params, run_id, started)
        except Exception as exc:  # recorded, then re-raised: the UI shows a safe message
            logger.exception("Ingest crashed: job=%s run_id=%s", job.key, run_id)
            await self._record_failure(run_id, f"Unexpected {type(exc).__name__}: {exc}")
            raise

    async def _execute(self, job: IngestJob, params: dict[str, str], run_id: int, started: float) -> IngestReport:
        tables: dict[str, tuple[UpsertSpec, list[dict[str, Any]]]] = {}  # insertion order = write order
        errors: list[str] = []
        notes: list[str] = []
        received = rejected = ok_queries = 0
        incomplete = False
        for endpoint, query in job.plan(params):
            label = f"{endpoint}({', '.join(f'{k}={v}' for k, v in query.items()) or 'no params'})"
            result = await self._provider.query(endpoint, query)
            if not result.ok:
                errors.append(f"{label}: {result.message}")
                continue
            try:
                mapped = map_records(job.mapping, result.records, result.fetched_at)
            except IngestError as exc:
                errors.append(f"{label}: {exc}")
                continue
            ok_queries += 1
            received += len(result.records)
            rejected += mapped.rejected
            for spec, projected in project_rows(job.mapping, mapped.rows):
                tables.setdefault(spec.table, (spec, []))[1].extend(projected)
            notes.extend(f"{label}: {w}" for w in mapped.warnings)
            notes.extend(f"{label}: rejected {s}" for s in mapped.samples)
            if result.truncated:
                incomplete = True
                notes.append(f"{label}: result truncated by the row limit; narrow the date range.")

        if ok_queries == 0:
            error = "; ".join(errors) or "no query was executed"
            await self._record_failure(run_id, error)
            return self._report(job, "failed", error, run_id, 0, 0, 0, notes, started)

        batches = [(spec, _dedupe(spec, rows)) for spec, rows in tables.values()]
        upserted = len(batches[job.mapping.primary][1])
        status = "partial" if (errors or incomplete or rejected) else "succeeded"
        error = "; ".join([*errors, *(n for n in notes if "rejected" in n or "truncated" in n)]) or None
        try:
            await self._repo.save_batch(batches, run_id, status=status, rows_received=received,
                                        rows_written=upserted, error=error)
        except DbError as exc:
            message = f"Database write failed, nothing was saved: {exc}"
            await self._record_failure(run_id, message, received)
            return self._report(job, "failed", message, run_id, received, 0, rejected, notes, started)

        message = f"{upserted} rows upserted." if upserted else "Provider returned no rows (nothing to write)."
        if status == "partial":
            message += f" PARTIAL: {len(errors)} query error(s), {rejected} rejected row(s)" \
                       + (", result truncated." if incomplete else ".")
        notes.extend(f"query failed: {e}" for e in errors)
        notes.extend(f"{spec.table}: {len(rows)} row(s) written"
                     for i, (spec, rows) in enumerate(batches) if i != job.mapping.primary)
        return self._report(job, status, message, run_id, received, upserted, rejected, notes, started)

    async def _record_failure(self, run_id: int, error: str, received: int = 0) -> None:
        try:
            await self._repo.fail_run(run_id, error, received)
        except DbError:
            logger.error("Could not mark ingest run %s as failed; it stays 'running'", run_id)

    @staticmethod
    def _report(job: IngestJob, status: str, message: str, run_id: int, received: int, upserted: int,
                rejected: int, notes: Sequence[str], started: float) -> IngestReport:
        return IngestReport(job.key, status, message, run_id, received, upserted, rejected,
                            tuple(notes), (time.perf_counter() - started) * 1000)
