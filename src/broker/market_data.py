"""Broker-neutral market-data query contract.

Each broker adapter (broker/<name>/market_data.py) describes the queries it
supports as ``EndpointSpec`` objects and implements ``MarketDataProvider``.
The UI renders its form from the specs and never imports a broker SDK, so a
new broker only needs a new adapter.

Read-only
"""
from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from enum import Enum
from typing import Any, Protocol, runtime_checkable

DATE_FORMAT = "%Y/%m/%d"
_DATE_INPUT_RE = re.compile(r"^(\d{4})[/-](\d{2})[/-](\d{2})$")
_CODE_RE = re.compile(r"^[A-Z0-9]{1,20}$")


class ParamKind(str, Enum):
    CODE = "code"      # symbol / index code: upper-case alphanumerics
    DATE = "date"      # stored as YYYY/MM/DD
    CHOICE = "choice"  # one of ParamSpec.choices


@dataclass(frozen=True)
class ParamSpec:
    name: str
    label: str
    kind: ParamKind = ParamKind.CODE
    choices: tuple[str, ...] = ()
    default: str = ""
    hint: str = ""


@dataclass(frozen=True)
class EndpointSpec:
    """One queryable endpoint.

    exactly_one: parameter names of which exactly one must be supplied.
    together:    parameter names that must be all supplied or all empty.
    required:    parameter names that must always be supplied.
    """

    key: str
    label: str
    description: str
    params: tuple[ParamSpec, ...] = ()
    required: tuple[str, ...] = ()
    exactly_one: tuple[str, ...] = ()
    together: tuple[str, ...] = ()


@dataclass(frozen=True)
class MarketDataResult:
    ok: bool
    message: str
    records: tuple[Mapping[str, Any], ...] = ()
    truncated: bool = False
    fetched_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    elapsed_ms: float | None = None

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(self.records[0].keys()) if self.records else ()


class InvalidQuery(ValueError):
    """User input failed validation. The message is safe to show in the UI."""


@runtime_checkable
class MarketDataProvider(Protocol):
    def endpoints(self) -> Sequence[EndpointSpec]: ...

    async def query(self, endpoint: str, params: Mapping[str, str]) -> MarketDataResult:
        """Run one query. Must not raise for expected failures: return ok=False."""
        ...


def parse_date_input(value: str, label: str = "date") -> str:
    """Accept YYYY/MM/DD or YYYY-MM-DD; return a validated YYYY/MM/DD string."""
    match = _DATE_INPUT_RE.match(value.strip())
    if match is None:
        raise InvalidQuery(f"{label}: use YYYY/MM/DD.")
    text = "/".join(match.groups())
    try:
        datetime.strptime(text, DATE_FORMAT)
    except ValueError as exc:
        raise InvalidQuery(f"{label}: not a real calendar date.") from exc
    return text


def date_from_text(text: str) -> date:
    return datetime.strptime(text, DATE_FORMAT).date()


def validate_params(spec: EndpointSpec, raw: Mapping[str, str | None]) -> dict[str, str]:
    """Normalise and validate raw form values. Returns only non-empty params.

    Raises InvalidQuery with a user-safe message.
    """
    by_name = {p.name: p for p in spec.params}
    clean: dict[str, str] = {}
    for name, value in raw.items():
        param = by_name.get(name)
        if param is None:
            raise InvalidQuery(f"Unknown parameter: {name}.")
        text = (value or "").strip()
        if not text:
            continue
        if param.kind is ParamKind.CODE:
            text = text.upper()
            if not _CODE_RE.match(text):
                raise InvalidQuery(f"{param.label}: letters and digits only (max 20).")
        elif param.kind is ParamKind.DATE:
            text = parse_date_input(text, param.label)
        elif param.kind is ParamKind.CHOICE and text not in param.choices:
            raise InvalidQuery(f"{param.label}: choose one of {', '.join(param.choices)}.")
        clean[name] = text

    for name in spec.required:
        if name not in clean:
            raise InvalidQuery(f"{by_name[name].label} is required.")
    if spec.exactly_one:
        given = [n for n in spec.exactly_one if n in clean]
        if len(given) != 1:
            labels = " or ".join(by_name[n].label for n in spec.exactly_one)
            raise InvalidQuery(f"Provide exactly one of: {labels}.")
    if spec.together:
        given = [n for n in spec.together if n in clean]
        if given and len(given) != len(spec.together):
            labels = " and ".join(by_name[n].label for n in spec.together)
            raise InvalidQuery(f"Provide both or neither: {labels}.")
    if "from_date" in clean and "to_date" in clean:
        if date_from_text(clean["from_date"]) > date_from_text(clean["to_date"]):
            raise InvalidQuery("From date must not be after To date.")
    return clean