"""Broker-agnostic auth contracts shared by every broker integration."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


def mask_secret(value: str | None) -> str:
    """Mask a secret, keeping only a few chars for identification."""
    if not value:
        return "None"
    if len(value) <= 12:
        return "***"
    return f"{value[:6]}...{value[-4:]}"


@dataclass(frozen=True)
class TokenStatus:
    has_token: bool
    access_token_masked: str
    expires_at: str
    is_expired: bool
    has_refresh_token: bool

    @property
    def is_valid(self) -> bool:
        return self.has_token and not self.is_expired


@dataclass(frozen=True)
class AuthResult:
    ok: bool
    message: str
    needs_otp: bool = False
    needs_approval: bool = False  # Smart OTP: user must approve in the broker app


class BrokerAuthService(Protocol):
    """What the UI/registry needs from a broker session. UI-agnostic."""

    async def start(self) -> None: ...

    async def close(self) -> None: ...

    def get_token_status(self) -> TokenStatus: ...

    async def request_otp(self) -> AuthResult: ...

    async def connect_from_cache(self, otp: str | None = None) -> AuthResult: ...

    async def refresh(self) -> AuthResult: ...

    async def wait_for_approval(self) -> AuthResult: ...

    async def get_account_info(self) -> Any: ...
