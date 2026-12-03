"""SSI authentication service (UI-agnostic, no input()/print())."""
from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack
from dataclasses import dataclass
from typing import Any

from ssi_sdk import AsyncAuth, AsyncTrading, Config
from ssi_sdk.exceptions import AuthenticationError, SSIError

from broker.ssi.auth_helper import load_token, save_token
from broker.ssi.market_data import SSIMarketData

logger = logging.getLogger(__name__)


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


class SSIAuthService:
    """Owns one AsyncAuth session and exposes the auth use cases."""

    def __init__(self, config: Config) -> None:
        self._config = config
        self._stack: AsyncExitStack | None = None
        self._auth: Any = None
        self._lock = asyncio.Lock()
        self.market_data = SSIMarketData(self._require_auth)

    # ---- lifecycle -------------------------------------------------
    async def start(self) -> None:
        if self._stack is not None:
            return
        self._stack = AsyncExitStack()
        self._auth = await self._stack.enter_async_context(AsyncAuth(self._config))
        logger.info("SSI auth session started")

    async def close(self) -> None:
        """Close the session. State is cleared first so a failing close can never leave a usable session."""
        if self._stack is None:
            return
        stack = self._stack
        self._stack = None
        self._auth = None
        self._pending_transaction_id = None
        try:
            await stack.aclose()
        finally:
            logger.info("SSI auth session closed")

    def _require_auth(self) -> Any:
        if self._auth is None:
            raise RuntimeError("SSIAuthService.start() has not been called")
        return self._auth

    # ---- status ----------------------------------------------------
    def get_token_status(self) -> TokenStatus:
        auth = self._require_auth()
        token = auth.token
        if token is None:
            return TokenStatus(False, "None", "-", True, False)
        return TokenStatus(
            has_token=True,
            access_token_masked=mask_secret(token.access_token),
            expires_at=str(token.expires_at),
            is_expired=bool(auth.is_token_expired),
            has_refresh_token=bool(auth.has_refresh_token),
        )

    # ---- use cases -------------------------------------------------
    async def ensure_authenticated(self, otp: str | None = None) -> AuthResult:
        """Menu 4: same call as the CLI (otp=None when empty)."""
        auth = self._require_auth()
        async with self._lock:
            try:
                await auth.ensure_authenticated(otp=otp or None)
            except AuthenticationError as exc:
                logger.warning("ensure_authenticated failed: %s", exc)
                return AuthResult(False, f"Authentication failed: {exc}")
            except SSIError as exc:
                logger.error("ensure_authenticated SSI error: %s", exc)
                return AuthResult(False, f"SSI error: {exc}")
        return AuthResult(True, "Authenticated (token not saved yet).")

    async def save_token_cache(self) -> AuthResult:
        """Menu 2: persist the current token to token_cache.json."""
        auth = self._require_auth()
        async with self._lock:
            if auth.token is None:
                return AuthResult(False, "No token to save. Authenticate first.")
            try:
                save_token(auth.token)
            except OSError as exc:
                logger.error("Failed to write token cache: %s", exc)
                return AuthResult(False, f"Cannot write token cache: {exc}")
        return AuthResult(True, "Token saved to cache file.")

    async def connect_from_cache(self, otp: str | None = None) -> AuthResult:
        """Menu 9: use cached token; else (refresh,) else authenticate with OTP."""
        auth = self._require_auth()
        async with self._lock:
            try:
                cached = load_token()
                if cached is not None:
                    await auth.token_manager.set_token(cached)
                    if not auth.is_token_expired:
                        return AuthResult(True, "Cached token is still valid.")
                    if auth.has_refresh_token:
                        try:
                            save_token(await auth.refresh())
                            return AuthResult(True, "Cached token expired; refreshed.")
                        except SSIError as exc:
                            logger.warning("Refresh failed, need OTP: %s", exc)

                if not otp:
                    return AuthResult(
                        False, "No valid cached token. Enter OTP and retry.", needs_otp=True
                    )
                await auth.authenticate(otp=otp)
                if auth.token is None:
                    return AuthResult(False, "Authenticate returned no token.")
                save_token(auth.token)
                return AuthResult(True, "Authenticated with OTP; token saved.")
            except AuthenticationError as exc:
                logger.warning("connect_from_cache auth error: %s", exc)
                return AuthResult(False, f"Authentication failed: {exc}")
            except (SSIError, OSError) as exc:
                logger.error("connect_from_cache error: %s", exc)
                return AuthResult(False, f"Error: {exc}")

    async def get_account_info(self) -> Any:
        """Read-only call (same as menu 6). Raises SSIError on failure."""
        auth = self._require_auth()
        async with AsyncTrading(auth) as trading:
            return await trading.account.get_account_info()