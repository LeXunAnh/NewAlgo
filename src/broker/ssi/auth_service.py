"""SSI authentication service (UI-agnostic, no input()/print())."""
from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack
from typing import Any

from ssi_sdk import AsyncAuth, AsyncTrading, Config
from ssi_sdk.exceptions import AuthenticationError, SSIError

from broker.base import AuthResult, TokenStatus, mask_secret
from broker.ssi.token_cache import load_token, save_token
from broker.ssi.market_data import SSIMarketData
from broker.ssi.market_stream import SSIMarketStream 

logger = logging.getLogger(__name__)

# Smart OTP approval polling: 
APPROVAL_POLL_INTERVAL_S = 5
APPROVAL_POLL_MAX_RETRIES = 6


def _extract_transaction_id(response: Any) -> str | None:
    """Smart OTP transaction id from a request_otp() response (dict, camelCase or snake_case)."""
    if not isinstance(response, dict):
        return None
    data = response.get("data")
    for source in (data if isinstance(data, dict) else {}, response):
        transaction_id = source.get("transactionId") or source.get("transaction_id")
        if transaction_id:
            return str(transaction_id)
    return None


class SSIAuthService:
    """Owns one AsyncAuth session and exposes the auth use cases."""

    def __init__(self, config: Config) -> None:
        self._config = config
        self._stack: AsyncExitStack | None = None
        self._auth: Any = None
        self._lock = asyncio.Lock()
        self._pending_transaction_id: str | None = None
        self.market_data = SSIMarketData(self._require_auth)
        self.market_stream = SSIMarketStream(self._require_auth)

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
            if error := await self.market_stream.disconnect():    
                logger.warning("SSI market stream did not close cleanly: %s", error)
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
    async def request_otp(self) -> AuthResult:
        """Ask SSI for an OTP. Smart OTP (transaction id returned) -> approve in the app, then
        wait_for_approval(); otherwise type the 6-digit code and press Connect."""
        auth = self._require_auth()
        async with self._lock:
            try:
                response = await auth.request_otp()
            except AuthenticationError as exc:
                logger.warning("request_otp failed: %s", exc)
                return AuthResult(False, f"Authentication failed: {exc}")
            except SSIError as exc:
                logger.error("request_otp SSI error: %s", exc)
                return AuthResult(False, f"SSI error: {exc}")
            logger.debug("request_otp response type: %s", type(response).__name__)
            self._pending_transaction_id = _extract_transaction_id(response)
        if self._pending_transaction_id:
            return AuthResult(
                True,
                "Smart OTP requested. Approve it in the SSI iBoard app, then press 'Wait for approval'.",
                needs_approval=True,
            )
        return AuthResult(True, "OTP requested. Enter the 6-digit code and press Connect.", needs_otp=True)

    async def wait_for_approval(self) -> AuthResult:
        """Poll the pending Smart OTP transaction until approved (about 30 s), then save the token."""
        auth = self._require_auth()
        async with self._lock:
            transaction_id = self._pending_transaction_id
            if not transaction_id:
                return AuthResult(False, "No pending Smart OTP request. Press Request OTP first.")
            try:
                await auth.ensure_authenticated(
                    transaction_id=transaction_id,
                    poll_interval_ms=APPROVAL_POLL_INTERVAL_S,
                    poll_max_retries=APPROVAL_POLL_MAX_RETRIES,
                )
                if auth.token is None:
                    return AuthResult(False, "Approval finished but no token was returned.")
                save_token(auth.token)
            except AuthenticationError as exc:
                logger.warning("wait_for_approval auth error: %s", exc)
                return AuthResult(False, f"Approval failed or timed out: {exc}")
            except (SSIError, OSError) as exc:
                logger.error("wait_for_approval error: %s", exc)
                return AuthResult(False, f"Error: {exc}")
            self._pending_transaction_id = None
        return AuthResult(True, "Approved; token saved.")

    async def refresh(self) -> AuthResult:
        """Refresh the access token with the refresh token and persist it."""
        auth = self._require_auth()
        async with self._lock:
            if auth.token is None:
                return AuthResult(False, "No token to refresh. Press Connect first.", needs_otp=True)
            if not auth.has_refresh_token:
                return AuthResult(False, "No refresh token. Request an OTP and press Connect.", needs_otp=True)
            try:
                save_token(await auth.refresh())
            except AuthenticationError as exc:
                logger.warning("refresh auth error: %s", exc)
                return AuthResult(False, f"Refresh failed: {exc}", needs_otp=True)
            except (SSIError, OSError) as exc:
                logger.error("refresh error: %s", exc)
                return AuthResult(False, f"Error: {exc}")
        return AuthResult(True, "Token refreshed and saved.")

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