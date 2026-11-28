from __future__ import annotations

import asyncio
import logging
from typing import Any

import pyotp

logger = logging.getLogger("angel.session")


class AngelSession:
    """Thread-safe session manager that holds and authenticates the low-level SmartAPI SDK handle."""

    def __init__(self, api_key: str, client_code: str, password: str, totp_secret: str) -> None:
        self.api_key = api_key
        self.client_code = client_code
        self.password = password
        self.totp_secret = totp_secret.replace(" ", "").strip()

        self._lock = asyncio.Lock()
        self._handle: Any | None = None
        self.auth_token: str | None = None
        self.feed_token: str | None = None

    async def get_handle(self) -> Any:
        """Returns the active SDK handle. Authenticates automatically if not logged in."""
        if self._handle is not None:
            return self._handle

        async with self._lock:
            if self._handle is not None:
                return self._handle

            self._handle = await self._authenticate()
            return self._handle

    async def get_ws_credentials(self) -> dict[str, str]:
        """Ensures an active session and returns credentials required for SmartAPI WebSockets."""
        await self.get_handle()
        if not self.auth_token or not self.feed_token:
            self.invalidate("Missing auth_token or feed_token")
            await self.get_handle()
        return {
            "api_key": self.api_key,
            "client_code": self.client_code,
            "auth_token": self.auth_token or "",
            "feed_token": self.feed_token or "",
        }

    def invalidate(self, reason: str = "") -> None:
        """Clears the handle so the next call performs a fresh login."""
        logger.warning("Invalidating Angel session handle: %s", reason)
        self._handle = None
        self.auth_token = None
        self.feed_token = None

    async def logout(self) -> None:
        """Terminates session upstream and clears tokens."""
        async with self._lock:
            if self._handle:
                try:
                    await asyncio.to_thread(self._handle.terminateSession, self.client_code)
                except Exception as exc:
                    logger.debug("Logout notice: %s", exc)
            self.invalidate("Logged out")

    async def _authenticate(self) -> Any:
        from SmartApi import SmartConnect

        logger.info("Authenticating with Angel SmartAPI for client: %s", self.client_code)
        handle = SmartConnect(self.api_key)
        totp = pyotp.TOTP(self.totp_secret).now()

        res = await asyncio.to_thread(
            handle.generateSession,
            self.client_code,
            self.password,
            totp,
        )

        if not isinstance(res, dict) or not res.get("status"):
            err_msg = (res or {}).get("message", "Login rejected without error message")
            raise ConnectionError(f"SmartAPI login failed: {err_msg}")

        data = res.get("data") or {}
        self.auth_token = data.get("jwtToken")
        self.feed_token = await asyncio.to_thread(handle.getfeedToken)

        logger.info("Angel session authenticated successfully.")
        return handle