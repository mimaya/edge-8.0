from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
import logging
import random
import threading
import time
from typing import Any

from edge.angel_broker.instrument_provider import InstrumentProvider
from edge.angel_broker.session import AngelSession
from edge.core.interfaces import ReconnectCallback, TickCallback, TickProvider
from edge.core.models import Tick, TickMode
from edge.core.utils import IST

logger = logging.getLogger("angel.tick_provider")

_EXCHANGE_TYPE_MAP: dict[str, int] = {
    "NSE": 1,
    "NFO": 2,
    "BSE": 3,
    "BFO": 4,
    "MCX": 5,
    "NCDEX": 7,
    "CDS": 13,
}

_AUTH_ERROR_MARKERS = (
    "INVALID TOKEN",
    "TOKEN EXPIRED",
    "AG8001",
    "AG8002",
    "AB1010",
    "AB8050",
)


@dataclass(slots=True)
class _TickTarget:
    exchange: str
    symbol: str
    token: str
    exchange_type: int
    price_scale: float
    mode: TickMode


class AngelTickProvider(TickProvider):
    """
    SmartWebSocketV2 implementation of TickProvider for Angel One SmartAPI.
    Manages socket lifecycle, auto-resubscription on reconnect, and binary/dict tick parsing.
    """

    def __init__(
        self,
        session: AngelSession,
        instrument_provider: InstrumentProvider,
        *,
        correlation_id: str = "edge_ticks",
        default_mode: TickMode = TickMode.QUOTE,
        backoff_min_sec: float = 1.0,
        backoff_max_sec: float = 30.0,
    ) -> None:
        self._session = session
        self._instrument_provider = instrument_provider
        self._correlation_id = correlation_id
        self._default_mode = default_mode
        self._backoff_min = max(0.5, float(backoff_min_sec))
        self._backoff_max = max(self._backoff_min, float(backoff_max_sec))

        self._on_tick: TickCallback | None = None
        self._on_reconnect: ReconnectCallback | None = None

        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._opened = False
        self._has_connected_once = False
        self._ws: Any | None = None

        self._lock = threading.RLock()
        self._ws_lock = threading.RLock()
        self._targets: dict[tuple[str, str], _TickTarget] = {}
        self._token_index: dict[str, _TickTarget] = {}

    @property
    def is_connected(self) -> bool:
        with self._lock:
            return self._opened

    def set_handlers(
        self,
        *,
        on_tick: TickCallback | None = None,
        on_reconnect: ReconnectCallback | None = None,
    ) -> None:
        if on_tick is not None:
            self._on_tick = on_tick
        if on_reconnect is not None:
            self._on_reconnect = on_reconnect

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._stop_event.clear()
        with self._lock:
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(
                    target=self._run_forever,
                    name="angel_tick_ws",
                    daemon=True,
                )
                self._thread.start()
                logger.info("AngelTickProvider background thread started.")

    async def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            self._opened = False

        with self._ws_lock:
            ws = self._ws
            self._ws = None

        if ws is not None:
            try:
                await asyncio.to_thread(ws.close_connection)
            except Exception:
                pass

        if self._thread is not None and self._thread.is_alive():
            await asyncio.to_thread(self._thread.join, 2.5)
        self._thread = None
        self._loop = None
        logger.info("AngelTickProvider stopped.")

    async def subscribe(
        self,
        exchange: str,
        symbol: str,
        *,
        mode: TickMode | None = None,
    ) -> None:
        effective_mode = mode or self._default_mode
        target = self._resolve_target(exchange, symbol, effective_mode)
        key = (target.exchange, target.symbol)

        with self._lock:
            prev = self._targets.get(key)
            self._targets[key] = target
            self._token_index[target.token] = target
            opened = self._opened

        if opened:
            if prev is not None and prev.mode != target.mode:
                await asyncio.to_thread(self._send_ws_subscription, prev, False)
            await asyncio.to_thread(self._send_ws_subscription, target, True)

    async def unsubscribe(
        self,
        exchange: str,
        symbol: str,
        *,
        mode: TickMode | None = None,
    ) -> None:
        key = (exchange.strip().upper(), symbol.strip().upper())
        with self._lock:
            target = self._targets.pop(key, None)
            if target is not None:
                self._token_index.pop(target.token, None)
            opened = self._opened

        if target is not None and opened:
            await asyncio.to_thread(self._send_ws_subscription, target, False)

    # ------------------------------------------------------------------
    # Background WebSocket Loop
    # ------------------------------------------------------------------

    def _run_forever(self) -> None:
        backoff = self._backoff_min

        while not self._stop_event.is_set():
            if self._loop is None or self._loop.is_closed():
                time.sleep(0.25)
                continue

            start_ts = time.monotonic()
            try:
                creds = self._fetch_ws_credentials()
                ws = self._create_ws(creds)
                with self._ws_lock:
                    self._ws = ws

                ws.on_open = self._on_open
                ws.on_data = self._on_data
                ws.on_error = self._on_error
                ws.on_close = self._on_close

                ws.connect()
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.warning("AngelTickProvider socket loop error: %s", exc)
            finally:
                with self._lock:
                    self._opened = False
                with self._ws_lock:
                    self._ws = None

            if self._stop_event.is_set():
                break

            lived = time.monotonic() - start_ts
            if lived >= 10.0:
                backoff = self._backoff_min

            delay = backoff * random.uniform(0.8, 1.2)
            logger.info("Reconnecting AngelTickProvider in %.2fs...", delay)
            self._stop_event.wait(timeout=delay)
            backoff = min(backoff * 2.0, self._backoff_max)

    def _fetch_ws_credentials(self) -> dict[str, str]:
        assert self._loop is not None
        fut = asyncio.run_coroutine_threadsafe(self._session.get_ws_credentials(), self._loop)
        return fut.result(timeout=15.0)

    @staticmethod
    def _create_ws(creds: dict[str, str]) -> Any:
        from SmartApi.smartWebSocketV2 import SmartWebSocketV2

        return SmartWebSocketV2(
            creds["auth_token"],
            creds["api_key"],
            creds["client_code"],
            creds["feed_token"],
            max_retry_attempt=0,
        )

    def _on_open(self, *_args: Any) -> None:
        with self._lock:
            self._opened = True
            is_reconnect = self._has_connected_once
            self._has_connected_once = True
            targets = list(self._targets.values())

        logger.info(
            "AngelTickProvider connected (%s) | active_targets=%d",
            "reconnected" if is_reconnect else "initial",
            len(targets),
        )

        # Group active subscriptions by (mode, exchange_type) for clean batch resubscription
        grouped: dict[tuple[int, int], list[str]] = {}
        for t in targets:
            grouped.setdefault((t.mode.ws_mode, t.exchange_type), []).append(t.token)

        with self._ws_lock:
            ws = self._ws

        if ws is not None:
            for (ws_mode, ex_type), tokens in grouped.items():
                try:
                    ws.subscribe(
                        self._correlation_id,
                        ws_mode,
                        [{"exchangeType": ex_type, "tokens": tokens}],
                    )
                except Exception:
                    logger.exception("Failed batch resubscription for mode=%s ex_type=%s", ws_mode, ex_type)

        if is_reconnect and self._on_reconnect is not None and self._loop is not None and not self._loop.is_closed():
            asyncio.run_coroutine_threadsafe(self._on_reconnect(), self._loop)

    def _on_close(self, *_args: Any) -> None:
        with self._lock:
            self._opened = False
        with self._ws_lock:
            self._ws = None
        if not self._stop_event.is_set():
            logger.warning("AngelTickProvider WebSocket closed.")

    def _on_error(self, *_args: Any) -> None:
        err_text = str(_args[-1] if _args else "unknown")
        logger.warning("AngelTickProvider WebSocket error: %s", err_text)
        if any(marker in err_text.upper() for marker in _AUTH_ERROR_MARKERS):
            self._session.invalidate(f"Tick WS auth error: {err_text}")

    def _on_data(self, *_args: Any) -> None:
        if self._stop_event.is_set():
            return
        message = _args[-1] if _args else None
        if not isinstance(message, dict):
            return

        token = str(message.get("token") or "").strip()
        if not token:
            return

        with self._lock:
            target = self._token_index.get(token)
        if target is None:
            return

        raw_ltp = message.get("last_traded_price")
        if raw_ltp in (None, ""):
            return

        scale = target.price_scale
        ts_ms = int(message.get("exchange_timestamp") or 0)
        ts_dt = (
            datetime.fromtimestamp(ts_ms / 1000.0, tz=IST)
            if ts_ms > 0
            else datetime.now(IST)
        )

        best_bid = 0.0
        best_ask = 0.0
        best_five_buy = message.get("best_5_buy_data")
        if isinstance(best_five_buy, list) and best_five_buy:
            best_bid = self._scale(best_five_buy[0].get("price"), scale)
        best_five_sell = message.get("best_5_sell_data")
        if isinstance(best_five_sell, list) and best_five_sell:
            best_ask = self._scale(best_five_sell[0].get("price"), scale)

        tick = Tick(
            exchange=target.exchange,
            symbol=target.symbol,
            token=target.token,
            ltp=self._scale(raw_ltp, scale),
            mode=target.mode.value,
            timestamp=ts_dt,
            timestamp_ms=ts_ms,
            last_traded_qty=float(message.get("last_traded_quantity") or 0.0),
            avg_traded_price=self._scale(message.get("average_traded_price"), scale),
            volume=float(
                message.get("volume_trade_for_the_day")
                or message.get("volume_traded_for_the_day")
                or 0.0
            ),
            open=self._scale(message.get("open_price_of_the_day"), scale),
            high=self._scale(message.get("high_price_of_the_day"), scale),
            low=self._scale(message.get("low_price_of_the_day"), scale),
            close=self._scale(message.get("closed_price"), scale),
            oi=float(message.get("open_interest") or 0.0),
            bid_price=best_bid,
            ask_price=best_ask,
        )

        if self._on_tick is not None and self._loop is not None and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._dispatch_tick_async, tick)

    def _dispatch_tick_async(self, tick: Tick) -> None:
        if self._on_tick is not None and self._loop is not None and not self._loop.is_closed():
            self._loop.create_task(self._safe_invoke_handler(tick))

    async def _safe_invoke_handler(self, tick: Tick) -> None:
        if self._on_tick is None:
            return
        try:
            await self._on_tick(tick)
        except Exception:
            logger.exception("Tick handler failed for %s:%s", tick.exchange, tick.symbol)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _resolve_target(self, exchange: str, symbol: str, mode: TickMode) -> _TickTarget:
        ex = exchange.strip().upper()
        sym = symbol.strip().upper()
        inst = self._instrument_provider.get_by_exchange_symbol(ex, sym)
        if inst is None:
            raise ValueError(f"Instrument not found for {ex}:{sym}")

        ex_type = _EXCHANGE_TYPE_MAP.get(inst.exchange.upper())
        if ex_type is None:
            raise ValueError(f"Unsupported exchange for tick WebSocket: {inst.exchange}")

        scale = 10_000_000.0 if inst.exchange.upper() in {"CDS", "CDE"} else 100.0
        return _TickTarget(
            exchange=ex,
            symbol=inst.symbol,
            token=str(inst.token),
            exchange_type=ex_type,
            price_scale=scale,
            mode=mode,
        )

    def _send_ws_subscription(self, target: _TickTarget, subscribe: bool) -> None:
        with self._ws_lock:
            ws = self._ws
        if ws is None:
            return
        token_list = [{"exchangeType": target.exchange_type, "tokens": [target.token]}]
        if subscribe:
            ws.subscribe(self._correlation_id, target.mode.ws_mode, token_list)
            logger.debug("Subscribed tick token %s:%s (%s)", target.exchange, target.symbol, target.mode.value)
        else:
            ws.unsubscribe(self._correlation_id, target.mode.ws_mode, token_list)
            logger.debug("Unsubscribed tick token %s:%s", target.exchange, target.symbol)

    @staticmethod
    def _scale(raw: Any, price_scale: float) -> float:
        if raw in (None, ""):
            return 0.0
        try:
            return float(raw) / price_scale
        except (TypeError, ValueError):
            return 0.0