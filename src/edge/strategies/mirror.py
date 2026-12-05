from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from enum import Enum
import logging
from math import ceil
from typing import Any
from uuid import uuid4

from edge.core.models import (
    Candle,
    ModifyOrderRequest,
    Order,
    OrderSide,
    OrderStatus,
    OrderType,
    OrderVariety,
    ProductType,
    Tick,
    TickMode,
    TimeInForce,
)
from edge.core.utils import IST, ensure_tz, now
from edge.strategies.base import BaseStrategy, StrategyContext
from edge.services.candle_streamer import select_signal_candle

logger = logging.getLogger("edge.strategy.mirror")

TERMINAL_ORDER_STATUSES = {
    OrderStatus.CANCELLED,
    OrderStatus.REJECTED,
    OrderStatus.COMPLETE,
}


class LegKind(str, Enum):
    """Four lifecycle legs tracked per option slot."""

    ENTRY = "ENTRY"
    REENTRY = "REENTRY"
    T1 = "T1"
    SL = "SL"

    @property
    def side(self) -> OrderSide:
        """ENTRY and REENTRY buy options; T1 and SL sell to exit."""
        if self in {LegKind.ENTRY, LegKind.REENTRY}:
            return OrderSide.BUY
        return OrderSide.SELL


@dataclass(slots=True)
class MirrorConfig:
    """Configuration for MirrorStrategy across index candles and option slots."""

    candle_inst_exchange: str = "NSE"
    candle_inst_name: str = "Nifty 50"
    candle_interval: int = 5
    candle_start_hhmm: str = "09:15"
    candle_end_hhmm: str = "15:30"
    cutoff_hhmm: str = "15:10"
    trade_inst_exchange: str = "NFO"
    trade_inst_name: str = "NIFTY"
    trade_inst_strike_steps: int = 50
    trade_inst_strike_offset: float = 0.0
    trade_triggerprice_buffer: float = 0.5
    trigger_limit_gap: float = 0.5
    sl_activation_gap: float = 2.0
    tick_size: float = 0.05
    min_risk_points: float = 0.0
    max_risk_points: float = 20.0
    sl_multiplier: float = 1.0
    reentry_multiplier: float = 0.5
    t1_multiplier: float = 0.5
    entry_qty: int = 50
    reentry_qty: int = 0
    t1_qty_ratio: float = 0.5
    dual_side_candles: int = 0
    product_type: ProductType = ProductType.INTRADAY
    variety: OrderVariety = OrderVariety.STOPLOSS
    entry_order_type: OrderType = OrderType.STOPLOSS_LIMIT
    tick_mode: TickMode = TickMode.QUOTE

    @property
    def start_time(self) -> time:
        """Session start time used to index early dual-side candles."""
        return self._parse_time(self.candle_start_hhmm, 9, 15)

    @property
    def end_time(self) -> time:
        """Session end time."""
        return self._parse_time(self.candle_end_hhmm, 15, 30)

    @property
    def cutoff_time(self) -> time:
        """Latest bar timestamp eligible for new entry signals."""
        return self._parse_time(self.cutoff_hhmm, 15, 10)

    def validate(self) -> None:
        """Validates required symbols, intervals, risk bounds, and leg ratios."""
        if not self.candle_inst_exchange.strip():
            raise ValueError("candle_inst_exchange is required")
        if not self.candle_inst_name.strip():
            raise ValueError("candle_inst_name is required")
        if int(self.candle_interval) <= 0:
            raise ValueError("candle_interval must be > 0")
        if not self.trade_inst_exchange.strip():
            raise ValueError("trade_inst_exchange is required")
        if not self.trade_inst_name.strip():
            raise ValueError("trade_inst_name is required")
        if int(self.entry_qty) <= 0:
            raise ValueError("entry_qty must be > 0")
        if int(self.reentry_qty) < 0:
            raise ValueError("reentry_qty must be >= 0")
        if not 0 < float(self.t1_qty_ratio) <= 1:
            raise ValueError("t1_qty_ratio must be in (0, 1]")
        if float(self.tick_size) < 0:
            raise ValueError("tick_size must be >= 0")

    @staticmethod
    def _parse_time(value: str, default_h: int, default_m: int) -> time:
        """Parses HH:MM strings safely with fallback defaults."""
        try:
            hh, mm = value.split(":")
            return time(int(hh), int(mm))
        except Exception:
            return time(default_h, default_m)


@dataclass(slots=True)
class MirrorLegState:
    """Tracks a single order leg (ENTRY, REENTRY, T1, or SL) and its group_id."""

    kind: LegKind
    side: OrderSide
    group_id: str
    order_id: str | None = None
    quantity: int = 0
    filled_qty: float = 0.0
    avg_fill_price: float | None = None
    price: float | None = None
    trigger_price: float | None = None
    status: OrderStatus = OrderStatus.UNKNOWN

    @property
    def is_placed(self) -> bool:
        return bool(self.order_id)

    @property
    def is_complete(self) -> bool:
        return self.status == OrderStatus.COMPLETE

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_ORDER_STATUSES

    @property
    def is_active(self) -> bool:
        return self.is_placed and not self.is_terminal


@dataclass(slots=True)
class MirrorPosition:
    """Per-slot (CE or PE) position state and derived anchor/risk/target levels."""

    position_id: str
    slot_id: str
    exchange: str
    symbol: str
    option_type: str
    index_candle_ts: datetime
    entry_price: float
    trigger_price: float | None
    risk: float
    target_points: float
    reentry_points: float
    sl_points: float
    t1_qty_ratio: float
    group_prefix: str
    anchored_price: float | None = None
    last_price: float | None = None
    opened_at: datetime | None = None
    closed_at: datetime | None = None
    close_reason: str = ""
    entry_leg: MirrorLegState = field(init=False)
    reentry_leg: MirrorLegState = field(init=False)
    t1_leg: MirrorLegState = field(init=False)
    sl_leg: MirrorLegState = field(init=False)

    def __post_init__(self) -> None:
        """Creates distinct group_ids per leg so OrderGroup tracks each leg cleanly."""
        self.entry_leg = MirrorLegState(
            kind=LegKind.ENTRY, side=LegKind.ENTRY.side, group_id=f"{self.group_prefix}_ent"
        )
        self.reentry_leg = MirrorLegState(
            kind=LegKind.REENTRY, side=LegKind.REENTRY.side, group_id=f"{self.group_prefix}_re"
        )
        self.t1_leg = MirrorLegState(
            kind=LegKind.T1, side=LegKind.T1.side, group_id=f"{self.group_prefix}_t1"
        )
        self.sl_leg = MirrorLegState(
            kind=LegKind.SL, side=LegKind.SL.side, group_id=f"{self.group_prefix}_sl"
        )

    def all_legs(self) -> tuple[MirrorLegState, MirrorLegState, MirrorLegState, MirrorLegState]:
        return (self.entry_leg, self.reentry_leg, self.t1_leg, self.sl_leg)

    @property
    def total_open_qty(self) -> float:
        return round(self.entry_leg.filled_qty + self.reentry_leg.filled_qty, 2)

    @property
    def total_closed_qty(self) -> float:
        return round(self.t1_leg.filled_qty + self.sl_leg.filled_qty, 2)

    @property
    def open_qty(self) -> float:
        return max(0.0, round(self.total_open_qty - self.total_closed_qty, 2))

    @property
    def avg_open_price(self) -> float:
        qty_sum = 0.0
        cost_sum = 0.0
        for leg in (self.entry_leg, self.reentry_leg):
            if leg.filled_qty > 0 and leg.avg_fill_price is not None:
                qty_sum += leg.filled_qty
                cost_sum += leg.filled_qty * leg.avg_fill_price
        return round(cost_sum / qty_sum, 2) if qty_sum > 0 else 0.0

    @property
    def target_qty(self) -> int:
        if self.total_open_qty <= 0:
            return 0
        return max(1, int(ceil(self.total_open_qty * float(self.t1_qty_ratio or 0.5))))

    @property
    def reentry_price(self) -> float | None:
        if self.anchored_price is None:
            return None
        return round(self.anchored_price - self.reentry_points, 2)

    @property
    def stop_price(self) -> float | None:
        if self.anchored_price is None:
            return None
        return max(0.0, round(self.anchored_price - self.sl_points, 2))

    @property
    def target_price(self) -> float | None:
        if self.anchored_price is None:
            return None
        return round(self.anchored_price + self.target_points, 2)

    @property
    def realized_pnl(self) -> float:
        avg_open = self.avg_open_price
        if avg_open <= 0:
            return 0.0
        pnl = 0.0
        for leg in (self.t1_leg, self.sl_leg):
            if leg.filled_qty > 0 and leg.avg_fill_price is not None:
                pnl += leg.filled_qty * (leg.avg_fill_price - avg_open)
        return round(pnl, 2)

    @property
    def unrealized_pnl(self) -> float:
        avg_open = self.avg_open_price
        if avg_open <= 0 or self.open_qty <= 0 or self.last_price is None:
            return 0.0
        return round(self.open_qty * (self.last_price - avg_open), 2)

    @property
    def is_closed(self) -> bool:
        return self.closed_at is not None

    def to_dict(self) -> dict[str, Any]:
        return {
            "position_id": self.position_id,
            "slot_id": self.slot_id,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "option_type": self.option_type,
            "index_candle_ts": self.index_candle_ts.isoformat(),
            "entry_price": self.entry_price,
            "trigger_price": self.trigger_price,
            "anchored_price": self.anchored_price,
            "last_price": self.last_price,
            "risk": self.risk,
            "target_points": self.target_points,
            "reentry_points": self.reentry_points,
            "sl_points": self.sl_points,
            "target_price": self.target_price,
            "reentry_price": self.reentry_price,
            "stop_price": self.stop_price,
            "avg_open_price": self.avg_open_price,
            "total_open_qty": self.total_open_qty,
            "total_closed_qty": self.total_closed_qty,
            "open_qty": self.open_qty,
            "realized_pnl": self.realized_pnl,
            "unrealized_pnl": self.unrealized_pnl,
            "is_closed": self.is_closed,
            "close_reason": self.close_reason,
        }


@dataclass(slots=True)
class EntrySignal:
    """Candidate option entry produced by MirrorSignalEngine from an index candle."""

    exchange: str
    symbol: str
    option_type: str
    index_candle_ts: datetime
    trigger_price: float
    limit_price: float
    risk: float


class MirrorSignalEngine:
    """Builds CE/PE entry signals from index candles and matching option bars."""

    def __init__(self, config: MirrorConfig, ctx: StrategyContext) -> None:
        self.config = config
        self.ctx = ctx

    async def evaluate_candle(self, candle: Candle) -> list[EntrySignal]:
        """Evaluates an index candle and returns entry signals for CE/PE slots."""
        candle_ts = ensure_tz(candle.timestamp, IST)
        if candle_ts.time() > self.config.cutoff_time:
            return []

        option_types = self._select_option_types(candle, candle_ts)
        signals: list[EntrySignal] = []
        for opt_type in option_types:
            sig = await self._build_signal_for_side(candle, candle_ts, opt_type)
            if sig is not None:
                signals.append(sig)
        return signals

    def _select_option_types(self, candle: Candle, candle_ts: datetime) -> list[str]:
        """Returns ['CE', 'PE'] during early dual-side bars, otherwise directional CE or PE."""
        if self._is_dual_side_candle(candle, candle_ts):
            return ["CE", "PE"]
        return ["PE" if candle.close > candle.open else "CE"]

    def _is_dual_side_candle(self, candle: Candle, candle_ts: datetime) -> bool:
        """Checks whether candle_ts falls within the first N session candles."""
        count = int(self.config.dual_side_candles or 0)
        if count <= 0:
            return False
        session_start = datetime.combine(candle_ts.date(), self.config.start_time, tzinfo=candle_ts.tzinfo)
        if candle_ts < session_start:
            return False
        elapsed_mins = int((candle_ts - session_start).total_seconds() // 60)
        candle_num = (elapsed_mins // max(1, int(candle.interval))) + 1
        return candle_num <= count

    def _compute_strike(self, candle: Candle, option_type: str) -> int:
        """Computes option strike using strike_steps and strike_offset."""
        step = max(1, int(self.config.trade_inst_strike_steps))
        offset = float(self.config.trade_inst_strike_offset)
        if option_type == "CE":
            return int(((candle.low - offset) // step) * step)
        upper = candle.high + offset
        return int(-(-upper // step) * step)

    def _find_nearest_option(self, option_type: str, strike: int, after_date: Any) -> Any | None:
        """Finds nearest-expiry option via StrategyContext.find_instruments."""
        ex = self.config.trade_inst_exchange.strip().upper()
        name = self.config.trade_inst_name.strip().upper()
        opt = option_type.strip().upper()
        candidates = self.ctx.find_instruments(
            lambda inst: (
                str(getattr(inst, "exchange", "")).upper() == ex
                and str(getattr(inst, "name", "")).upper() == name
                and str(getattr(inst, "option_type", "")).upper() == opt
                and getattr(inst, "strike", None) is not None
                and int(float(getattr(inst, "strike"))) == int(strike)
                and getattr(inst, "expiry", None) is not None
                and getattr(inst, "expiry") >= after_date
            )
        )
        if not candidates:
            return None
        candidates.sort(key=lambda inst: getattr(inst, "expiry"))
        return candidates[0]

    async def _build_signal_for_side(
        self, candle: Candle, candle_ts: datetime, option_type: str
    ) -> EntrySignal | None:
        """Resolves contract + option bar and checks min/max risk bounds."""
        strike = self._compute_strike(candle, option_type)
        inst = self._find_nearest_option(option_type, strike, candle_ts.date())
        if inst is None:
            return None

        end_dt = candle_ts + timedelta(minutes=int(candle.interval))
        bars = await self.ctx.get_candles(
            exchange=inst.exchange,
            symbol=inst.symbol,
            interval=int(candle.interval),
            start=candle_ts,
            end=end_dt,
            include_incomplete=True,
        )
        if not bars:
            return None
        opt_candle = bars[0]

        risk = round(min(float(self.config.max_risk_points), float(opt_candle.high) - float(opt_candle.low)), 2)
        if risk < float(self.config.min_risk_points):
            return None

        trigger = round(float(opt_candle.high) + float(self.config.trade_triggerprice_buffer), 2)
        limit_price = round(trigger + float(self.config.trigger_limit_gap or 0.0), 2)
        return EntrySignal(
            exchange=str(inst.exchange).upper(),
            symbol=str(inst.symbol).upper(),
            option_type=option_type,
            index_candle_ts=candle_ts,
            trigger_price=trigger,
            limit_price=limit_price,
            risk=risk,
        )

class MirrorPositionActor:
    """
    Per-slot (CE or PE) actor serializing ticks, order updates, rollover cleanup,
    and close requests through a single asyncio.Queue mailbox.
    """

    def __init__(
        self,
        *,
        slot_id: str,
        signal: EntrySignal,
        config: MirrorConfig,
        ctx: StrategyContext,
        strategy_id: str,
        on_closed: Any,
    ) -> None:
        self.slot_id = slot_id
        self.config = config
        self.ctx = ctx
        self.strategy_id = strategy_id
        self._on_closed = on_closed
        self.pos = self._build_position(signal)

        self._mailbox: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._closed_event = asyncio.Event()
        self._running = False
        self._close_reason = "ACTOR_STOPPED"
        self._seen_updates: set[tuple[str, str, float, float | None]] = set()

    def _log_stage(self, stage: str, *, extra: str = "") -> None:
        """Emits a structured single-line stage transition log via StrategyContext.log."""
        log = getattr(self.ctx, "log", logger)
        anchor_str = f"{self.pos.anchored_price:.2f}" if self.pos.anchored_price is not None else "-"
        t1_str = f"{self.pos.target_price:.2f}" if self.pos.target_price is not None else "-"
        re_str = f"{self.pos.reentry_price:.2f}" if self.pos.reentry_price is not None else "-"
        sl_str = f"{self.pos.stop_price:.2f}" if self.pos.stop_price is not None else "-"
        suffix = f" | {extra}" if extra else ""
        log.info(
            "MIRROR_STAGE | id=%s pos=%s slot=%s sym=%s stage=%s | "
            "anchor=%s open_qty=%.0f avg_open=%.2f | t1=%s re=%s sl=%s | pnl=%.2f%s",
            self.strategy_id,
            self.pos.position_id,
            self.slot_id,
            self.pos.symbol,
            stage,
            anchor_str,
            self.pos.open_qty,
            self.pos.avg_open_price,
            t1_str,
            re_str,
            sl_str,
            self.pos.realized_pnl,
            suffix,
        )

    def _build_position(self, signal: EntrySignal) -> MirrorPosition:
        """Initializes position anchor and point offsets from an EntrySignal."""
        risk = round(float(signal.risk), 2)
        anchor = self._normalize_price(signal.limit_price) or float(signal.limit_price)
        pos_id = f"{self.strategy_id}:{self.slot_id}:{signal.index_candle_ts.strftime('%Y%m%d%H%M%S')}"
        group_prefix = f"m_{self.slot_id.lower()}_{uuid4().hex[:8]}"
        sl_points = self._normalize_price(
            min(risk * float(self.config.sl_multiplier), float(self.config.max_risk_points))
        ) or 0.0
        target_points = self._normalize_price(risk * float(self.config.t1_multiplier)) or 0.0
        reentry_points = self._normalize_price(risk * float(self.config.reentry_multiplier)) or 0.0
        return MirrorPosition(
            position_id=pos_id,
            slot_id=self.slot_id,
            exchange=signal.exchange,
            symbol=signal.symbol,
            option_type=signal.option_type,
            index_candle_ts=signal.index_candle_ts,
            entry_price=anchor,
            trigger_price=signal.trigger_price,
            risk=risk,
            target_points=target_points,
            reentry_points=reentry_points,
            sl_points=sl_points,
            t1_qty_ratio=float(self.config.t1_qty_ratio),
            group_prefix=group_prefix,
            anchored_price=anchor,
        )

    async def start(self) -> None:
        """Starts the actor task and enqueues initial ENTRY order placement."""
        if self._running:
            return
        self._closed_event.clear()
        self._running = True
        self._task = asyncio.create_task(self._run(), name=f"mirror_actor_{self.pos.position_id}")
        await self._mailbox.put(("start", None))

    async def stop(self, reason: str = "STRATEGY_STOP") -> None:
        """Enqueues close and waits until actor cleanup completes."""
        if not self._running and self.pos.is_closed:
            return
        await self._mailbox.put(("close", reason))
        await self._closed_event.wait()

    @property
    def needs_pending_entry_cleanup(self) -> bool:
        """True when ENTRY was placed with zero fills and is still active."""
        entry = self.pos.entry_leg
        return (
            not self.pos.is_closed
            and entry.is_placed
            and entry.filled_qty <= 0
            and not entry.is_terminal
        )

    async def request_entry_cleanup(self) -> bool:
        """Cancels an unfilled pending entry on candle rollover."""
        if not self._running and self.pos.is_closed:
            return self.pos.open_qty <= 0
        fut: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
        await self._mailbox.put(("entry_cleanup", fut))
        ok = await fut
        if ok:
            await self._closed_event.wait()
        return ok

    def handles_order(self, order: Order, meta: dict[str, Any] | None = None) -> bool:
        """Returns True if order_id or group_id belongs to one of this actor's legs."""
        order_id = getattr(order, "order_id", None)
        group_id = (meta or {}).get("group_id") or getattr(order, "group_id", None)
        if order_id and order_id in {
            self.pos.entry_leg.order_id,
            self.pos.reentry_leg.order_id,
            self.pos.t1_leg.order_id,
            self.pos.sl_leg.order_id,
        }:
            return True
        if group_id and group_id in {leg.group_id for leg in self.pos.all_legs()}:
            return True
        return False

    def accepts_tick(self, tick: Tick) -> bool:
        """Returns True if tick matches this slot's option exchange and symbol."""
        return (
            str(tick.exchange).upper() == self.pos.exchange
            and str(tick.symbol).upper() == self.pos.symbol
        )

    def enqueue_tick(self, tick: Tick) -> None:
        if self._running and not self.pos.is_closed:
            self._mailbox.put_nowait(("tick", tick))

    def enqueue_order_update(self, order: Order, meta: dict[str, Any] | None = None) -> None:
        if self._running and not self.pos.is_closed:
            self._mailbox.put_nowait(("order_update", (order, meta or {})))

    async def _run(self) -> None:
        """Sequential consumer loop processing one mailbox item at a time."""
        try:
            while self._running:
                kind, payload = await self._mailbox.get()
                try:
                    if kind == "start":
                        await self._handle_start()
                    elif kind == "tick":
                        await self._handle_tick(payload)
                    elif kind == "order_update":
                        order_obj, meta = payload
                        await self._handle_order_update(order_obj, meta)
                    elif kind == "entry_cleanup":
                        await self._handle_entry_cleanup(payload)
                    elif kind == "close":
                        self._close_reason = str(payload or "CLOSE")
                        self._running = False
                finally:
                    self._mailbox.task_done()
        finally:
            await self._finalize(self._close_reason)
            self._closed_event.set()

    async def _handle_start(self) -> None:
        """Places the initial ENTRY order."""
        entry = self.pos.entry_leg
        if entry.is_placed or self.pos.is_closed:
            return
        await self._place_leg_order(
            leg=entry,
            qty=int(self.config.entry_qty),
            price=self.pos.anchored_price or self.pos.entry_price,
            trigger_price=self.pos.trigger_price,
            order_type=self.config.entry_order_type,
        )
        self._log_stage(
            "ENTRY_PLACED",
            extra=f"order_id={entry.order_id} qty={entry.quantity} trig={entry.trigger_price} px={entry.price}",
        )

    async def _handle_entry_cleanup(self, future: asyncio.Future[bool]) -> None:
        """Cancels an unfilled pending entry order on rollover."""
        entry = self.pos.entry_leg
        if not entry.is_placed:
            self._close_reason = "ENTRY_NOT_PLACED"
            self._running = False
            future.set_result(True)
            return
        if entry.filled_qty > 0:
            future.set_result(False)
            return
        if entry.is_terminal:
            self._close_reason = "ENTRY_TERMINAL"
            self._running = False
            future.set_result(True)
            return
        await self._cancel_leg_order(entry)
        if entry.filled_qty > 0 or entry.status == OrderStatus.COMPLETE:
            future.set_result(False)
            return
        self._close_reason = "ENTRY_EXPIRED"
        self._log_stage("ENTRY_EXPIRED", extra=f"order_id={entry.order_id}")
        self._running = False
        future.set_result(True)

    async def _handle_tick(self, tick: Tick) -> None:
        """Checks SL activation, optional pullback re-entry, and post-T1 anchor trailing."""
        ltp = float(tick.ltp)
        self.pos.last_price = ltp

        if self.pos.entry_leg.filled_qty <= 0 or self.pos.is_closed or self.pos.open_qty <= 0:
            return

        stop_price = self.pos.stop_price
        if stop_price is not None and not self.pos.sl_leg.is_placed:
            activation_price = stop_price + float(self.config.sl_activation_gap or 0.0)
            if ltp <= activation_price:
                await self._activate_stop_loss(stop_price, ltp=ltp)
                return

        reentry_price = self.pos.reentry_price
        if (
            int(self.config.reentry_qty or 0) > 0
            and reentry_price is not None
            and ltp <= reentry_price
            and self._can_open_reentry()
        ):
            await self._place_leg_order(
                leg=self.pos.reentry_leg,
                qty=int(self.config.reentry_qty),
                price=ltp,
                trigger_price=None,
                order_type=OrderType.MARKET,
            )
            self._log_stage(
                "REENTRY_PLACED",
                extra=f"order_id={self.pos.reentry_leg.order_id} qty={self.pos.reentry_leg.quantity} ltp={ltp:.2f}",
            )
            return

        if self._can_trail_anchor():
            await self._trail_anchor(ltp)

    async def _handle_order_update(self, order: Order, meta: dict[str, Any]) -> None:
        """Updates leg state and advances T1 / SL / close transitions."""
        order_id = str(getattr(order, "order_id", "") or "")
        group_id = meta.get("group_id") or getattr(order, "group_id", None)
        leg = self._resolve_leg(order_id=order_id, group_id=group_id)
        if leg is None:
            return

        status = getattr(order, "status", OrderStatus.UNKNOWN)
        filled_qty = float(getattr(order, "filled_qty", 0.0) or 0.0)
        avg_price = getattr(order, "avg_fill_price", None)
        avg_val = float(avg_price) if avg_price is not None and float(avg_price) > 0 else None

        dedup_key = (order_id or leg.group_id, getattr(status, "value", str(status)), filled_qty, avg_val)
        if dedup_key in self._seen_updates:
            return
        self._seen_updates.add(dedup_key)

        leg.status = status
        if filled_qty > 0:
            leg.filled_qty = round(filled_qty, 2)
        if avg_val is not None:
            leg.avg_fill_price = round(avg_val, 2)
            self.pos.last_price = leg.avg_fill_price

        if leg.kind == LegKind.ENTRY:
            if leg.filled_qty > 0 and self.pos.opened_at is None:
                self.pos.opened_at = now()
            if leg.filled_qty > 0:
                self.pos.anchored_price = self._normalize_price(self.pos.avg_open_price) or self.pos.avg_open_price
                self._log_stage(
                    "ENTRY_FILLED",
                    extra=f"order_id={leg.order_id} status={status.value} filled={leg.filled_qty:.0f} avg={leg.avg_fill_price or 0.0:.2f}",
                )
                await self._sync_t1_order()
            elif status in TERMINAL_ORDER_STATUSES and status != OrderStatus.COMPLETE:
                self._close_reason = f"ENTRY_{status.value}"
                self._log_stage(self._close_reason, extra=f"order_id={leg.order_id}")
                self._running = False

        elif leg.kind == LegKind.REENTRY:
            if leg.filled_qty > 0:
                prev_stop = self.pos.stop_price
                self.pos.anchored_price = self._normalize_price(self.pos.avg_open_price) or self.pos.avg_open_price
                if prev_stop is not None and self.pos.anchored_price is not None:
                    self.pos.sl_points = max(
                        0.0,
                        float(self._normalize_price(self.pos.anchored_price - prev_stop) or 0.0),
                    )
                self._log_stage(
                    "REENTRY_FILLED",
                    extra=f"order_id={leg.order_id} status={status.value} filled={leg.filled_qty:.0f} avg={leg.avg_fill_price or 0.0:.2f}",
                )
                await self._sync_t1_order()

        elif leg.kind == LegKind.T1:
            if status == OrderStatus.COMPLETE:
                if self.pos.open_qty <= 0:
                    self._close_reason = "T1_COMPLETE"
                    self._log_stage(
                        "T1_COMPLETE",
                        extra=f"order_id={leg.order_id} filled={leg.filled_qty:.0f} avg={leg.avg_fill_price or 0.0:.2f}",
                    )
                    self._running = False
                else:
                    self.pos.anchored_price = self._normalize_price(
                        self.pos.avg_open_price + self.pos.target_points
                    ) or (self.pos.avg_open_price + self.pos.target_points)
                    self._log_stage(
                        "T1_FILLED",
                        extra=f"order_id={leg.order_id} filled={leg.filled_qty:.0f} avg={leg.avg_fill_price or 0.0:.2f}",
                    )

        elif leg.kind == LegKind.SL:
            if status == OrderStatus.COMPLETE or self.pos.open_qty <= 0:
                self._close_reason = "SL_HIT"
                self._log_stage(
                    "SL_HIT",
                    extra=f"order_id={leg.order_id} filled={leg.filled_qty:.0f} avg={leg.avg_fill_price or 0.0:.2f}",
                )
                self._running = False
            elif status in TERMINAL_ORDER_STATUSES and self.pos.open_qty > 0:
                stop_price = self.pos.stop_price
                if stop_price is not None:
                    await self._place_or_modify_sl(stop_price)

    async def _sync_t1_order(self) -> None:
        """Places or updates the T1 partial-exit SELL order."""
        if self.pos.t1_leg.is_complete or self.pos.sl_leg.is_placed:
            return
        qty = self.pos.target_qty
        price = self.pos.target_price
        if qty <= 0 or price is None or self.pos.avg_open_price <= 0:
            return

        norm_price = float(self._normalize_price(price) or price)
        trigger = self._build_trigger_price(norm_price, LegKind.T1.side)

        if self.pos.t1_leg.is_active and self.pos.t1_leg.order_id:
            req = ModifyOrderRequest(
                order_id=self.pos.t1_leg.order_id,
                exchange=self.pos.exchange,
                symbol=self.pos.symbol,
                variety=self.config.variety,
                product_type=self.config.product_type,
                time_in_force=TimeInForce.DAY,
                quantity=qty,
                price=norm_price,
                trigger_price=trigger,
                order_type=OrderType.STOPLOSS_LIMIT,
            )
            await self.ctx.modify_order(req)
            self.pos.t1_leg.quantity = qty
            self.pos.t1_leg.price = norm_price
            self.pos.t1_leg.trigger_price = trigger
            self._log_stage(
                "T1_MODIFIED",
                extra=f"order_id={self.pos.t1_leg.order_id} qty={qty} trig={trigger} px={norm_price}",
            )
            return

        if not self.pos.t1_leg.is_placed:
            await self._place_leg_order(
                leg=self.pos.t1_leg,
                qty=qty,
                price=norm_price,
                trigger_price=trigger,
                order_type=OrderType.STOPLOSS_LIMIT,
            )
            self._log_stage(
                "T1_PLACED",
                extra=f"order_id={self.pos.t1_leg.order_id} qty={qty} trig={trigger} px={norm_price}",
            )

    async def _activate_stop_loss(self, stop_price: float, *, ltp: float | None = None) -> None:
        """Cancels any active T1 order and places/modifies SL for remaining open_qty."""
        if self.pos.t1_leg.is_active and self.pos.t1_leg.order_id:
            await self._cancel_leg_order(self.pos.t1_leg)
        if self.pos.open_qty > 0:
            await self._place_or_modify_sl(stop_price, ltp=ltp)

    async def _place_or_modify_sl(self, stop_price: float, *, ltp: float | None = None) -> None:
        """Places or modifies the SL SELL order for remaining open_qty."""
        qty = int(round(self.pos.open_qty))
        if qty <= 0:
            return
        norm_price = float(self._normalize_price(stop_price) or stop_price)
        trigger = self._build_trigger_price(norm_price, LegKind.SL.side)
        ltp_note = f" ltp={ltp:.2f}" if ltp is not None else ""

        if self.pos.sl_leg.is_active and self.pos.sl_leg.order_id:
            req = ModifyOrderRequest(
                order_id=self.pos.sl_leg.order_id,
                exchange=self.pos.exchange,
                symbol=self.pos.symbol,
                variety=self.config.variety,
                product_type=self.config.product_type,
                time_in_force=TimeInForce.DAY,
                quantity=qty,
                price=norm_price,
                trigger_price=trigger,
                order_type=OrderType.STOPLOSS_LIMIT,
            )
            await self.ctx.modify_order(req)
            self.pos.sl_leg.quantity = qty
            self.pos.sl_leg.price = norm_price
            self.pos.sl_leg.trigger_price = trigger
            self._log_stage(
                "SL_MODIFIED",
                extra=f"order_id={self.pos.sl_leg.order_id} qty={qty} trig={trigger} px={norm_price}{ltp_note}",
            )
            return

        if not self.pos.sl_leg.is_placed:
            await self._place_leg_order(
                leg=self.pos.sl_leg,
                qty=qty,
                price=norm_price,
                trigger_price=trigger,
                order_type=OrderType.STOPLOSS_LIMIT,
            )
            self._log_stage(
                "SL_PLACED",
                extra=f"order_id={self.pos.sl_leg.order_id} qty={qty} trig={trigger} px={norm_price}{ltp_note}",
            )

    async def _trail_anchor(self, ltp: float) -> None:
        """Advances anchored_price in target_points increments after T1 completes."""
        if self.pos.anchored_price is None or self.pos.target_points <= 0:
            return
        diff = ltp - self.pos.anchored_price
        if diff < self.pos.target_points:
            return
        steps = int(diff // self.pos.target_points)
        if steps > 0:
            prev_anchor = self.pos.anchored_price
            new_anchor = self.pos.anchored_price + (steps * self.pos.target_points)
            self.pos.anchored_price = float(self._normalize_price(new_anchor) or new_anchor)
            self._log_stage(
                "ANCHOR_TRAILED",
                extra=f"prev={prev_anchor:.2f} new={self.pos.anchored_price:.2f} ltp={ltp:.2f}",
            )

    async def _finalize(self, reason: str) -> None:
        """Cancels open orders, marks position closed, logs CLOSED, and notifies MirrorStrategy."""
        if self.pos.is_closed:
            return
        self.pos.close_reason = self.pos.close_reason or reason
        self.pos.closed_at = now()

        for leg in self.pos.all_legs():
            if leg.is_active and leg.order_id:
                with suppress(Exception):
                    await self._cancel_leg_order(leg)

        self._log_stage("CLOSED", extra=f"reason={self.pos.close_reason}")

        if callable(self._on_closed):
            with suppress(Exception):
                self._on_closed(self)

    def _can_open_reentry(self) -> bool:
        return (
            not self.pos.is_closed
            and int(self.config.reentry_qty or 0) > 0
            and self.pos.entry_leg.filled_qty > 0
            and not self.pos.reentry_leg.is_placed
            and not self.pos.t1_leg.is_complete
            and not self.pos.sl_leg.is_placed
        )

    def _can_trail_anchor(self) -> bool:
        return (
            not self.pos.is_closed
            and self.pos.t1_leg.is_complete
            and not self.pos.sl_leg.is_placed
            and self.pos.open_qty > 0
        )

    def _resolve_leg(self, order_id: str | None, group_id: str | None) -> MirrorLegState | None:
        for leg in self.pos.all_legs():
            if order_id and leg.order_id == order_id:
                return leg
        if group_id:
            for leg in self.pos.all_legs():
                if leg.group_id == group_id:
                    return leg
        return None

    async def _place_leg_order(
        self,
        *,
        leg: MirrorLegState,
        qty: int,
        price: float | None,
        trigger_price: float | None,
        order_type: OrderType,
    ) -> None:
        """Places a leg order via ctx.buy or ctx.sell with leg.group_id."""
        norm_price = self._normalize_price(price) if price is not None else None
        norm_trigger = self._normalize_price(trigger_price) if trigger_price is not None else None
        tag = f"{self.slot_id}:{leg.kind.value}:{uuid4().hex[:6]}"

        if leg.side == OrderSide.BUY:
            placed = await self.ctx.buy(
                exchange=self.pos.exchange,
                symbol=self.pos.symbol,
                quantity=int(qty),
                order_type=order_type,
                product_type=self.config.product_type,
                variety=self.config.variety,
                price=norm_price,
                trigger_price=norm_trigger,
                order_tag=tag,
                group_id=leg.group_id,
            )
        else:
            placed = await self.ctx.sell(
                exchange=self.pos.exchange,
                symbol=self.pos.symbol,
                quantity=int(qty),
                order_type=order_type,
                product_type=self.config.product_type,
                variety=self.config.variety,
                price=norm_price,
                trigger_price=norm_trigger,
                order_tag=tag,
                group_id=leg.group_id,
            )

        order_obj = getattr(placed, "order", placed)
        order_id = str(getattr(order_obj, "order_id", placed) or "")
        leg.order_id = order_id or leg.order_id
        leg.quantity = int(qty)
        leg.price = norm_price
        leg.trigger_price = norm_trigger
        if leg.status == OrderStatus.UNKNOWN:
            leg.status = OrderStatus.OPEN_PENDING

    async def _cancel_leg_order(self, leg: MirrorLegState) -> None:
        """Cancels an active order for a leg via ctx.cancel_order."""
        if not leg.order_id:
            return
        await self.ctx.cancel_order(leg.order_id, variety=self.config.variety)
        leg.status = OrderStatus.CANCELLED

    def _normalize_price(self, price: float | None) -> float | None:
        if price is None:
            return None
        try:
            tick = Decimal(str(self.config.tick_size or 0.0))
            if tick <= 0:
                return round(float(price), 2)
            raw = Decimal(str(price))
            snapped = (raw / tick).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * tick
            return float(snapped.quantize(Decimal("0.01")))
        except (InvalidOperation, TypeError, ValueError):
            return round(float(price), 2)

    def _build_trigger_price(self, price: float, side: OrderSide) -> float:
        gap = float(self.config.trigger_limit_gap or 0.0)
        raw = (price - gap) if side == OrderSide.BUY else (price + gap)
        return float(self._normalize_price(max(0.05, raw)) or max(0.05, raw))



class MirrorStrategy(BaseStrategy):
    """Wired v8 MirrorStrategy using BaseStrategy and StrategyContext."""

    def __init__(
        self,
        strategy_id: str,
        config: dict[str, Any] | None = None,
        *,
        paper: bool = True,
    ) -> None:
        super().__init__(strategy_id, config, paper=paper)
        raw_cfg = dict(config or {})
        valid_fields = {f.name for f in MirrorConfig.__dataclass_fields__.values()}
        self.cfg = MirrorConfig(**{k: v for k, v in raw_cfg.items() if k in valid_fields})
        self.signal_engine: MirrorSignalEngine | None = None
        self._actors: dict[str, MirrorPositionActor] = {}
        self._closed_positions: list[dict[str, Any]] = []
        self._seen_signals: set[str] = set()
        self._candle_reg_id: str | None = None
        self.total_realized_pnl: float = 0.0

    @property
    def _log(self) -> logging.Logger:
        return getattr(self.ctx, "log", logger) if self.ctx is not None else logger

    def _get_candle_streamer(self) -> Any | None:
        if self.ctx is None:
            return None
        for attr in ("candle_streamer", "_candles", "candles"):
            streamer = getattr(self.ctx, attr, None)
            if streamer is not None and hasattr(streamer, "register"):
                return streamer
        return None

    async def _register_candle_stream(self) -> None:
        if self._candle_reg_id is not None:
            return
        streamer = self._get_candle_streamer()
        if streamer is None:
            self._log.warning(
                "MIRROR_STRATEGY | id=%s event=CANDLE_STREAM_SKIP reason=NO_STREAMER",
                self.strategy_id,
            )
            return

        reg_id = streamer.register(
            self.cfg.candle_inst_exchange,
            self.cfg.candle_inst_name,
            int(self.cfg.candle_interval),
            name=f"mirror:{self.strategy_id}",
        )
        self._candle_reg_id = reg_id
        self._log.info(
            "MIRROR_STRATEGY | id=%s event=CANDLE_STREAM_REGISTERED reg_id=%s stream=%s:%s:%dm",
            self.strategy_id,
            reg_id,
            self.cfg.candle_inst_exchange,
            self.cfg.candle_inst_name,
            self.cfg.candle_interval,
        )

    async def _unregister_candle_stream(self) -> None:
        reg_id = self._candle_reg_id
        self._candle_reg_id = None
        if not reg_id:
            return
        streamer = self._get_candle_streamer()
        if streamer is not None and hasattr(streamer, "unregister"):
            with suppress(Exception):
                await streamer.unregister(reg_id)
            self._log.info(
                "MIRROR_STRATEGY | id=%s event=CANDLE_STREAM_UNREGISTERED reg_id=%s",
                self.strategy_id,
                reg_id,
            )

    async def on_start(self) -> None:
        """Validates config, initializes signal engine, and subscribes to ticks & candles."""
        assert self.ctx is not None
        self.cfg.validate()
        self.signal_engine = MirrorSignalEngine(self.cfg, self.ctx)
        await self._register_candle_stream()
        await self.ctx.subscribe_ticks(
            self.cfg.candle_inst_exchange,
            self.cfg.candle_inst_name,
            mode=self.cfg.tick_mode,
        )
        self._log.info(
            "MIRROR_STRATEGY | id=%s event=STARTED paper=%s underlier=%s:%s:%dm",
            self.strategy_id,
            self.paper,
            self.cfg.candle_inst_exchange,
            self.cfg.candle_inst_name,
            self.cfg.candle_interval,
        )

    async def on_stop(self) -> None:
        """Stops all slot actors, unregisters candle stream, and cleans up resources."""
        for actor in list(self._actors.values()):
            await actor.stop("STRATEGY_STOP")
        self._actors.clear()
        await self._unregister_candle_stream()
        if self.ctx is not None:
            await self.ctx.cleanup_resources()
        self._log.info(
            "MIRROR_STRATEGY | id=%s event=STOPPED realized_pnl=%.2f",
            self.strategy_id,
            self.total_realized_pnl,
        )

    async def on_candle(self, candles: list[Candle] | Candle) -> None:
        """Unwraps CandleStreamer's list[Candle], cleans up unfilled entries, and starts actors."""
        if self.ctx is None or self.signal_engine is None:
            return

        candle_list = candles if isinstance(candles, list) else [candles]
        candle = select_signal_candle(
            candle_list,
            int(self.cfg.candle_interval),
        )
        if candle is None:
            return

        self._log.info(
            "MIRROR_CANDLE | id=%s %s:%s ts=%s O=%.2f H=%.2f L=%.2f C=%.2f",
            self.strategy_id,
            candle.exchange,
            candle.symbol,
            candle.timestamp.isoformat(),
            candle.open,
            candle.high,
            candle.low,
            candle.close,
        )
        if not await self._cleanup_pending_entries():
            return

        signals = await self.signal_engine.evaluate_candle(candle)
        for sig in signals:
            slot = sig.option_type.upper()
            dedup = f"{sig.symbol}:{slot}:{sig.index_candle_ts.isoformat()}:{sig.trigger_price}"
            if slot in self._actors:
                self._log.info(
                    "MIRROR_SIGNAL_SKIP | id=%s slot=%s reason=SLOT_OCCUPIED sym=%s",
                    self.strategy_id,
                    slot,
                    sig.symbol,
                )
                continue
            if dedup in self._seen_signals:
                continue
            self._seen_signals.add(dedup)
            self._log.info(
                "MIRROR_SIGNAL | id=%s slot=%s sym=%s trig=%.2f limit=%.2f risk=%.2f",
                self.strategy_id,
                slot,
                sig.symbol,
                sig.trigger_price,
                sig.limit_price,
                sig.risk,
            )
            await self._spawn_actor(slot, sig)

    async def on_tick(self, tick: Tick) -> None:
        """Fans out ticks to active slot actors matching tick's symbol."""
        for actor in list(self._actors.values()):
            if actor.accepts_tick(tick):
                actor.enqueue_tick(tick)

    async def on_order_update(self, order: Order, meta: dict[str, Any]) -> None:
        """Routes order updates to the slot actor owning the order or group_id."""
        for actor in list(self._actors.values()):
            if actor.handles_order(order, meta):
                actor.enqueue_order_update(order, meta)

    def status(self) -> dict[str, Any]:
        """Returns active slot snapshots, closed count, and cumulative realized P&L."""
        active = {slot: actor.pos.to_dict() for slot, actor in self._actors.items()}
        open_realized = round(sum(float(a.pos.realized_pnl) for a in self._actors.values()), 2)
        return {
            "strategy_id": self.strategy_id,
            "paper": self.paper,
            "candle_reg_id": self._candle_reg_id,
            "active_slots": list(active.keys()),
            "positions": active,
            "closed_count": len(self._closed_positions),
            "realized_pnl": round(self.total_realized_pnl + open_realized, 2),
        }

    async def _cleanup_pending_entries(self) -> bool:
        for actor in list(self._actors.values()):
            if actor.needs_pending_entry_cleanup:
                if not await actor.request_entry_cleanup():
                    return False
        return True

    async def _spawn_actor(self, slot_id: str, signal: EntrySignal) -> None:
        assert self.ctx is not None
        await self.ctx.subscribe_ticks(signal.exchange, signal.symbol, mode=self.cfg.tick_mode)
        actor = MirrorPositionActor(
            slot_id=slot_id,
            signal=signal,
            config=self.cfg,
            ctx=self.ctx,
            strategy_id=self.strategy_id,
            on_closed=self._on_actor_closed,
        )
        self._actors[slot_id] = actor
        await actor.start()

    def _on_actor_closed(self, actor: MirrorPositionActor) -> None:
        current = self._actors.get(actor.slot_id)
        if current is actor:
            self._actors.pop(actor.slot_id, None)
        self.total_realized_pnl = round(self.total_realized_pnl + float(actor.pos.realized_pnl), 2)
        self._closed_positions.append(actor.pos.to_dict())