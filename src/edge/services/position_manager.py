from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, field
from datetime import datetime
import logging
from typing import Any

from edge.core.interfaces import BrokerClient
from edge.core.models import Order, OrderSide, Position, PositionValuation, ProductType
from edge.core.msg_bus import Event, MsgBus, QueuePolicy, Subscription, Topic
from edge.core.utils import IST, now

logger = logging.getLogger("edge.position_manager")

PositionKey = tuple[str, bool, str, str]  # (strategy_id, is_paper, exchange, symbol)
GroupKey = tuple[str, bool, str]  # (strategy_id, is_paper, group_id)
InstrumentKey = tuple[str, str]  # (exchange, symbol)


@dataclass(slots=True)
class PositionDrift:
    kind: str
    exchange: str
    symbol: str
    local_qty: float
    broker_qty: float
    local_avg_price: float
    broker_avg_price: float
    detail: str


@dataclass
class OrderGroup:
    """Aggregates fills across one or more orders/legs belonging to a logical trade group."""

    strategy_id: str
    group_id: str
    is_paper: bool = False
    symbols: set[str] = field(default_factory=set)
    order_ids: set[str] = field(default_factory=set)
    buy_qty: float = 0.0
    buy_value: float = 0.0
    sell_qty: float = 0.0
    sell_value: float = 0.0
    net_qty: float = 0.0
    avg_price: float = 0.0
    realized_pnl: float = 0.0
    updated_at: datetime | None = None

    def apply_fill(
        self,
        *,
        order_id: str | None,
        exchange: str,
        symbol: str,
        side: OrderSide,
        fill_qty: float,
        fill_price: float,
        ts: datetime,
    ) -> None:
        qty = float(fill_qty)
        px = float(fill_price)
        signed_delta = qty if side == OrderSide.BUY else -qty

        self.symbols.add(f"{exchange.upper()}:{symbol.upper()}")
        if order_id:
            self.order_ids.add(order_id)

        if side == OrderSide.BUY:
            self.buy_qty += qty
            self.buy_value += qty * px
        else:
            self.sell_qty += qty
            self.sell_value += qty * px

        old_qty = self.net_qty
        old_avg = self.avg_price
        new_qty = old_qty + signed_delta

        if old_qty == 0.0:
            self.net_qty = new_qty
            self.avg_price = px if new_qty != 0.0 else 0.0
        elif (old_qty > 0 and signed_delta > 0) or (old_qty < 0 and signed_delta < 0):
            total_abs = abs(old_qty) + abs(signed_delta)
            self.avg_price = ((abs(old_qty) * old_avg) + (abs(signed_delta) * px)) / total_abs
            self.net_qty = new_qty
        else:
            closed_qty = min(abs(old_qty), abs(signed_delta))
            direction = 1.0 if old_qty > 0 else -1.0
            self.realized_pnl += (px - old_avg) * closed_qty * direction

            if new_qty == 0.0:
                self.net_qty = 0.0
                self.avg_price = 0.0
            elif (old_qty > 0 and new_qty < 0) or (old_qty < 0 and new_qty > 0):
                self.net_qty = new_qty
                self.avg_price = px
            else:
                self.net_qty = new_qty

        self.updated_at = ts

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy_id": self.strategy_id,
            "group_id": self.group_id,
            "is_paper": self.is_paper,
            "symbols": sorted(self.symbols),
            "order_ids": sorted(self.order_ids),
            "buy_qty": self.buy_qty,
            "buy_value": round(self.buy_value, 2),
            "sell_qty": self.sell_qty,
            "sell_value": round(self.sell_value, 2),
            "net_qty": self.net_qty,
            "avg_price": round(self.avg_price, 2),
            "realized_pnl": round(self.realized_pnl, 2),
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }


class PositionManager:
    """
    Tracks net positions, weighted average entry prices, and realized/unrealized P&L
    from Topic.ORDER_UPDATE FILL events, keeping paper and live books strictly isolated,
    while also maintaining optional per-group fill aggregates and broker reconciliation.
    """

    def __init__(
        self,
        broker_client: BrokerClient,
        msg_bus: MsgBus,
    ) -> None:
        self._broker = broker_client
        self._msg_bus = msg_bus
        self._lock = asyncio.Lock()
        self._positions: dict[PositionKey, Position] = {}
        self._groups: dict[GroupKey, OrderGroup] = {}
        self._subscription: Subscription | None = None
        self._last_report: dict[str, Any] = {
            "checked_at": None,
            "synced": 0,
            "drifts": [],
        }

    async def start(self) -> None:
        if self._subscription is not None:
            return
        self._subscription = self._msg_bus.subscribe(
            topic=Topic.ORDER_UPDATE,
            handler=self._on_order_update,
            queue_policy=QueuePolicy.FIFO,
            name="position_manager:fills",
        )
        logger.info("PositionManager started and subscribed to Topic.ORDER_UPDATE.")

    async def stop(self) -> None:
        if self._subscription is not None:
            await self._msg_bus.unsubscribe(self._subscription)
            self._subscription = None
            logger.info("PositionManager stopped.")

    # ------------------------------------------------------------------
    # Fill Event Consumer
    # ------------------------------------------------------------------

    async def _on_order_update(self, event: Event) -> None:
        meta = event.meta or {}
        if meta.get("event") != "FILL":
            return

        order: Order = event.payload
        fill_delta = float(meta.get("fill_delta", 0.0) or 0.0)
        fill_price = float(
            meta.get("fill_price")
            or order.avg_fill_price
            or order.price
            or 0.0
        )
        strategy_id = str(meta.get("strategy_id") or order.order_tag or "manual").strip() or "manual"
        group_id_raw = meta.get("group_id")
        group_id = str(group_id_raw).strip() if group_id_raw and str(group_id_raw).strip() else None
        is_paper = bool(meta.get("is_paper", order.is_paper))

        if fill_delta <= 0 or order.side is None:
            return

        await self.record_fill(
            strategy_id=strategy_id,
            is_paper=is_paper,
            exchange=order.exchange.upper(),
            symbol=order.symbol.upper(),
            side=order.side,
            fill_qty=fill_delta,
            fill_price=fill_price,
            product_type=order.product_type or ProductType.INTRADAY,
            group_id=group_id,
            order_id=order.order_id,
        )

    async def record_fill(
        self,
        *,
        strategy_id: str,
        is_paper: bool,
        exchange: str,
        symbol: str,
        side: OrderSide,
        fill_qty: float,
        fill_price: float,
        product_type: ProductType = ProductType.INTRADAY,
        group_id: str | None = None,
        order_id: str | None = None,
    ) -> Position:
        """Applies a single fill execution to the isolated position book and optional group ledger."""
        ex = exchange.upper()
        sym = symbol.upper()
        signed_delta = float(fill_qty) if side == OrderSide.BUY else -float(fill_qty)
        key: PositionKey = (strategy_id, is_paper, ex, sym)
        ts = now(IST)

        async with self._lock:
            pos = self._positions.get(key)
            if pos is None:
                pos = Position(
                    strategy_id=strategy_id,
                    exchange=ex,
                    symbol=sym,
                    is_paper=is_paper,
                    product_type=product_type,
                    updated_at=ts,
                )
                self._positions[key] = pos

            if side == OrderSide.BUY:
                pos.buy_qty += float(fill_qty)
                pos.buy_value += float(fill_qty) * fill_price
            else:
                pos.sell_qty += float(fill_qty)
                pos.sell_value += float(fill_qty) * fill_price

            old_qty = pos.net_qty
            old_avg = pos.avg_price
            new_qty = old_qty + signed_delta

            if old_qty == 0.0:
                pos.net_qty = new_qty
                pos.avg_price = fill_price if new_qty != 0.0 else 0.0
            elif (old_qty > 0 and signed_delta > 0) or (old_qty < 0 and signed_delta < 0):
                total_abs = abs(old_qty) + abs(signed_delta)
                pos.avg_price = ((abs(old_qty) * old_avg) + (abs(signed_delta) * fill_price)) / total_abs
                pos.net_qty = new_qty
            else:
                closed_qty = min(abs(old_qty), abs(signed_delta))
                direction = 1.0 if old_qty > 0 else -1.0
                pos.realized_pnl += (fill_price - old_avg) * closed_qty * direction

                if new_qty == 0.0:
                    pos.net_qty = 0.0
                    pos.avg_price = 0.0
                elif (old_qty > 0 and new_qty < 0) or (old_qty < 0 and new_qty > 0):
                    pos.net_qty = new_qty
                    pos.avg_price = fill_price
                else:
                    pos.net_qty = new_qty

            pos.updated_at = ts

            if group_id:
                gkey: GroupKey = (strategy_id, is_paper, group_id)
                grp = self._groups.get(gkey)
                if grp is None:
                    grp = OrderGroup(
                        strategy_id=strategy_id,
                        group_id=group_id,
                        is_paper=is_paper,
                    )
                    self._groups[gkey] = grp
                grp.apply_fill(
                    order_id=order_id,
                    exchange=ex,
                    symbol=sym,
                    side=side,
                    fill_qty=fill_qty,
                    fill_price=fill_price,
                    ts=ts,
                )

        logger.info(
            "Position updated | %s | %s | group=%s | %s:%s | net_qty=%g avg=%.2f realized=%.2f",
            "PAPER" if is_paper else "LIVE",
            strategy_id,
            group_id or "-",
            ex,
            sym,
            pos.net_qty,
            pos.avg_price,
            pos.realized_pnl,
        )
        return pos

    def get_order_group(
        self,
        *,
        strategy_id: str,
        group_id: str,
        is_paper: bool = False,
    ) -> OrderGroup | None:
        return self._groups.get((strategy_id, is_paper, group_id))

    def list_order_groups(
        self,
        *,
        strategy_id: str | None = None,
        is_paper: bool | None = None,
        include_flat: bool = True,
    ) -> list[dict[str, Any]]:
        groups = list(self._groups.values())
        if strategy_id is not None:
            groups = [g for g in groups if g.strategy_id == strategy_id]
        if is_paper is not None:
            groups = [g for g in groups if g.is_paper == is_paper]
        if not include_flat:
            groups = [g for g in groups if g.net_qty != 0.0]
        return [g.to_dict() for g in groups]

    # ------------------------------------------------------------------
    # Broker Reconciliation & Drift Detection
    # ------------------------------------------------------------------

    async def reconcile_with_broker(self) -> dict[str, Any]:
        raw_positions = await self._broker.get_positions()
        parsed_broker: dict[InstrumentKey, Position] = {}

        for item in raw_positions or []:
            pos = self._parse_broker_position(item)
            if pos is not None:
                parsed_broker[(pos.exchange, pos.symbol)] = pos

        synced = 0
        drifts: list[PositionDrift] = []
        ts = now(IST)

        async with self._lock:
            local_by_inst: dict[InstrumentKey, list[Position]] = {}
            for (strat, is_pap, ex, sym), p in self._positions.items():
                if not is_pap and strat != "broker":
                    local_by_inst.setdefault((ex, sym), []).append(p)

            for inst_key, bp in parsed_broker.items():
                ex, sym = inst_key
                owned_locals = local_by_inst.get(inst_key, [])
                broker_key: PositionKey = ("broker", False, ex, sym)
                existing_broker_entry = self._positions.get(broker_key)

                if owned_locals:
                    local_qty = sum(p.net_qty for p in owned_locals)
                    weighted_notional = sum(
                        abs(p.net_qty) * p.avg_price for p in owned_locals if p.net_qty != 0
                    )
                    abs_qty = sum(abs(p.net_qty) for p in owned_locals if p.net_qty != 0)
                    local_avg = (weighted_notional / abs_qty) if abs_qty > 0 else 0.0

                    if local_qty != bp.net_qty:
                        drifts.append(
                            PositionDrift(
                                kind="QTY_MISMATCH",
                                exchange=ex,
                                symbol=sym,
                                local_qty=local_qty,
                                broker_qty=bp.net_qty,
                                local_avg_price=round(local_avg, 2),
                                broker_avg_price=round(bp.avg_price, 2),
                                detail=f"Local net_qty={local_qty:g} vs broker net_qty={bp.net_qty:g}",
                            )
                        )
                    elif bp.net_qty != 0.0 and abs(local_avg - bp.avg_price) > 0.05:
                        drifts.append(
                            PositionDrift(
                                kind="AVG_PRICE_MISMATCH",
                                exchange=ex,
                                symbol=sym,
                                local_qty=local_qty,
                                broker_qty=bp.net_qty,
                                local_avg_price=round(local_avg, 2),
                                broker_avg_price=round(bp.avg_price, 2),
                                detail=f"Local avg={local_avg:.2f} vs broker avg={bp.avg_price:.2f}",
                            )
                        )
                    continue

                if bp.net_qty != 0.0 or existing_broker_entry is not None:
                    prev_qty = existing_broker_entry.net_qty if existing_broker_entry else 0.0
                    prev_avg = existing_broker_entry.avg_price if existing_broker_entry else 0.0

                    if existing_broker_entry is None and bp.net_qty != 0.0:
                        drifts.append(
                            PositionDrift(
                                kind="UNTRACKED_BROKER_POSITION",
                                exchange=ex,
                                symbol=sym,
                                local_qty=0.0,
                                broker_qty=bp.net_qty,
                                local_avg_price=0.0,
                                broker_avg_price=round(bp.avg_price, 2),
                                detail=f"Imported untracked broker position net_qty={bp.net_qty:g}",
                            )
                        )
                    elif existing_broker_entry is not None and (
                        prev_qty != bp.net_qty or abs(prev_avg - bp.avg_price) > 0.05
                    ):
                        drifts.append(
                            PositionDrift(
                                kind="BROKER_POSITION_CHANGED",
                                exchange=ex,
                                symbol=sym,
                                local_qty=prev_qty,
                                broker_qty=bp.net_qty,
                                local_avg_price=round(prev_avg, 2),
                                broker_avg_price=round(bp.avg_price, 2),
                                detail=f"Broker position updated {prev_qty:g}@{prev_avg:.2f} -> {bp.net_qty:g}@{bp.avg_price:.2f}",
                            )
                        )

                    bp.strategy_id = "broker"
                    bp.is_paper = False
                    bp.updated_at = ts
                    self._positions[broker_key] = bp
                    synced += 1

            for (strat, is_pap, ex, sym), p in self._positions.items():
                if is_pap or strat == "broker" or p.net_qty == 0.0:
                    continue
                bp = parsed_broker.get((ex, sym))
                broker_qty = bp.net_qty if bp is not None else 0.0
                if broker_qty == 0.0:
                    drifts.append(
                        PositionDrift(
                            kind="FLAT_ON_BROKER",
                            exchange=ex,
                            symbol=sym,
                            local_qty=p.net_qty,
                            broker_qty=0.0,
                            local_avg_price=round(p.avg_price, 2),
                            broker_avg_price=0.0,
                            detail=f"Strategy '{strat}' shows net_qty={p.net_qty:g} locally, but broker is flat",
                        )
                    )

        for d in drifts:
            logger.warning(
                "Position drift [%s] %s:%s | %s",
                d.kind,
                d.exchange,
                d.symbol,
                d.detail,
            )

        report = {
            "checked_at": ts.isoformat(),
            "synced": synced,
            "drift_count": len(drifts),
            "drifts": [asdict(d) for d in drifts],
        }
        self._last_report = report
        return report

    async def sync_live_positions(self) -> int:
        report = await self.reconcile_with_broker()
        return int(report["synced"])

    def last_reconciliation_report(self) -> dict[str, Any]:
        return dict(self._last_report)

    @staticmethod
    def _parse_broker_position(item: Any) -> Position | None:
        if isinstance(item, Position):
            return Position(
                strategy_id="broker",
                exchange=item.exchange.strip().upper(),
                symbol=item.symbol.strip().upper(),
                is_paper=False,
                product_type=item.product_type or ProductType.INTRADAY,
                net_qty=float(item.net_qty or 0.0),
                avg_price=float(item.avg_price or 0.0),
                buy_qty=float(item.buy_qty or 0.0),
                buy_value=float(item.buy_value or 0.0),
                sell_qty=float(item.sell_qty or 0.0),
                sell_value=float(item.sell_value or 0.0),
                realized_pnl=float(item.realized_pnl or 0.0),
                updated_at=item.updated_at or now(IST),
            )

        if not isinstance(item, dict):
            return None

        exchange = str(item.get("exchange") or item.get("exch_seg") or "").strip().upper()
        symbol = str(item.get("tradingsymbol") or item.get("symbol") or "").strip().upper()
        if not exchange or not symbol:
            return None

        net_qty = PositionManager._to_float(item.get("netqty") or item.get("net_qty"))
        buy_qty = PositionManager._to_float(item.get("buyqty") or item.get("buy_qty"))
        sell_qty = PositionManager._to_float(item.get("sellqty") or item.get("sell_qty"))
        buy_value = PositionManager._to_float(item.get("buyamount") or item.get("buy_value"))
        sell_value = PositionManager._to_float(item.get("sellamount") or item.get("sell_value"))

        avg_price = PositionManager._to_float(
            item.get("avgnetprice")
            or item.get("netprice")
            or item.get("buyavgprice")
            or item.get("buyavg")
        )
        if avg_price == 0.0 and net_qty > 0 and buy_qty > 0:
            avg_price = PositionManager._to_float(item.get("buyavgprice") or item.get("buyavg"))
        elif avg_price == 0.0 and net_qty < 0 and sell_qty > 0:
            avg_price = PositionManager._to_float(item.get("sellavgprice") or item.get("sellavg"))

        realized_pnl = PositionManager._to_float(
            item.get("realised") or item.get("realisedpnl") or item.get("realized_pnl")
        )

        raw_prod = str(item.get("producttype") or item.get("product_type") or "INTRADAY").strip().upper()
        try:
            product_type = ProductType(raw_prod)
        except ValueError:
            product_type = ProductType.INTRADAY

        return Position(
            strategy_id="broker",
            exchange=exchange,
            symbol=symbol,
            is_paper=False,
            product_type=product_type,
            net_qty=net_qty,
            avg_price=avg_price,
            buy_qty=buy_qty,
            buy_value=buy_value,
            sell_qty=sell_qty,
            sell_value=sell_value,
            realized_pnl=realized_pnl,
            updated_at=now(IST),
        )

    @staticmethod
    def _to_float(value: Any) -> float:
        if value in (None, ""):
            return 0.0
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0

    # ------------------------------------------------------------------
    # Queries & Mark-to-Market Valuation
    # ------------------------------------------------------------------

    def list_positions(
        self,
        *,
        strategy_id: str | None = None,
        is_paper: bool | None = None,
        include_flat: bool = False,
    ) -> list[Position]:
        results = list(self._positions.values())
        if strategy_id is not None:
            results = [p for p in results if p.strategy_id == strategy_id]
        if is_paper is not None:
            results = [p for p in results if p.is_paper == is_paper]
        if not include_flat:
            results = [p for p in results if p.net_qty != 0.0]
        return results

    async def valuate_positions(
        self,
        *,
        strategy_id: str | None = None,
        is_paper: bool | None = None,
        include_flat: bool = False,
        fetch_ltp: bool = True,
    ) -> list[dict[str, Any]]:
        positions = self.list_positions(
            strategy_id=strategy_id,
            is_paper=is_paper,
            include_flat=include_flat,
        )
        if not positions:
            return []

        ltp_cache: dict[tuple[str, str], float] = {}
        if fetch_ltp:
            unique_symbols = {(p.exchange, p.symbol) for p in positions if p.net_qty != 0.0}
            for ex, sym in unique_symbols:
                try:
                    ltp_cache[(ex, sym)] = await self._broker.get_ltp(ex, sym)
                except Exception as exc:
                    logger.warning("Failed to fetch LTP for %s:%s during valuation: %s", ex, sym, exc)

        rows: list[dict[str, Any]] = []
        for pos in positions:
            ltp = ltp_cache.get((pos.exchange, pos.symbol))
            if pos.net_qty != 0.0 and ltp is not None and ltp > 0:
                unrealized = (ltp - pos.avg_price) * pos.net_qty
            else:
                unrealized = 0.0

            val = PositionValuation(
                position=pos,
                ltp=ltp,
                unrealized_pnl=round(unrealized, 2),
                total_pnl=round(pos.realized_pnl + unrealized, 2),
            )
            rows.append(self._serialize_valuation(val))

        return rows

    @staticmethod
    def _serialize_valuation(val: PositionValuation) -> dict[str, Any]:
        pos_dict = asdict(val.position)
        for k, v in list(pos_dict.items()):
            if hasattr(v, "value"):
                pos_dict[k] = v.value
            elif isinstance(v, datetime):
                pos_dict[k] = v.isoformat()
        pos_dict["realized_pnl"] = round(val.position.realized_pnl, 2)
        pos_dict["avg_price"] = round(val.position.avg_price, 2)
        return {
            "position": pos_dict,
            "ltp": val.ltp,
            "unrealized_pnl": val.unrealized_pnl,
            "total_pnl": val.total_pnl,
        }