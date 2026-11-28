from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import datetime
import logging
from typing import Any

from edge.core.interfaces import BrokerClient
from edge.core.models import Order, OrderSide, Position, PositionValuation, ProductType
from edge.core.msg_bus import Event, MsgBus, QueuePolicy, Subscription, Topic
from edge.core.utils import IST, now

logger = logging.getLogger("edge.position_manager")

PositionKey = tuple[str, bool, str, str]  # (strategy_id, is_paper, exchange, symbol)


class PositionManager:
    """
    Tracks net positions, weighted average entry prices, and realized/unrealized P&L
    from Topic.ORDER_UPDATE FILL events, keeping paper and live books strictly isolated.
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
        self._subscription: Subscription | None = None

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
    ) -> Position:
        """Applies a single fill execution to the isolated position book."""
        signed_delta = float(fill_qty) if side == OrderSide.BUY else -float(fill_qty)
        key: PositionKey = (strategy_id, is_paper, exchange.upper(), symbol.upper())
        ts = now(IST)

        async with self._lock:
            pos = self._positions.get(key)
            if pos is None:
                pos = Position(
                    strategy_id=strategy_id,
                    exchange=exchange.upper(),
                    symbol=symbol.upper(),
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
                # Opening a fresh position from flat
                pos.net_qty = new_qty
                pos.avg_price = fill_price if new_qty != 0.0 else 0.0
            elif (old_qty > 0 and signed_delta > 0) or (old_qty < 0 and signed_delta < 0):
                # Adding to an existing position in the same direction
                total_abs = abs(old_qty) + abs(signed_delta)
                pos.avg_price = ((abs(old_qty) * old_avg) + (abs(signed_delta) * fill_price)) / total_abs
                pos.net_qty = new_qty
            else:
                # Closing, partially closing, or reversing an existing position
                closed_qty = min(abs(old_qty), abs(signed_delta))
                direction = 1.0 if old_qty > 0 else -1.0
                pos.realized_pnl += (fill_price - old_avg) * closed_qty * direction

                if new_qty == 0.0:
                    pos.net_qty = 0.0
                    pos.avg_price = 0.0
                elif (old_qty > 0 and new_qty < 0) or (old_qty < 0 and new_qty > 0):
                    # Position flipped sides; remaining qty opens at fill_price
                    pos.net_qty = new_qty
                    pos.avg_price = fill_price
                else:
                    # Partial reduction; entry average price stays unchanged
                    pos.net_qty = new_qty

            pos.updated_at = ts

        logger.info(
            "Position updated | %s | %s | %s:%s | net_qty=%g avg=%.2f realized=%.2f",
            "PAPER" if is_paper else "LIVE",
            strategy_id,
            exchange,
            symbol,
            pos.net_qty,
            pos.avg_price,
            pos.realized_pnl,
        )
        return pos

    # ------------------------------------------------------------------
    # Broker Reconciliation
    # ------------------------------------------------------------------

    async def sync_live_positions(self) -> int:
        """
        Reconciles live broker positions from broker_client.get_positions().
        Imported positions not already tracked locally are recorded under strategy_id='broker'.
        """
        broker_positions = await self._broker.get_positions()
        synced = 0
        ts = now(IST)

        async with self._lock:
            for bp in broker_positions:
                # Check if any live strategy already tracks this exchange:symbol
                existing_live = [
                    p
                    for (strat, is_pap, ex, sym), p in self._positions.items()
                    if not is_pap and ex == bp.exchange and sym == bp.symbol and strat != "broker"
                ]
                if existing_live:
                    continue

                key: PositionKey = ("broker", False, bp.exchange, bp.symbol)
                bp.strategy_id = "broker"
                bp.is_paper = False
                bp.updated_at = ts
                self._positions[key] = bp
                synced += 1

        return synced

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