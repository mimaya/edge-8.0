from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from datetime import date
from enum import Enum
from typing import Any


"""
Order classes
"""

class OrderSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, Enum):
    MARKET = "MARKET"
    LIMIT = "LIMIT"
    STOPLOSS_LIMIT = "STOPLOSS_LIMIT"
    STOPLOSS_MARKET = "STOPLOSS_MARKET"


class ProductType(str, Enum):
    INTRADAY = "INTRADAY"
    DELIVERY = "DELIVERY"
    CARRYFORWARD = "CARRYFORWARD"
    MARGIN = "MARGIN"


class OrderVariety(str, Enum):
    NORMAL = "NORMAL"
    STOPLOSS = "STOPLOSS"
    ROBO = "ROBO"

class OrderStatus(str, Enum):
    UNKNOWN = "UNKNOWN"
    SUCCESS = "SUCCESS"
    OPEN = "OPEN"
    OPEN_PENDING = "OPEN PENDING"
    MODIFIED = "MODIFIED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"
    COMPLETE = "COMPLETE"
    TRIGGER_PENDING = "TRIGGER PENDING"


class TimeInForce(str, Enum):
    DAY = "DAY"
    IOC = "IOC"

@dataclass(slots=True)
class CreateOrderRequest:
    exchange: str
    symbol: str
    side: OrderSide
    quantity: int
    order_type: OrderType = OrderType.MARKET
    product_type: ProductType = ProductType.INTRADAY
    variety: OrderVariety = OrderVariety.NORMAL
    time_in_force: TimeInForce = TimeInForce.DAY
    price: float | None = None
    trigger_price: float | None = None
    order_tag: str | None = None
    paper: bool = False
    allow_lpp_retry: bool | None = None
    max_lpp_adjustment: float | None = None


@dataclass(slots=True)
class ModifyOrderRequest:
    order_id: str
    exchange: str
    symbol: str
    order_type: OrderType | None = None
    product_type: ProductType | None = None
    variety: OrderVariety = OrderVariety.NORMAL
    time_in_force: TimeInForce = TimeInForce.DAY
    quantity: int | None = None
    price: float | None = None
    trigger_price: float | None = None


@dataclass(slots=True)
class Order:
    order_id: str
    exchange: str
    symbol: str
    side: OrderSide | None
    quantity: int
    status: OrderStatus
    variety: OrderVariety | None = None
    order_type: OrderType | None = None
    product_type: ProductType | None = None
    lot_size: int = 1
    time_in_force: TimeInForce | None = None
    price: float | None = None
    trigger_price: float | None = None
    order_tag: str | None = None
    filled_qty: float = 0.0
    unfilled_qty: float = 0.0
    avg_fill_price: float | None = None
    rejection_reason: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    is_paper: bool = False

@dataclass(slots=True)
class OrderUpdate:
    order_id: str
    exchange: str
    symbol: str
    side: OrderSide | None
    status: OrderStatus
    lot_size: float = 1.0
    filled_qty: float = 0.0
    unfilled_qty: float = 0.0
    avg_fill_price: float | None = None
    order_tag: str | None = None
    timestamp: datetime | None = None
    metadata: dict[str, Any] | None = None


"""
Instrument classes
"""
@dataclass(slots=True)
class Instrument:
    exchange: str
    symbol: str
    token: str
    instrument_type: str = ""
    name: str = ""
    option_type: str | None = None
    expiry: date | None = None
    strike: float | None = None
    lot_size: int = 0
    tick_size: float = 0.05
    

@dataclass(slots=True)
class Candle:
    exchange: str
    symbol: str
    interval: int
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0


"""
Position classes
"""


@dataclass(slots=True)
class Position:
    strategy_id: str
    exchange: str
    symbol: str
    is_paper: bool = False
    product_type: ProductType = ProductType.INTRADAY
    net_qty: float = 0.0
    avg_price: float = 0.0
    buy_qty: float = 0.0
    buy_value: float = 0.0
    sell_qty: float = 0.0
    sell_value: float = 0.0
    realized_pnl: float = 0.0
    updated_at: datetime | None = None


@dataclass(slots=True)
class PositionValuation:
    position: Position
    ltp: float | None = None
    unrealized_pnl: float = 0.0
    total_pnl: float = 0.0
    

"""
Market tick classes
"""


class TickMode(str, Enum):
    LTP = "LTP"
    QUOTE = "QUOTE"
    SNAP_QUOTE = "SNAP_QUOTE"

    @property
    def ws_mode(self) -> int:
        return {
            TickMode.LTP: 1,
            TickMode.QUOTE: 2,
            TickMode.SNAP_QUOTE: 3,
        }[self]


@dataclass(slots=True)
class Tick:
    exchange: str
    symbol: str
    token: str
    ltp: float
    mode: str = "QUOTE"
    timestamp: datetime | None = None
    timestamp_ms: int = 0
    last_traded_qty: float = 0.0
    avg_traded_price: float = 0.0
    volume: float = 0.0
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    close: float = 0.0
    oi: float = 0.0
    bid_price: float = 0.0
    ask_price: float = 0.0