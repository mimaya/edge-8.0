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
    AMO = "AMO"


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
    order_type: OrderType
    product_type: ProductType
    variety: OrderVariety = OrderVariety.NORMAL
    time_in_force: TimeInForce = TimeInForce.DAY
    price: float | None = None
    trigger_price: float | None = None
    order_tag: str | None = None
    allow_lpp_retry: bool | None = None
    max_lpp_adjustment: float | None = None


@dataclass(slots=True)
class ModifyOrderRequest:
    order_id: str
    exchange: str
    symbol: str
    variety: OrderVariety
    product_type: ProductType
    time_in_force: TimeInForce = TimeInForce.DAY
    quantity: int | None = None
    price: float | None = None
    trigger_price: float | None = None
    order_type: OrderType | None = None
    allow_lpp_retry: bool | None = None
    max_lpp_adjustment: float | None = None


@dataclass(slots=True)
class Order:
    order_id: str
    exchange: str
    symbol: str
    side: OrderSide | None
    quantity: int
    status: OrderStatus
    variety: OrderVariety
    order_type: OrderType | None
    product_type: ProductType | None
    lot_size: int = 1
    time_in_force: TimeInForce = TimeInForce.DAY
    price: float | None = None
    trigger_price: float | None = None
    order_tag: str | None = None
    filled_qty: float = 0.0
    unfilled_qty: float = 0.0
    avg_fill_price: float | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None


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
