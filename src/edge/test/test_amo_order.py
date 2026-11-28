from __future__ import annotations

import asyncio
import logging

from edge.angel_broker.angel_broker_client import AngelBrokerClient
from edge.core.models import (
    CreateOrderRequest,
    ModifyOrderRequest,
    OrderSide,
    OrderType,
    OrderVariety,
    ProductType,
    TimeInForce,
)
from edge.services.config_service import ConfigService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("test.amo_order")


async def run_amo_test() -> None:
    config = ConfigService()
    config.load()
    broker = AngelBrokerClient(**config.get("angel_broker", {}))
    await broker.initialize()

    try:
        symbol = "IOC-EQ"
        ltp = await broker.get_ltp("NSE", symbol)
        logger.info("LTP for %s: ₹%.2f", symbol, ltp)

        # Place a NORMAL limit buy 10% below LTP (routed as AMO by Angel outside market hours)
        safe_price = round(ltp * 0.90, 2) if ltp > 0 else 100.0
        req = CreateOrderRequest(
            exchange="NSE",
            symbol=symbol,
            side=OrderSide.BUY,
            quantity=1,
            order_type=OrderType.LIMIT,
            product_type=ProductType.DELIVERY,
            variety=OrderVariety.NORMAL,
            price=safe_price,
            time_in_force=TimeInForce.DAY,
            order_tag="AMO:TEST:01",
        )

        order_id = await broker.place_order(req)
        logger.info("Order placed! Order ID: %s", order_id)

        await asyncio.sleep(1.0)

        order = await broker.get_order(order_id)
        if order:
            logger.info(
                "OrderBook entry -> ID=%s | Status=%s | Variety=%s | Price=₹%.2f",
                order.order_id,
                order.status.value,
                order.variety.value,
                order.price or 0.0,
            )

        # Test modifying price up by 1 tick (₹0.05)
        new_price = round(safe_price + 0.05, 2)
        mod_req = ModifyOrderRequest(
            order_id=order_id,
            exchange="NSE",
            symbol=symbol,
            variety=OrderVariety.NORMAL,
            product_type=ProductType.DELIVERY,
            quantity=1,
            price=new_price,
            order_type=OrderType.LIMIT,
        )
        await broker.modify_order(mod_req)
        logger.info("Order modified to ₹%.2f", new_price)

        await asyncio.sleep(1.0)

        cancelled_id = await broker.cancel_order(order_id, variety=OrderVariety.NORMAL)
        logger.info("Order cancelled! ID=%s", cancelled_id)

        await asyncio.sleep(1.0)
        final_order = await broker.get_order(order_id)
        if final_order:
            logger.info("Final OrderBook status: %s", final_order.status.value)

    finally:
        await broker.close()


if __name__ == "__main__":
    asyncio.run(run_amo_test())