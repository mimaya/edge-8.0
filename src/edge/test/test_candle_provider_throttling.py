from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from edge.angel_broker.angel_broker_client import AngelBrokerClient
from edge.services.config_service import ConfigService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("test.throttling")


async def run_throttling_test() -> None:
    config_service = ConfigService()
    config_service.load()
    broker_config = config_service.get("angel_broker", {})

    # 2.0 req/s = 500ms target interval
    broker = AngelBrokerClient(
        **broker_config,
        max_rate_per_sec=2.0,
    )

    await broker.initialize()

    # 15 distinct, active Nifty liquid equities
    test_symbols = [
        "RELIANCE-EQ",
        "TCS-EQ",
        "INFY-EQ",
        "HDFCBANK-EQ",
        "ICICIBANK-EQ",
        "SBIN-EQ",
        "BHARTIARTL-EQ",
        "ITC-EQ",
        "KOTAKBANK-EQ",
        "LT-EQ",
        "AXISBANK-EQ",
        "HINDUNILVR-EQ",
        "BAJFINANCE-EQ",
        "MARUTI-EQ",
        "WIPRO-EQ",  # Replaced TATAMOTORS-EQ
    ]

    # Pre-flight check: verify all 15 symbols exist in memory
    for s in test_symbols:
        inst = broker.get_instrument_by_symbol("NSE", s)
        if not inst:
            raise ValueError(f"Pre-flight failed: Symbol NSE:{s} not found in master scrip dump.")

    ist_tz = ZoneInfo("Asia/Kolkata")
    start_dt = datetime(2026, 10, 1, 9, 15, tzinfo=ist_tz)
    end_dt = datetime(2026, 10, 1, 15, 30, tzinfo=ist_tz)

    dispatch_timestamps: list[tuple[str, float]] = []

    # Non-intrusive dispatch observer
    real_wait = broker._candle_provider.pacer.wait

    async def tracked_wait() -> float:
        t = await real_wait()
        dispatch_timestamps.append(("DISPATCH", t))
        return t

    broker._candle_provider.pacer.wait = tracked_wait

    async def fetch_task(idx: int, symbol: str) -> None:
        t0 = time.monotonic()
        candles = await broker.get_candles(
            exchange="NSE",
            symbol=symbol,
            interval=1,
            start=start_dt,
            end=end_dt,
        )
        logger.info(
            "[%02d] Finished %-12s | %3d candles | Waited: %.3fs",
            idx,
            symbol,
            len(candles),
            time.monotonic() - t0,
        )

    print("\n" + "=" * 68)
    print(f"FIRING {len(test_symbols)} CONCURRENT REQUESTS VIA asyncio.gather")
    print("=" * 68)

    t_start = time.monotonic()
    await asyncio.gather(*(fetch_task(i, s) for i, s in enumerate(test_symbols)))
    t_end = time.monotonic()

    print("\n" + "=" * 68)
    print("ACCURATE DISPATCH PACING ANALYSIS")
    print("=" * 68)

    dispatch_timestamps.sort(key=lambda r: r[1])
    target_gap = 1.0 / 2.0  # 0.500s
    all_passed = True

    for i in range(len(dispatch_timestamps) - 1):
        _, t1 = dispatch_timestamps[i]
        _, t2 = dispatch_timestamps[i + 1]
        gap = t2 - t1

        # 30ms scheduler tolerance buffer
        is_ok = gap >= (target_gap - 0.030)
        if not is_ok:
            all_passed = False

        status = "PASSED" if is_ok else "FAILED"
        print(f"Dispatch #{i+1:02d} -> #{i+2:02d}: {gap:.3f}s (Min: {target_gap:.3f}s) -> {status}")

    min_expected = (len(test_symbols) - 1) * target_gap
    print("-" * 68)
    print(f"Total Time : {t_end - t_start:.2f}s (Min expected: {min_expected:.2f}s)")
    print(f"Result     : {'ALL 15 DISPATCHES SAFELY PACED' if all_passed else 'FAILED'}")
    print("=" * 68 + "\n")

    await broker.close()


if __name__ == "__main__":
    asyncio.run(run_throttling_test())