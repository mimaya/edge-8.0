from __future__ import annotations

import argparse
from collections.abc import Callable
from dataclasses import dataclass, field
import json
import subprocess
import sys
import threading
import time
from typing import Any
import uuid


def run_cli(cmd: list[str]) -> str:
    """Runs an `edge` CLI command and returns stripped stdout."""
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    stdout = (proc.stdout or "").strip()
    if proc.returncode != 0:
        stderr = (proc.stderr or "").strip()
        raise RuntimeError(f"CLI failed ({' '.join(cmd)}): {stderr or stdout}")
    return stdout


@dataclass
class TestContext:
    exchange: str
    symbol: str
    interval: int = 5
    buffer_size: int = 10
    instrument: dict[str, Any] = field(default_factory=dict)

    @property
    def tick_size(self) -> float:
        tick = float(self.instrument.get("tick_size") or 0.05)
        return tick if tick > 0 else 0.05


TestFn = Callable[[TestContext], None]
TEST_REGISTRY: dict[str, TestFn] = {}


def cli_test(name: str) -> Callable[[TestFn], TestFn]:
    """Decorator to register a modular CLI test by short name."""

    def decorator(fn: TestFn) -> TestFn:
        TEST_REGISTRY[name] = fn
        return fn

    return decorator


class CliBusTail:
    """Runs `edge bus tail` in a background thread and captures printed event lines."""

    def __init__(self, topic: str = "system", key: str | None = None) -> None:
        self.cmd = ["edge", "bus", "tail", "--topic", topic]
        if key:
            self.cmd.extend(["--key", key])
        self.lines: list[str] = []
        self._proc: subprocess.Popen[str] | None = None
        self._thread = threading.Thread(target=self._read_loop, daemon=True)

    def start(self) -> None:
        self._proc = subprocess.Popen(
            self.cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        self._thread.start()
        deadline = time.time() + 3.0
        while time.time() < deadline:
            if any("Connected" in line for line in self.lines):
                break
            time.sleep(0.05)

    def stop(self) -> None:
        if self._proc and self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                self._proc.kill()
        self._thread.join(timeout=1.0)

    def _read_loop(self) -> None:
        if not self._proc or not self._proc.stdout:
            return
        for raw_line in self._proc.stdout:
            line = raw_line.strip()
            if line:
                self.lines.append(line)


# ----------------------------------------------------------------------
# Registered Tests
# ----------------------------------------------------------------------


@cli_test("instrument")
def test_get_instrument(ctx: TestContext) -> None:
    """Verify instrument lookup via `edge instrument by-symbol`."""
    print(f"[instrument] Looking up {ctx.exchange}:{ctx.symbol} ...")

    out = run_cli([
        "edge", "instrument", "by-symbol",
        "-e", ctx.exchange,
        "-s", ctx.symbol,
        "-o", "json",
    ])
    data = json.loads(out)
    ctx.instrument = data
    print(
        f"  Result: token={data.get('token')} symbol={data.get('symbol')} "
        f"lot_size={data.get('lot_size')} tick={data.get('tick_size')}"
    )

    assert data.get("exchange") == ctx.exchange, f"Expected exchange {ctx.exchange}, got {data}"
    assert data.get("symbol") == ctx.symbol, f"Expected symbol {ctx.symbol}, got {data}"
    assert data.get("token"), f"Missing token in instrument response: {data}"
    print("[instrument] PASSED\n")


@cli_test("orders")
def test_order_management(ctx: TestContext) -> None:
    """Verify LTP, place, list, get, modify, and cancel via `edge orders`."""
    print(f"[orders] Fetching LTP for {ctx.exchange}:{ctx.symbol} ...")

    ltp_out = run_cli([
        "edge", "orders", "ltp",
        "-e", ctx.exchange,
        "-s", ctx.symbol,
        "-o", "json",
    ])
    ltp_data = json.loads(ltp_out)
    ltp = float(ltp_data["ltp"])
    assert ltp > 0, f"Invalid LTP returned: {ltp_data}"
    print(f"  LTP = {ltp:.2f}")

    step = ctx.tick_size
    safe_buy_price = round(round((ltp * 0.85) / step) * step, 2)
    modified_buy_price = round(safe_buy_price + step, 2)
    order_id: str | None = None

    try:
        print(f"  Placing safe LIMIT BUY x 1 @ {safe_buy_price:.2f} ...")
        place_out = run_cli([
            "edge", "orders", "place",
            "-e", ctx.exchange,
            "-s", ctx.symbol,
            "--side", "BUY",
            "-q", "1",
            "-t", "LIMIT",
            "-p", "DELIVERY",
            "--price", f"{safe_buy_price:.2f}",
            "--tag", "cli_test",
            "-o", "json",
        ])
        order_id = str(json.loads(place_out)["order_id"])
        assert order_id, f"Missing order_id in place response: {place_out}"
        print(f"  Placed order_id={order_id}")

        orders = json.loads(run_cli(["edge", "orders", "list", "-o", "json"]))
        assert any(o.get("order_id") == order_id for o in orders), f"Order {order_id} not in order book"
        print(f"  Verified {order_id} in order book (total orders={len(orders)})")

        get_items = json.loads(run_cli(["edge", "orders", "get", "--id", order_id, "-o", "json"]))
        order_detail = get_items[0] if isinstance(get_items, list) else get_items
        assert order_detail.get("order_id") == order_id
        print(f"  Fetched order status={order_detail.get('status')} price={order_detail.get('price')}")

        print(f"  Modifying {order_id} price -> {modified_buy_price:.2f} ...")
        mod_data = json.loads(run_cli([
            "edge", "orders", "modify",
            "--id", order_id,
            "-e", ctx.exchange,
            "-s", ctx.symbol,
            "-p", "DELIVERY",
            "--price", f"{modified_buy_price:.2f}",
            "-o", "json",
        ]))
        assert str(mod_data.get("order_id")) == order_id
        print(f"  Modified {order_id} successfully")

    finally:
        if order_id:
            print(f"  Cancelling {order_id} ...")
            cancel_data = json.loads(run_cli([
                "edge", "orders", "cancel",
                "--id", order_id,
                "-o", "json",
            ]))
            assert str(cancel_data.get("order_id")) == order_id
            print(f"  Cancelled {order_id} cleanly")

    print("[orders] PASSED\n")


@cli_test("bus")
def test_message_bus(ctx: TestContext) -> None:
    """Verify pub/sub delivery via `edge bus tail` and `edge bus publish`."""
    routing_key = f"{ctx.exchange}:{ctx.symbol}"
    probe_id = f"probe_{uuid.uuid4().hex[:8]}"
    print(f"[bus] Testing MsgBus pub/sub on topic=system key={routing_key} ...")

    tail = CliBusTail(topic="system", key=routing_key)
    tail.start()
    try:
        pub_data = json.loads(run_cli([
            "edge", "bus", "publish",
            "--topic", "system",
            "--key", routing_key,
            "--source", "test_with_cli",
            "--payload", json.dumps({"probe_id": probe_id, "status": "ok"}),
        ]))
        assert pub_data.get("status") == "PUBLISHED", f"Unexpected publish response: {pub_data}"
        print(f"  Published probe_id={probe_id}")

        deadline = time.time() + 3.0
        matched_line: str | None = None
        while time.time() < deadline:
            matched_line = next((line for line in tail.lines if probe_id in line), None)
            if matched_line:
                break
            time.sleep(0.05)

        assert matched_line is not None, f"Did not receive {probe_id} on `edge bus tail`. Lines: {tail.lines}"
        print(f"  Received via tail: {matched_line}")
    finally:
        tail.stop()

    print("[bus] PASSED\n")


@cli_test("candles")
def test_candle_streamer(ctx: TestContext) -> None:
    """Verify CandleStreamer register, ref-counting, MsgBus delivery, list, and unregister."""
    stream_key = f"{ctx.exchange}:{ctx.symbol}:{ctx.interval}"
    reg_ids: list[str] = []
    print(f"[candles] Testing CandleStreamer on {stream_key} (buffer={ctx.buffer_size}) ...")

    tail = CliBusTail(topic="candle", key=stream_key)
    tail.start()
    try:
        # 1. Register primary consumer with --poll-now
        reg_1 = json.loads(run_cli([
            "edge", "candles", "register",
            "-e", ctx.exchange,
            "-s", ctx.symbol,
            "-i", str(ctx.interval),
            "-b", str(ctx.buffer_size),
            "--poll-now",
            "-o", "json",
        ]))
        reg_id_1 = reg_1["reg_id"]
        reg_ids.append(reg_id_1)
        print(f"  Registered primary reg_id={reg_id_1}")

        # 2. Register second consumer on same stream to verify reference counting & buffer resize
        reg_2 = json.loads(run_cli([
            "edge", "candles", "register",
            "-e", ctx.exchange,
            "-s", ctx.symbol,
            "-i", str(ctx.interval),
            "-b", str(ctx.buffer_size + 5),
            "-o", "json",
        ]))
        reg_id_2 = reg_2["reg_id"]
        reg_ids.append(reg_id_2)
        print(f"  Attached secondary reg_id={reg_id_2}")

        # 3. Verify `edge candles list` reflects 2 shared subscribers
        active = [
            r for r in json.loads(run_cli(["edge", "candles", "list", "-o", "json"]))
            if r.get("stream_key") == stream_key
        ]
        assert len(active) == 2, f"Expected 2 registrations for {stream_key}, got {active}"
        assert active[0]["active_subscribers"] == 2
        print(
            f"  Verified shared stream: refs=2 buffered={active[0]['buffered_bars']} "
            f"last_ts={active[0]['last_published_ts']}"
        )

        # 4. Verify Topic.CANDLE delivery on `edge bus tail`
        deadline = time.time() + 3.0
        matched = False
        while time.time() < deadline:
            joined_output = " ".join(tail.lines)
            if "(candle_streamer)" in joined_output and ctx.symbol in joined_output:
                matched = True
                break
            time.sleep(0.05)

        assert matched, f"No candle event received on `edge bus tail`. Lines: {tail.lines}"
        print(f"  Received candle buffer on MsgBus ({len(tail.lines)} tail line(s))")
        
        # 5. Unregister primary -> stream must remain active with refs=1
        run_cli(["edge", "candles", "unregister", "--id", reg_id_1, "-o", "json"])
        reg_ids.remove(reg_id_1)

        rem_1 = [
            r for r in json.loads(run_cli(["edge", "candles", "list", "-o", "json"]))
            if r.get("stream_key") == stream_key
        ]
        assert len(rem_1) == 1 and rem_1[0]["reg_id"] == reg_id_2 and rem_1[0]["active_subscribers"] == 1
        print(f"  Unregistered {reg_id_1}; stream still active for {reg_id_2} (refs=1)")

        # 6. Unregister secondary -> stream must stop completely
        run_cli(["edge", "candles", "unregister", "--id", reg_id_2, "-o", "json"])
        reg_ids.remove(reg_id_2)

        rem_final = [
            r for r in json.loads(run_cli(["edge", "candles", "list", "-o", "json"]))
            if r.get("stream_key") == stream_key
        ]
        assert len(rem_final) == 0, f"Stream did not stop cleanly: {rem_final}"
        print(f"  Unregistered {reg_id_2}; stream stopped cleanly (refs=0)")

    finally:
        for leftover in list(reg_ids):
            try:
                run_cli(["edge", "candles", "unregister", "--id", leftover, "-o", "json"])
            except Exception:
                pass
        tail.stop()

    print("[candles] PASSED\n")


# ----------------------------------------------------------------------
# Generic CLI Runner
# ----------------------------------------------------------------------


def _parse_name_list(values: list[str] | None) -> list[str]:
    if not values:
        return []
    names: list[str] = []
    for item in values:
        for part in item.split(","):
            cleaned = part.strip().lower()
            if cleaned:
                names.append(cleaned)
    return names


def main() -> int:
    available = list(TEST_REGISTRY.keys())
    parser = argparse.ArgumentParser(description="Generic modular CLI test runner")
    parser.add_argument("-e", "--exchange", default="NSE", help="Exchange (default: NSE)")
    parser.add_argument("-s", "--symbol", default="RELIANCE-EQ", help="Symbol (default: RELIANCE-EQ)")
    parser.add_argument("-i", "--interval", type=int, default=5, help="Candle interval in minutes (default: 5)")
    parser.add_argument("-b", "--buffer", type=int, default=10, help="Candle buffer size (default: 10)")
    parser.add_argument(
        "--list",
        action="store_true",
        help="List all registered test names and exit",
    )
    parser.add_argument(
        "-t", "--test",
        action="append",
        help=f"Run specific test(s) only (repeatable or comma-separated). Available: {', '.join(available)}",
    )
    parser.add_argument(
        "--skip",
        action="append",
        help=f"Run all tests except skipped test(s) (repeatable or comma-separated). Available: {', '.join(available)}",
    )
    args = parser.parse_args()

    if args.list:
        print("Available tests:", ", ".join(available))
        return 0

    only_tests = _parse_name_list(args.test)
    skip_tests = set(_parse_name_list(args.skip))

    unknown = [name for name in (*only_tests, *skip_tests) if name not in TEST_REGISTRY]
    if unknown:
        print(f"ERROR: Unknown test name(s): {', '.join(unknown)}. Available: {', '.join(available)}")
        return 1

    selected = only_tests if only_tests else available
    to_run = [name for name in selected if name not in skip_tests]

    if not to_run:
        print("No tests selected to run.")
        return 0

    ctx = TestContext(
        exchange=args.exchange.strip().upper(),
        symbol=args.symbol.strip().upper(),
        interval=args.interval,
        buffer_size=args.buffer,
    )
    if "orders" in to_run and "instrument" not in to_run:
        ctx.instrument = json.loads(
            run_cli([
                "edge", "instrument", "by-symbol",
                "-e", ctx.exchange,
                "-s", ctx.symbol,
                "-o", "json",
            ])
        )

    print(f"Running tests: {', '.join(to_run)}\n")
    for name in to_run:
        TEST_REGISTRY[name](ctx)

    print(f"ALL {len(to_run)} SELECTED TEST(S) PASSED.")
    return 0


if __name__ == "__main__":
    sys.exit(main())