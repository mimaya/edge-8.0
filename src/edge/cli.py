from __future__ import annotations

import json
import os
from typing import Annotated

import httpx
import typer
import uvicorn

from edge.core.models import (
    OrderSide,
    OrderType,
    OrderVariety,
    ProductType,
    TickMode,
    TimeInForce,
)

DEFAULT_API_URL = os.getenv("EDGE_API_URL", "http://127.0.0.1:8787")

app = typer.Typer(
    name="edge",
    help="Edge algorithmic trading engine CLI.",
    no_args_is_help=True,
)
server_app = typer.Typer(help="Start and inspect the Edge FastAPI server.", no_args_is_help=True)
instrument_app = typer.Typer(help="Lookup and search broker instruments.", no_args_is_help=True)
order_app = typer.Typer(help="Place, modify, cancel, and stream orders.", no_args_is_help=True)
position_app = typer.Typer(help="Inspect net positions and realized/unrealized P&L.", no_args_is_help=True)
tick_app = typer.Typer(help="Subscribe, inspect, publish, and stream market ticks.", no_args_is_help=True)
candle_app = typer.Typer(help="Fetch, subscribe, and stream live candles.", no_args_is_help=True)
strategy_app = typer.Typer(help="Register, start, pause, and stop trading strategies.", no_args_is_help=True)

app.add_typer(server_app, name="server")
app.add_typer(instrument_app, name="instrument")
app.add_typer(order_app, name="order")
app.add_typer(position_app, name="position")
app.add_typer(tick_app, name="tick")
app.add_typer(candle_app, name="candle")
app.add_typer(strategy_app, name="strategy")


def _client(base_url: str) -> httpx.Client:
    return httpx.Client(base_url=base_url.rstrip("/"), timeout=20.0)


def _handle_response(resp: httpx.Response) -> dict | list:
    if resp.is_error:
        try:
            detail = resp.json().get("detail", resp.text)
        except Exception:
            detail = resp.text
        typer.secho(f"HTTP {resp.status_code}: {detail}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1)
    return resp.json()


def _format_order_line(item: dict) -> str:
    order = item.get("order", item)
    mode = "PAPER" if item.get("is_paper") or order.get("is_paper") else "LIVE"
    side = order.get("side") or "-"
    qty = order.get("quantity", 0)
    filled = order.get("filled_qty", 0)
    avg = order.get("avg_fill_price")
    price_str = f"@{avg:.2f}" if avg else (f"@{order['price']:.2f}" if order.get("price") else "@MKT")
    group_str = f" | grp={item['group_id']}" if item.get("group_id") else ""
    return (
        f"{item.get('order_id', order.get('order_id'))} | "
        f"{mode} | "
        f"{item.get('strategy_id', '-')}{group_str} | "
        f"{order.get('exchange')}:{order.get('symbol')} | "
        f"{side} {int(filled)}/{qty} {price_str} | "
        f"{order.get('status')}"
    )


def _format_position_line(item: dict) -> str:
    pos = item.get("position", item)
    mode = "PAPER" if pos.get("is_paper") else "LIVE"
    net_qty = pos.get("net_qty", 0.0)
    side_tag = "LONG" if net_qty > 0 else ("SHORT" if net_qty < 0 else "FLAT")
    ltp = item.get("ltp")
    ltp_str = f"{ltp:.2f}" if ltp is not None else "-"
    return (
        f"{mode} | "
        f"{pos.get('strategy_id', '-')} | "
        f"{pos.get('exchange')}:{pos.get('symbol')} | "
        f"{side_tag} {int(net_qty)} @{pos.get('avg_price', 0.0):.2f} | "
        f"LTP={ltp_str} | "
        f"R.PnL={pos.get('realized_pnl', 0.0):+.2f} | "
        f"U.PnL={item.get('unrealized_pnl', 0.0):+.2f} | "
        f"Net={item.get('total_pnl', 0.0):+.2f}"
    )


# ----------------------------------------------------------------------
# Server Commands
# ----------------------------------------------------------------------


@server_app.command("start")
def server_start(
    host: Annotated[str, typer.Option("--host", help="Bind host")] = "127.0.0.1",
    port: Annotated[int, typer.Option("--port", help="Bind port")] = 8787,
    log_level: Annotated[str, typer.Option("--log-level", help="Uvicorn log level")] = "info",
) -> None:
    """Start the Edge FastAPI server."""
    uvicorn.run("edge.api_server:app", host=host, port=port, log_level=log_level)


@server_app.command("health")
def server_health(
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Check server and WebSocket order-stream health."""
    with _client(url) as client:
        data = _handle_response(client.get("/health"))
    typer.echo(json.dumps(data, indent=2))


# ----------------------------------------------------------------------
# Instrument Commands
# ----------------------------------------------------------------------


@instrument_app.command("lookup")
def instrument_lookup(
    exchange: Annotated[str, typer.Argument(help="Exchange (NSE, NFO, BSE, MCX)")],
    symbol: Annotated[str, typer.Argument(help="Trading symbol (e.g. RELIANCE-EQ)")],
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Fetch exact instrument metadata by exchange and symbol."""
    with _client(url) as client:
        data = _handle_response(
            client.get("/instruments/lookup", params={"exchange": exchange, "symbol": symbol})
        )
    typer.echo(json.dumps(data, indent=2))


@instrument_app.command("search")
def instrument_search(
    exchange: Annotated[str, typer.Argument(help="Exchange (NSE, NFO, BSE, MCX)")],
    query: Annotated[str, typer.Argument(help="Substring query")],
    limit: Annotated[int, typer.Option("--limit", "-n")] = 20,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Search instruments matching a query string."""
    with _client(url) as client:
        rows = _handle_response(
            client.get(
                "/instruments/search",
                params={"exchange": exchange, "q": query, "limit": limit},
            )
        )
    for row in rows:
        typer.echo(
            f"{row['exchange']}:{row['symbol']} | token={row['token']} | lot={row['lot_size']} | tick={row['tick_size']}"
        )


@instrument_app.command("ltp")
def instrument_ltp(
    exchange: Annotated[str, typer.Argument(help="Exchange")],
    symbol: Annotated[str, typer.Argument(help="Trading symbol")],
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Fetch last traded price (LTP) for a symbol."""
    with _client(url) as client:
        data = _handle_response(
            client.get("/ltp", params={"exchange": exchange, "symbol": symbol})
        )
    typer.echo(f"{data['exchange']}:{data['symbol']} | LTP={data['ltp']}")


# ----------------------------------------------------------------------
# Order Commands
# ----------------------------------------------------------------------


@order_app.command("place")
def order_place(
    exchange: Annotated[str, typer.Argument(help="Exchange (NSE, NFO, MCX)")],
    symbol: Annotated[str, typer.Argument(help="Trading symbol (e.g. RELIANCE-EQ)")],
    side: Annotated[OrderSide, typer.Argument(help="BUY or SELL")],
    quantity: Annotated[int, typer.Argument(help="Exact quantity in shares/units")],
    order_type: Annotated[OrderType, typer.Option("--type", "-t")] = OrderType.MARKET,
    product_type: Annotated[ProductType, typer.Option("--product", "-p")] = ProductType.INTRADAY,
    variety: Annotated[OrderVariety, typer.Option("--variety")] = OrderVariety.NORMAL,
    tif: Annotated[TimeInForce, typer.Option("--tif")] = TimeInForce.DAY,
    price: Annotated[float | None, typer.Option("--price")] = None,
    trigger_price: Annotated[float | None, typer.Option("--trigger")] = None,
    strategy_id: Annotated[str, typer.Option("--strategy")] = "manual",
    group_id: Annotated[str | None, typer.Option("--group")] = None,
    tag: Annotated[str | None, typer.Option("--tag")] = None,
    paper: Annotated[bool, typer.Option("--paper", help="Execute as simulated paper order")] = False,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Place a live or --paper order via OrderManager."""
    payload = {
        "exchange": exchange.upper(),
        "symbol": symbol.upper(),
        "side": side.value,
        "quantity": quantity,
        "order_type": order_type.value,
        "product_type": product_type.value,
        "variety": variety.value,
        "time_in_force": tif.value,
        "price": price,
        "trigger_price": trigger_price,
        "strategy_id": strategy_id,
        "group_id": group_id,
        "order_tag": tag,
        "paper": paper,
    }
    with _client(url) as client:
        data = _handle_response(client.post("/orders", json=payload))
    typer.echo(_format_order_line(data))


@order_app.command("modify")
def order_modify(
    order_id: Annotated[str, typer.Argument(help="Order ID to modify")],
    exchange: Annotated[str, typer.Option("--exchange", "-e")] = ...,
    symbol: Annotated[str, typer.Option("--symbol", "-s")] = ...,
    quantity: Annotated[int | None, typer.Option("--qty", "-q")] = None,
    price: Annotated[float | None, typer.Option("--price")] = None,
    trigger_price: Annotated[float | None, typer.Option("--trigger")] = None,
    order_type: Annotated[OrderType | None, typer.Option("--type", "-t")] = None,
    variety: Annotated[OrderVariety, typer.Option("--variety")] = OrderVariety.NORMAL,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Modify an open live or paper order."""
    payload = {
        "exchange": exchange.upper(),
        "symbol": symbol.upper(),
        "quantity": quantity,
        "price": price,
        "trigger_price": trigger_price,
        "order_type": order_type.value if order_type else None,
        "variety": variety.value,
    }
    with _client(url) as client:
        data = _handle_response(client.put(f"/orders/{order_id}", json=payload))
    typer.echo(_format_order_line(data))


@order_app.command("cancel")
def order_cancel(
    order_id: Annotated[str, typer.Argument(help="Order ID to cancel")],
    variety: Annotated[OrderVariety, typer.Option("--variety")] = OrderVariety.NORMAL,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Cancel an active live or paper order."""
    with _client(url) as client:
        data = _handle_response(
            client.delete(f"/orders/{order_id}", params={"variety": variety.value})
        )
    typer.echo(_format_order_line(data))


@order_app.command("list")
def order_list(
    strategy_id: Annotated[str | None, typer.Option("--strategy")] = None,
    group_id: Annotated[str | None, typer.Option("--group")] = None,
    active_only: Annotated[bool, typer.Option("--active")] = False,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """List tracked orders in OrderManager."""
    params: dict[str, str | bool] = {"active_only": active_only}
    if strategy_id:
        params["strategy_id"] = strategy_id
    if group_id:
        params["group_id"] = group_id
    with _client(url) as client:
        rows = _handle_response(client.get("/orders", params=params))
    if not rows:
        typer.echo("No orders found.")
        return
    for item in rows:
        typer.echo(_format_order_line(item))


@order_app.command("get")
def order_get(
    order_id: Annotated[str, typer.Argument(help="Order ID")],
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Show full JSON details for a single tracked order."""
    with _client(url) as client:
        data = _handle_response(client.get(f"/orders/{order_id}"))
    typer.echo(json.dumps(data, indent=2))


@order_app.command("sync")
def order_sync(
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Force an immediate order-book reconciliation against the broker."""
    with _client(url) as client:
        data = _handle_response(client.post("/orders/reconcile"))
    typer.echo(
        f"Reconciled | updated={data['updated']} | stream_connected={data['stream_connected']}"
    )


@order_app.command("watch")
def order_watch(
    strategy_id: Annotated[str | None, typer.Option("--strategy")] = None,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Stream real-time order updates from the server over chunked HTTP."""
    params = {"strategy_id": strategy_id} if strategy_id else {}
    with httpx.Client(base_url=url.rstrip("/"), timeout=None) as client:
        with client.stream("GET", "/orders/stream", params=params) as resp:
            if resp.is_error:
                typer.secho(f"HTTP {resp.status_code}", fg=typer.colors.RED, err=True)
                raise typer.Exit(code=1)
            for line in resp.iter_lines():
                if not line:
                    continue
                payload = json.loads(line)
                if "heartbeat" in payload:
                    continue
                meta = payload.get("meta", {})
                order = payload.get("order", {})
                typer.echo(
                    f"[{meta.get('event')}] {order.get('order_id')} | "
                    f"{'PAPER' if order.get('is_paper') else 'LIVE'} | "
                    f"{order.get('exchange')}:{order.get('symbol')} | "
                    f"{order.get('side')} {int(order.get('filled_qty', 0))}/{order.get('quantity')} | "
                    f"status={order.get('status')} | src={meta.get('update_source', 'local')}"
                )


# ----------------------------------------------------------------------
# Position Commands
# ----------------------------------------------------------------------


@position_app.command("list")
def position_list(
    strategy_id: Annotated[str | None, typer.Option("--strategy")] = None,
    paper: Annotated[bool, typer.Option("--paper", help="Show only paper positions")] = False,
    live: Annotated[bool, typer.Option("--live", help="Show only live positions")] = False,
    include_flat: Annotated[bool, typer.Option("--all", help="Include closed/flat positions")] = False,
    no_ltp: Annotated[bool, typer.Option("--no-ltp", help="Skip live LTP valuation")] = False,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """List open or closed positions with realized and unrealized P&L."""
    params: dict[str, str | bool] = {
        "include_flat": include_flat,
        "with_ltp": not no_ltp,
    }
    if strategy_id:
        params["strategy_id"] = strategy_id
    if paper and not live:
        params["paper"] = True
    elif live and not paper:
        params["paper"] = False

    with _client(url) as client:
        rows = _handle_response(client.get("/positions", params=params))
    if not rows:
        typer.echo("No positions found.")
        return
    for item in rows:
        typer.echo(_format_position_line(item))


@position_app.command("sync")
def position_sync(
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Sync live positions from the broker position book."""
    with _client(url) as client:
        data = _handle_response(client.post("/positions/sync"))
    typer.echo(f"Synced live positions | imported={data['synced']}")


@position_app.command("groups")
def position_groups(
    strategy_id: Annotated[str | None, typer.Option("--strategy")] = None,
    paper: Annotated[bool, typer.Option("--paper", help="Show only paper groups")] = False,
    live: Annotated[bool, typer.Option("--live", help="Show only live groups")] = False,
    include_flat: Annotated[bool, typer.Option("--all", help="Include closed/flat groups")] = True,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """List OrderGroup fill aggregates across multi-leg trade groups."""
    params: dict[str, str | bool] = {"include_flat": include_flat}
    if strategy_id:
        params["strategy_id"] = strategy_id
    if paper and not live:
        params["paper"] = True
    elif live and not paper:
        params["paper"] = False

    with _client(url) as client:
        rows = _handle_response(client.get("/positions/groups", params=params))
    if not rows:
        typer.echo("No order groups found.")
        return
    for g in rows:
        mode = "PAPER" if g.get("is_paper") else "LIVE"
        symbols = ",".join(g.get("symbols", [])) or "-"
        typer.echo(
            f"{mode} | {g.get('strategy_id')} | grp={g.get('group_id')} | {symbols} | "
            f"net={int(g.get('net_qty', 0))} @{g.get('avg_price', 0.0):.2f} | "
            f"R.PnL={g.get('realized_pnl', 0.0):+.2f} | orders={len(g.get('order_ids', []))}"
        )


# ----------------------------------------------------------------------
# Tick Commands
# ----------------------------------------------------------------------


@tick_app.command("subscribe")
def tick_subscribe(
    exchange: Annotated[str, typer.Argument(help="Exchange (NSE, NFO, BSE, MCX)")],
    symbol: Annotated[str, typer.Argument(help="Trading symbol (e.g. 'Nifty 50', RELIANCE-EQ)")],
    mode: Annotated[TickMode, typer.Option("--mode", "-m")] = TickMode.QUOTE,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Subscribe an instrument on the live tick WebSocket."""
    payload = {
        "exchange": exchange.upper(),
        "symbol": symbol,
        "mode": mode.value,
    }
    with _client(url) as client:
        data = _handle_response(client.post("/ticks/subscribe", json=payload))
    typer.echo(
        f"Subscribed | {data['exchange']}:{data['symbol']} | mode={data['mode']} | "
        f"refs={data['ref_count']} | connected={data['stream_connected']}"
    )


@tick_app.command("unsubscribe")
def tick_unsubscribe(
    exchange: Annotated[str, typer.Argument(help="Exchange")],
    symbol: Annotated[str, typer.Argument(help="Trading symbol")],
    force: Annotated[bool, typer.Option("--force", help="Drop all references immediately")] = False,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Unsubscribe an instrument from the live tick WebSocket."""
    with _client(url) as client:
        data = _handle_response(
            client.post(
                "/ticks/unsubscribe",
                params={"exchange": exchange, "symbol": symbol, "force": force},
            )
        )
    typer.echo(f"Unsubscribed | {data['exchange']}:{data['symbol']} | refs={data['ref_count']}")


@tick_app.command("publish")
def tick_publish(
    exchange: Annotated[str, typer.Argument(help="Exchange (NSE, NFO, BSE, MCX)")],
    symbol: Annotated[str, typer.Argument(help="Trading symbol")],
    ltp: Annotated[float, typer.Option("--ltp", help="Last traded price")],
    open_price: Annotated[float | None, typer.Option("--open", help="Open price")] = None,
    high_price: Annotated[float | None, typer.Option("--high", help="High price")] = None,
    low_price: Annotated[float | None, typer.Option("--low", help="Low price")] = None,
    close_price: Annotated[float | None, typer.Option("--close", help="Close price")] = None,
    volume: Annotated[int | None, typer.Option("--volume", help="Cumulative volume")] = None,
    last_traded_qty: Annotated[int | None, typer.Option("--ltq", help="Last traded quantity")] = None,
    oi: Annotated[int | None, typer.Option("--oi", help="Open interest")] = None,
    timestamp: Annotated[str | None, typer.Option("--ts", help="ISO timestamp in IST")] = None,
    mode: Annotated[TickMode, typer.Option("--mode", "-m")] = TickMode.QUOTE,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Publish a synthetic tick onto Topic.TICK via the running server."""
    payload = {
        "exchange": exchange.strip().upper(),
        "symbol": symbol.strip().upper(),
        "ltp": ltp,
        "open": open_price,
        "high": high_price,
        "low": low_price,
        "close": close_price,
        "volume": volume,
        "last_traded_qty": last_traded_qty,
        "oi": oi,
        "timestamp": timestamp,
        "mode": mode.value,
    }
    with _client(url) as client:
        data = _handle_response(client.post("/ticks/publish", json=payload))
    typer.echo(
        f"Published tick | key={data['key']} | LTP={data['ltp']:.2f} | ts={data['timestamp']}"
    )


@tick_app.command("status")
def tick_status(
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Show tick WebSocket connection state and active subscriptions."""
    with _client(url) as client:
        data = _handle_response(client.get("/ticks/status"))
    typer.echo(json.dumps(data, indent=2))


@tick_app.command("watch")
def tick_watch(
    exchange: Annotated[str | None, typer.Option("--exchange", "-e")] = None,
    symbol: Annotated[str | None, typer.Option("--symbol", "-s")] = None,
    mode: Annotated[TickMode, typer.Option("--mode", "-m")] = TickMode.QUOTE,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Stream live ticks from the server over chunked HTTP."""
    params: dict[str, str] = {"mode": mode.value}
    if exchange:
        params["exchange"] = exchange
    if symbol:
        params["symbol"] = symbol

    with httpx.Client(base_url=url.rstrip("/"), timeout=None) as client:
        with client.stream("GET", "/ticks/stream", params=params) as resp:
            if resp.is_error:
                typer.secho(f"HTTP {resp.status_code}", fg=typer.colors.RED, err=True)
                raise typer.Exit(code=1)
            for line in resp.iter_lines():
                if not line:
                    continue
                tick = json.loads(line)
                if "heartbeat" in tick:
                    continue
                typer.echo(
                    f"{tick.get('exchange')}:{tick.get('symbol')} | "
                    f"LTP={tick.get('ltp'):.2f} | "
                    f"LTQ={int(tick.get('last_traded_qty', 0))} | "
                    f"Vol={int(tick.get('volume', 0))} | "
                    f"OI={int(tick.get('oi', 0))} | "
                    f"{tick.get('timestamp')}"
                )


# ----------------------------------------------------------------------
# Candle Commands
# ----------------------------------------------------------------------


@candle_app.command("fetch")
def candle_fetch(
    exchange: Annotated[str, typer.Argument(help="Exchange (NSE, NFO, MCX)")],
    symbol: Annotated[str, typer.Argument(help="Trading symbol (e.g. CRUDEOIL18DEC26FUT)")],
    start: Annotated[str, typer.Option("--start", help="Start ISO timestamp in IST")],
    end: Annotated[str, typer.Option("--end", help="End ISO timestamp in IST")],
    interval: Annotated[int, typer.Option("--interval", "-i", help="Timeframe in minutes")] = 1,
    include_incomplete: Annotated[bool, typer.Option("--incomplete", help="Include forming candle")] = False,
    limit: Annotated[int, typer.Option("--limit", "-n", help="Show last N candles (0=all)")] = 10,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Fetch historical or session candles from GET /candles."""
    params = {
        "exchange": exchange.upper(),
        "symbol": symbol,
        "interval": interval,
        "start": start,
        "end": end,
        "include_incomplete": include_incomplete,
    }
    with _client(url) as client:
        rows = _handle_response(client.get("/candles", params=params))
    if not rows:
        typer.echo("No candles returned.")
        return
    subset = rows[-limit:] if limit > 0 else rows
    for c in subset:
        completed = c.get("completed")
        status_flag = "Y" if completed is True else ("N" if completed is False else "-")
        typer.echo(
            f"{c['timestamp']} | O={c['open']:.2f} H={c['high']:.2f} "
            f"L={c['low']:.2f} C={c['close']:.2f} V={int(c['volume'])} | {status_flag}"
        )


@candle_app.command("subscribe")
def candle_subscribe(
    exchange: Annotated[str, typer.Argument(help="Exchange (NSE, NFO, MCX)")],
    symbol: Annotated[str, typer.Argument(help="Trading symbol (e.g. CRUDEOIL18DEC26FUT)")],
    interval: Annotated[int, typer.Option("--interval", "-i", help="Timeframe in minutes")] = 1,
    buffer_size: Annotated[int | None, typer.Option("--buffer", "-b", help="Rolling bar buffer size")] = None,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Subscribe an instrument/interval on CandleStreamer."""
    payload = {
        "exchange": exchange.upper(),
        "symbol": symbol,
        "interval": interval,
        "buffer_size": buffer_size,
    }
    with _client(url) as client:
        data = _handle_response(client.post("/candles/subscribe", json=payload))
    typer.echo(json.dumps(data, indent=2))


@candle_app.command("unsubscribe")
def candle_unsubscribe(
    exchange: Annotated[str | None, typer.Argument(help="Exchange")] = None,
    symbol: Annotated[str | None, typer.Argument(help="Trading symbol")] = None,
    interval: Annotated[int | None, typer.Option("--interval", "-i", help="Timeframe in minutes")] = None,
    reg_id: Annotated[str | None, typer.Option("--reg-id", help="Specific registration ID to detach")] = None,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Unsubscribe an instrument/interval or reg_id from CandleStreamer."""
    params: dict[str, str | int] = {}
    if reg_id:
        params["reg_id"] = reg_id
    if exchange:
        params["exchange"] = exchange.upper()
    if symbol:
        params["symbol"] = symbol
    if interval is not None:
        params["interval"] = interval
    with _client(url) as client:
        data = _handle_response(client.post("/candles/unsubscribe", params=params))
    typer.echo(json.dumps(data, indent=2))


@candle_app.command("status")
def candle_status(
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Show active candle stream registrations and status."""
    with _client(url) as client:
        data = _handle_response(client.get("/candles/status"))
    typer.echo(json.dumps(data, indent=2))


@candle_app.command("watch")
def candle_watch(
    exchange: Annotated[str | None, typer.Option("--exchange", "-e")] = None,
    symbol: Annotated[str | None, typer.Option("--symbol", "-s")] = None,
    interval: Annotated[int | None, typer.Option("--interval", "-i")] = None,
    tail: Annotated[int, typer.Option("--tail", help="Bars from buffer tail per update")] = 2,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Stream live candle events from the server over chunked HTTP."""
    params: dict[str, str | int] = {"tail": tail}
    if exchange:
        params["exchange"] = exchange.upper()
    if symbol:
        params["symbol"] = symbol
    if interval is not None:
        params["interval"] = interval

    with httpx.Client(base_url=url.rstrip("/"), timeout=None) as client:
        with client.stream("GET", "/candles/stream", params=params) as resp:
            if resp.is_error:
                typer.secho(f"HTTP {resp.status_code}", fg=typer.colors.RED, err=True)
                raise typer.Exit(code=1)
            for line in resp.iter_lines():
                if not line:
                    continue
                payload = json.loads(line)
                if "heartbeat" in payload:
                    continue
                c = payload.get("candle", payload)
                completed = c.get("completed")
                status_flag = "Y" if completed is True else ("N" if completed is False else "-")
                typer.echo(
                    f"{c.get('exchange')}:{c.get('symbol')}:{c.get('interval')}m | "
                    f"O={c.get('open', 0):.2f} H={c.get('high', 0):.2f} "
                    f"L={c.get('low', 0):.2f} C={c.get('close', 0):.2f} "
                    f"V={int(c.get('volume', 0))} | {c.get('timestamp')} | {status_flag}"
                )


# ----------------------------------------------------------------------
# Strategy Commands
# ----------------------------------------------------------------------


@strategy_app.command("register")
def strategy_register(
    strategy_id: Annotated[str, typer.Argument(help="Unique strategy ID")],
    class_path: Annotated[str, typer.Argument(help="Python path 'module.path:ClassName'")],
    paper: Annotated[bool, typer.Option("--paper/--live", help="Run in paper or live mode")] = True,
    params_json: Annotated[str, typer.Option("--params", help="JSON dictionary of strategy params")] = "{}",
    start: Annotated[bool, typer.Option("--start", help="Start immediately after registering")] = False,
    replace: Annotated[bool, typer.Option("--replace", help="Overwrite if already registered")] = False,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Register (and optionally start) a strategy dynamically."""
    try:
        config = json.loads(params_json)
    except json.JSONDecodeError as exc:
        typer.secho(f"Invalid --params JSON: {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    payload = {
        "strategy_id": strategy_id,
        "class_path": class_path,
        "paper": paper,
        "config": config,
        "auto_start": start,
        "replace": replace,
    }
    with _client(url) as client:
        data = _handle_response(client.post("/strategies", json=payload))
    typer.echo(
        f"{data['strategy_id']} | {'PAPER' if data['paper'] else 'LIVE'} | state={data['state']} | class={data['class']}"
    )


@strategy_app.command("list")
def strategy_list(
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """List all registered strategies and their states."""
    with _client(url) as client:
        rows = _handle_response(client.get("/strategies"))
    if not rows:
        typer.echo("No strategies registered.")
        return
    for item in rows:
        m = item.get("metrics", {})
        typer.echo(
            f"{item['strategy_id']} | {'PAPER' if item['paper'] else 'LIVE'} | "
            f"{item['state']} | ticks={m.get('ticks_processed', 0)} "
            f"candles={m.get('candles_processed', 0)} orders={m.get('orders_processed', 0)} "
            f"errors={m.get('error_count', 0)}"
        )


@strategy_app.command("get")
def strategy_get(
    strategy_id: Annotated[str, typer.Argument(help="Strategy ID")],
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Inspect full JSON status and metrics for a strategy."""
    with _client(url) as client:
        data = _handle_response(client.get(f"/strategies/{strategy_id}"))
    typer.echo(json.dumps(data, indent=2))


@strategy_app.command("start")
def strategy_start(
    strategy_id: Annotated[str, typer.Argument(help="Strategy ID")],
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Start a registered strategy."""
    with _client(url) as client:
        data = _handle_response(client.post(f"/strategies/{strategy_id}/start"))
    typer.echo(f"{data['strategy_id']} | state={data['state']}")


@strategy_app.command("pause")
def strategy_pause(
    strategy_id: Annotated[str, typer.Argument(help="Strategy ID")],
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Pause event dispatch to a running strategy without releasing subscriptions."""
    with _client(url) as client:
        data = _handle_response(client.post(f"/strategies/{strategy_id}/pause"))
    typer.echo(f"{data['strategy_id']} | state={data['state']}")


@strategy_app.command("resume")
def strategy_resume(
    strategy_id: Annotated[str, typer.Argument(help="Strategy ID")],
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Resume a paused strategy."""
    with _client(url) as client:
        data = _handle_response(client.post(f"/strategies/{strategy_id}/resume"))
    typer.echo(f"{data['strategy_id']} | state={data['state']}")


@strategy_app.command("stop")
def strategy_stop(
    strategy_id: Annotated[str, typer.Argument(help="Strategy ID")],
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """Stop a strategy and automatically release its tick/scheduler resources."""
    with _client(url) as client:
        data = _handle_response(client.post(f"/strategies/{strategy_id}/stop"))
    typer.echo(f"{data['strategy_id']} | state={data['state']}")


def main() -> None:
    app()


if __name__ == "__main__":
    main()