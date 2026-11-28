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

app.add_typer(server_app, name="server")
app.add_typer(instrument_app, name="instrument")
app.add_typer(order_app, name="order")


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
    return (
        f"{item.get('order_id', order.get('order_id'))} | "
        f"{mode} | "
        f"{item.get('strategy_id', '-')} | "
        f"{order.get('exchange')}:{order.get('symbol')} | "
        f"{side} {int(filled)}/{qty} {price_str} | "
        f"{order.get('status')}"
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
    exchange: Annotated[str, typer.Argument(help="Exchange (NSE, NFO)")],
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
    active_only: Annotated[bool, typer.Option("--active")] = False,
    url: Annotated[str, typer.Option("--url", envvar="EDGE_API_URL")] = DEFAULT_API_URL,
) -> None:
    """List tracked orders in OrderManager."""
    params: dict[str, str | bool] = {"active_only": active_only}
    if strategy_id:
        params["strategy_id"] = strategy_id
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


def main() -> None:
    app()


if __name__ == "__main__":
    main()