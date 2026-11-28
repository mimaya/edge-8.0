from enum import Enum
import json
from typing import Annotated

import httpx
import typer
from rich.console import Console
from rich.table import Table

from edge.core.models import (
    OrderSide,
    OrderType,
    OrderVariety,
    ProductType,
    TimeInForce,
)
from edge.core.msg_bus import QueuePolicy, Topic

cli = typer.Typer(name="edge", help="Edge Trading Application")

app_cli = typer.Typer(help="App Management Commands.")
cli.add_typer(app_cli, name="app")

config_cli = typer.Typer(help="Config Commands.")
cli.add_typer(config_cli, name="config")

instrument_cli = typer.Typer(help="Instrument Lookup Commands.")
cli.add_typer(instrument_cli, name="instrument")

orders_cli = typer.Typer(help="Order Execution & Order Book Commands.")
cli.add_typer(orders_cli, name="orders")

candles_cli = typer.Typer(help="Candle Streamer Commands.")
cli.add_typer(candles_cli, name="candles")

bus_cli = typer.Typer(help="In-Memory Message Bus Commands.")
cli.add_typer(bus_cli, name="bus")

BASE_URL = "http://127.0.0.1:8000"
console = Console()


class OutputFormat(str, Enum):
    TABLE = "table"
    JSON = "json"


OutputOption = Annotated[
    OutputFormat,
    typer.Option(
        "--output",
        "-o",
        case_sensitive=False,
        help="Output format (table or json).",
    ),
]


def request(
    method: str,
    path: str,
    payload: dict | None = None,
    params: dict | None = None,
):
    try:
        with httpx.Client(base_url=BASE_URL, timeout=15.0) as client:
            response = client.request(method, path, json=payload, params=params)
            response.raise_for_status()
            return response.json()
    except httpx.ConnectError:
        typer.echo("Error: Could not connect to the local Edge API server.", err=True)
        raise typer.Exit(1)
    except httpx.RequestError as exc:
        typer.echo(f"Error: Request failed: {exc.request.url!r}.", err=True)
        raise typer.Exit(1)
    except httpx.HTTPStatusError as exc:
        detail = ""
        try:
            detail = f" - {exc.response.json().get('detail', '')}"
        except Exception:
            pass
        typer.echo(f"Error: {exc.response.status_code} from {exc.request.url!r}{detail}", err=True)
        raise typer.Exit(1)


def show_result(result: dict | list):
    typer.echo(json.dumps(result, indent=2))


def show_instrument(data: dict, output: OutputFormat = OutputFormat.TABLE) -> None:
    if output == OutputFormat.JSON:
        show_result(data)
        return

    table = Table(
        title=f"{data.get('exchange', '')}:{data.get('symbol', '')}",
        show_header=True,
        header_style="bold cyan",
    )
    table.add_column("Field", style="bold")
    table.add_column("Value", style="green")

    field_labels = [
        ("token", "Token"),
        ("exchange", "Exchange"),
        ("symbol", "Symbol"),
        ("name", "Name"),
        ("instrument_type", "Type"),
        ("lot_size", "Lot Size"),
        ("tick_size", "Tick Size"),
        ("expiry", "Expiry"),
        ("strike", "Strike"),
        ("option_type", "Option Type"),
    ]

    for key, label in field_labels:
        val = data.get(key)
        if val is not None and val != "":
            table.add_row(label, str(val))

    console.print(table)


def _format_status(status: str) -> str:
    s = status.upper()
    if s == "COMPLETE":
        return f"[bold green]{s}[/bold green]"
    if s in {"OPEN", "MODIFIED", "OPEN PENDING", "TRIGGER PENDING"}:
        return f"[bold yellow]{s}[/bold yellow]"
    if s in {"CANCELLED", "REJECTED"}:
        return f"[bold red]{s}[/bold red]"
    return s


def show_orders(orders: list[dict], output: OutputFormat = OutputFormat.TABLE) -> None:
    if output == OutputFormat.JSON:
        show_result(orders)
        return

    if not orders:
        console.print("[dim]No orders found in today's order book.[/dim]")
        return

    table = Table(title="Order Book", show_header=True, header_style="bold cyan")
    table.add_column("Order ID", style="bold")
    table.add_column("Symbol")
    table.add_column("Side")
    table.add_column("Type")
    table.add_column("Product")
    table.add_column("Qty", justify="right")
    table.add_column("Filled", justify="right")
    table.add_column("Price", justify="right")
    table.add_column("Trigger", justify="right")
    table.add_column("Status")
    table.add_column("Tag", style="dim")

    for o in orders:
        side = str(o.get("side") or "")
        side_styled = f"[green]{side}[/green]" if side == "BUY" else f"[red]{side}[/red]"
        price_str = f"{o['price']:.2f}" if o.get("price") is not None else "-"
        trig_str = f"{o['trigger_price']:.2f}" if o.get("trigger_price") is not None else "-"

        table.add_row(
            str(o.get("order_id", "")),
            f"{o.get('exchange', '')}:{o.get('symbol', '')}",
            side_styled,
            str(o.get("order_type") or ""),
            str(o.get("product_type") or ""),
            str(o.get("quantity", 0)),
            str(int(o.get("filled_qty", 0))),
            price_str,
            trig_str,
            _format_status(str(o.get("status", ""))),
            str(o.get("order_tag") or "-"),
        )

    console.print(table)


def show_candle_registrations(registrations: list[dict], output: OutputFormat = OutputFormat.TABLE) -> None:
    if output == OutputFormat.JSON:
        show_result(registrations)
        return

    if not registrations:
        console.print("[dim]No active candle stream registrations.[/dim]")
        return

    table = Table(title="Active Candle Streams", show_header=True, header_style="bold cyan")
    table.add_column("Reg ID", style="bold")
    table.add_column("Stream Key")
    table.add_column("Buffered", justify="right")
    table.add_column("Subscribers", justify="right")
    table.add_column("Last Published TS")

    for r in registrations:
        table.add_row(
            str(r.get("reg_id", "")),
            str(r.get("stream_key", "")),
            f"{r.get('buffered_bars', 0)}/{r.get('buffer_size', 0)}",
            str(r.get("active_subscribers", 0)),
            str(r.get("last_published_ts") or "-"),
        )

    console.print(table)


def parse_value(value: str):
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


# ----------------------------------------------------------------------
# App & Config Commands
# ----------------------------------------------------------------------


@app_cli.command()
def welcome():
    """Display a welcome message."""
    show_result(request("GET", "/"))


@config_cli.command(name="get")
def get_config(name: str = typer.Option(..., "--name", "-n", help="Configuration key.")):
    """Retrieve a configuration value."""
    show_result(request("GET", f"/config/{name}"))


@config_cli.command(name="set")
def set_config(
    name: str = typer.Option(..., "--name", "-n", help="Configuration key."),
    value: str = typer.Option(..., "--value", "-v", help="Configuration value."),
):
    """Set a configuration value in memory."""
    show_result(request("PUT", f"/config/{name}", {"value": parse_value(value)}))


# ----------------------------------------------------------------------
# Instrument Commands
# ----------------------------------------------------------------------


@instrument_cli.command(name="by-token")
def get_instrument_by_token(
    token: str = typer.Option(..., "--token", "-t", help="Instrument token (e.g., 99926000 or 2885)."),
    output: OutputOption = OutputFormat.TABLE,
):
    """Lookup an instrument by its broker token."""
    data = request("GET", f"/instruments/token/{token}")
    show_instrument(data, output=output)


@instrument_cli.command(name="by-symbol")
def get_instrument_by_symbol(
    symbol: str = typer.Option(..., "--symbol", "-s", help="Trading symbol (e.g., RELIANCE-EQ)."),
    exchange: str = typer.Option("NSE", "--exchange", "-e", help="Exchange segment (NSE, NFO, BSE, MCX)."),
    output: OutputOption = OutputFormat.TABLE,
):
    """Lookup an instrument by exchange and trading symbol."""
    data = request("GET", f"/instruments/symbol/{exchange.upper()}/{symbol.upper()}")
    show_instrument(data, output=output)


# ----------------------------------------------------------------------
# Order Commands
# ----------------------------------------------------------------------


@orders_cli.command(name="ltp")
def get_ltp(
    symbol: str = typer.Option(..., "--symbol", "-s", help="Trading symbol (e.g., IOC-EQ)."),
    exchange: str = typer.Option("NSE", "--exchange", "-e", help="Exchange segment (NSE, NFO, BSE, MCX)."),
    output: OutputOption = OutputFormat.TABLE,
):
    """Fetch Last Traded Price (LTP) for an instrument."""
    data = request("GET", f"/ltp/{exchange.upper()}/{symbol.upper()}")
    if output == OutputFormat.JSON:
        show_result(data)
        return
    console.print(
        f"[bold cyan]{data['exchange']}:{data['symbol']}[/bold cyan] LTP: [bold green]₹{data['ltp']:.2f}[/bold green]"
    )


@orders_cli.command(name="list")
def list_orders(
    output: OutputOption = OutputFormat.TABLE,
):
    """List all orders in today's order book."""
    data = request("GET", "/orders")
    show_orders(data, output=output)


@orders_cli.command(name="get")
def get_order(
    order_id: str = typer.Option(..., "--id", help="Broker order ID."),
    output: OutputOption = OutputFormat.TABLE,
):
    """Fetch details of a specific order by ID."""
    data = request("GET", f"/orders/{order_id}")
    show_orders([data], output=output)


@orders_cli.command(name="place")
def place_order(
    symbol: str = typer.Option(..., "--symbol", "-s", help="Trading symbol (e.g., IOC-EQ)."),
    side: Annotated[
        OrderSide, typer.Option("--side", case_sensitive=False, help="BUY or SELL.")
    ] = ...,
    quantity: int = typer.Option(..., "--qty", "-q", help="Order quantity."),
    exchange: str = typer.Option("NSE", "--exchange", "-e", help="Exchange segment (NSE, NFO, BSE, MCX)."),
    order_type: Annotated[
        OrderType,
        typer.Option("--type", "-t", case_sensitive=False, help="MARKET, LIMIT, STOPLOSS_LIMIT, STOPLOSS_MARKET."),
    ] = OrderType.LIMIT,
    product_type: Annotated[
        ProductType,
        typer.Option("--product", "-p", case_sensitive=False, help="INTRADAY, DELIVERY, CARRYFORWARD, MARGIN."),
    ] = ProductType.DELIVERY,
    variety: Annotated[
        OrderVariety, typer.Option("--variety", case_sensitive=False, help="NORMAL, STOPLOSS, ROBO.")
    ] = OrderVariety.NORMAL,
    price: float | None = typer.Option(None, "--price", help="Limit price."),
    trigger_price: float | None = typer.Option(None, "--trigger", help="Stop-loss trigger price."),
    tif: Annotated[
        TimeInForce, typer.Option("--tif", case_sensitive=False, help="DAY or IOC.")
    ] = TimeInForce.DAY,
    tag: str | None = typer.Option(None, "--tag", help="Optional order tag (max 19 chars)."),
    output: OutputOption = OutputFormat.TABLE,
):
    """Submit a new order."""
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
        "order_tag": tag,
    }
    data = request("POST", "/orders", payload=payload)
    if output == OutputFormat.JSON:
        show_result(data)
        return
    console.print(f"[bold green]Order Submitted[/bold green] | Order ID: [bold]{data['order_id']}[/bold]")


@orders_cli.command(name="modify")
def modify_order(
    order_id: str = typer.Option(..., "--id", help="Broker order ID to modify."),
    symbol: str = typer.Option(..., "--symbol", "-s", help="Trading symbol (e.g., IOC-EQ)."),
    exchange: str = typer.Option("NSE", "--exchange", "-e", help="Exchange segment."),
    product_type: Annotated[
        ProductType,
        typer.Option("--product", "-p", case_sensitive=False, help="INTRADAY, DELIVERY, CARRYFORWARD, MARGIN."),
    ] = ProductType.DELIVERY,
    variety: Annotated[
        OrderVariety, typer.Option("--variety", case_sensitive=False, help="NORMAL, STOPLOSS, ROBO.")
    ] = OrderVariety.NORMAL,
    quantity: int | None = typer.Option(None, "--qty", "-q", help="Updated quantity."),
    price: float | None = typer.Option(None, "--price", help="Updated limit price."),
    trigger_price: float | None = typer.Option(None, "--trigger", help="Updated trigger price."),
    order_type: Annotated[
        OrderType | None, typer.Option("--type", "-t", case_sensitive=False, help="Updated order type.")
    ] = None,
    output: OutputOption = OutputFormat.TABLE,
):
    """Modify an open or trigger-pending order."""
    payload = {
        "exchange": exchange.upper(),
        "symbol": symbol.upper(),
        "variety": variety.value,
        "product_type": product_type.value,
        "quantity": quantity,
        "price": price,
        "trigger_price": trigger_price,
        "order_type": order_type.value if order_type else None,
    }
    data = request("PUT", f"/orders/{order_id}", payload=payload)
    if output == OutputFormat.JSON:
        show_result(data)
        return
    console.print(f"[bold yellow]Order Modified[/bold yellow] | Order ID: [bold]{data['order_id']}[/bold]")


@orders_cli.command(name="cancel")
def cancel_order(
    order_id: str = typer.Option(..., "--id", help="Broker order ID to cancel."),
    variety: Annotated[
        OrderVariety, typer.Option("--variety", case_sensitive=False, help="Order variety (NORMAL, STOPLOSS, ROBO).")
    ] = OrderVariety.NORMAL,
    output: OutputOption = OutputFormat.TABLE,
):
    """Cancel an open or trigger-pending order."""
    data = request("DELETE", f"/orders/{order_id}", params={"variety": variety.value})
    if output == OutputFormat.JSON:
        show_result(data)
        return
    console.print(f"[bold red]Order Cancelled[/bold red] | Order ID: [bold]{data['order_id']}[/bold]")


# ----------------------------------------------------------------------
# Candle Streamer Commands
# ----------------------------------------------------------------------


@candles_cli.command(name="register")
def register_candle_stream(
    symbol: str = typer.Option(..., "--symbol", "-s", help="Trading symbol (e.g., RELIANCE-EQ)."),
    exchange: str = typer.Option("NSE", "--exchange", "-e", help="Exchange segment (NSE, NFO, BSE, MCX)."),
    interval: int = typer.Option(5, "--interval", "-i", help="Candle interval in minutes."),
    buffer_size: int = typer.Option(100, "--buffer", "-b", help="Rolling buffer size."),
    poll_now: bool = typer.Option(False, "--poll-now", help="Immediately fetch and publish initial seed buffer."),
    output: OutputOption = OutputFormat.TABLE,
):
    """Register a candle stream consumer."""
    payload = {
        "exchange": exchange.upper(),
        "symbol": symbol.upper(),
        "interval": interval,
        "buffer_size": buffer_size,
        "poll_now": poll_now,
    }
    data = request("POST", "/candles/register", payload=payload)
    if output == OutputFormat.JSON:
        show_result(data)
        return
    console.print(
        f"[bold green]Registered[/bold green] | reg_id=[bold]{data['reg_id']}[/bold] "
        f"stream=[bold cyan]{data['stream_key']}[/bold cyan]"
    )


@candles_cli.command(name="list")
def list_candle_streams(
    output: OutputOption = OutputFormat.TABLE,
):
    """List all active candle stream registrations."""
    data = request("GET", "/candles")
    show_candle_registrations(data, output=output)


@candles_cli.command(name="unregister")
def unregister_candle_stream(
    reg_id: str = typer.Option(..., "--id", help="Candle registration ID (creg_...)."),
    output: OutputOption = OutputFormat.TABLE,
):
    """Unregister a candle stream consumer by reg_id."""
    data = request("DELETE", f"/candles/{reg_id}")
    if output == OutputFormat.JSON:
        show_result(data)
        return
    console.print(f"[bold red]Unregistered[/bold red] | reg_id=[bold]{data['reg_id']}[/bold]")


# ----------------------------------------------------------------------
# Message Bus Commands
# ----------------------------------------------------------------------


@bus_cli.command(name="publish")
def bus_publish(
    topic: Annotated[
        Topic,
        typer.Option("--topic", "-t", case_sensitive=False, help="Topic (tick, candle, order_update, position_update, system)."),
    ] = Topic.SYSTEM,
    payload: str = typer.Option(..., "--payload", "-p", help="JSON string or plain text payload."),
    key: str | None = typer.Option(None, "--key", "-k", help="Optional routing key (e.g., NSE:IOC-EQ)."),
    source: str = typer.Option("cli", "--source", "-s", help="Publisher source tag."),
):
    """Publish a test event onto the in-memory message bus."""
    body = {
        "topic": topic.value,
        "payload": parse_value(payload),
        "key": key,
        "source": source,
    }
    show_result(request("POST", "/bus/publish", payload=body))


@bus_cli.command(name="tail")
def bus_tail(
    topic: Annotated[
        Topic, typer.Option("--topic", "-t", case_sensitive=False, help="Topic to subscribe to.")
    ] = Topic.SYSTEM,
    key: str | None = typer.Option(None, "--key", "-k", help="Optional key filter (e.g., NSE:IOC-EQ)."),
    policy: Annotated[
        QueuePolicy, typer.Option("--policy", case_sensitive=False, help="Queue policy (fifo or latest_by_key).")
    ] = QueuePolicy.FIFO,
):
    """Stream live events from a message bus topic in real time (Ctrl+C to stop)."""
    params: dict[str, str] = {"topic": topic.value, "policy": policy.value}
    if key:
        params["key"] = key

    console.print(
        f"[bold cyan]Subscribing[/bold cyan] topic=[bold]{topic.value}[/bold] "
        f"key=[bold]{key or '*'}[/bold] policy=[bold]{policy.value}[/bold] (Ctrl+C to exit)..."
    )

    try:
        with httpx.Client(base_url=BASE_URL, timeout=None) as client:
            with client.stream("GET", "/bus/stream", params=params) as resp:
                resp.raise_for_status()
                for line in resp.iter_lines():
                    if not line or line.startswith(":"):
                        continue
                    if line.startswith("data: "):
                        raw_json = line[6:]
                        try:
                            event = json.loads(raw_json)
                            if "subscription_id" in event:
                                console.print(f"[dim]Connected (sub_id={event['subscription_id']})[/dim]")
                            else:
                                console.print(
                                    f"[green]{event['timestamp']}[/green] "
                                    f"[bold cyan][{event['topic']}:{event.get('key') or '*'}][/bold cyan] "
                                    f"[dim]({event.get('source') or 'unknown'})[/dim] "
                                    f"{json.dumps(event['payload'])}"
                                )
                        except json.JSONDecodeError:
                            console.print(raw_json)
    except KeyboardInterrupt:
        console.print("\n[dim]Unsubscribed.[/dim]")
    except httpx.ConnectError:
        typer.echo("Error: Could not connect to the local Edge API server.", err=True)
        raise typer.Exit(1)
    except httpx.HTTPStatusError as exc:
        typer.echo(f"Error: {exc.response.status_code} from {exc.request.url!r}", err=True)
        raise typer.Exit(1)


def main():
    cli()


if __name__ == "__main__":
    main()