import typer
import httpx
import json

cli = typer.Typer(name="edge", help="Edge Trading Application")

app_cli = typer.Typer(help="App Management Commands.")
cli.add_typer(app_cli, name="app")

config_cli = typer.Typer(help="Config Commands.")
cli.add_typer(config_cli, name="config")

BASE_URL = "http://127.0.0.1:8000"

def request(method: str, path: str, payload: dict | None = None):
    try:
        with httpx.Client(base_url=BASE_URL) as client:
            response = client.request(method, path, json=payload)
            response.raise_for_status()
            return response.json()
    except httpx.ConnectError:
        typer.echo("Error: Could not connect to the local Edge API server.", err=True)
        raise typer.Exit(1)
    except httpx.RequestError as exc:
        typer.echo(f"Error: Request failed: {exc.request.url!r}.", err=True)
        raise typer.Exit(1)
    except httpx.HTTPStatusError as exc:
        typer.echo(f"Error: {exc.response.status_code} from {exc.request.url!r}.", err=True)
        raise typer.Exit(1)

def show_result(result: dict):
    typer.echo(json.dumps(result, indent=2))

def parse_value(value: str):
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value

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

def main():
    cli()

if __name__ == "__main__":
    main()