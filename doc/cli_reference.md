# `edge` CLI Reference & Usage Guide

`edge` is the command-line interface for managing the `edge-8.0` algorithmic trading runtime, broker connectivity, live market data streams (ticks and candles), orders, positions, and trading strategies.

## Table of Contents

1. [Getting Started & Conventions](#getting-started--conventions)
2. [Runtime & Server Management](#runtime--server-management)
3. [Market Data: Ticks (`edge tick`)](#market-data-ticks-edge-tick)
4. [Market Data: Candles (`edge candle`)](#market-data-candles-edge-candle)
5. [Order Management (`edge order`)](#order-management-edge-order)
6. [Position & Group Tracking (`edge position`)](#position--group-tracking-edge-position)
7. [Strategy Lifecycle (`edge strategy`)](#strategy-lifecycle-edge-strategy)
8. [End-to-End Workflows](#end-to-end-workflows)
9. [PowerShell JSON Escaping Notes](#powershell-json-escaping-notes)

## Getting Started & Conventions

* **Global Help:** Run `edge --help` or `edge <group> --help` (for example, `edge strategy --help`) to inspect available subcommands and options on your installed build.
* **Exchange & Symbol Format:**
  * Exchanges are uppercase identifiers such as `NSE`, `NFO`, `BSE`, or `MCX`.
  * Symbols match the broker's trading symbol (e.g., `Nifty 50`, `NIFTY26DEC24500CE`, `CRUDEOIL18DEC26FUT`).
* **Intervals:** Candle intervals are specified in **minutes** as positive integers (`1`, `3`, `5`, `15`, `60`, `1440`).
* **Timestamps:** All internal scheduling and bar boundaries operate in **IST (`Asia/Kolkata`, `+05:30`)**.
* **Configuration & Logs:**
  * Default config path: `var/config/edge.toml`
  * Default rotating log file: `var/log/edge.log`

## Runtime & Server Management

Commands for starting, inspecting, and stopping the background `edge` engine/API daemon that hosts `MsgBus`, `Scheduler`, `TickStreamer`, `CandleStreamer`, `OrderManager`, `PositionManager`, and `StrategyManager`.

| Command | Description |
| :--- | :--- |
| `edge server start` | Starts the background trading server and initializes broker, stream, and strategy services. |
| `edge server stop` | Gracefully stops running strategies, unsubscribes streams, and shuts down the runtime. |
| `edge server status` | Displays server health, broker connection status, and active service summaries. |
| `edge config get <key>` | Reads a dot-notated configuration value from `var/config/edge.toml`. |
| `edge config set <key> <value>` | Updates a dot-notated key in `var/config/edge.toml` and persists it to disk. |

### Examples

```powershell
# Start the background trading runtime
edge server start

# Check server health and broker connectivity
edge server status

# Read a nested config value
edge config get logging.log_level

# Update a config value in var/config/edge.toml
edge config set logging.log_level DEBUG

# Stop all strategies and shut down the server cleanly
edge server stop
```

## Market Data: Ticks (`edge tick`)

`TickStreamer` maintains reference-counted WebSocket tick subscriptions across strategies and CLI consumers, caching the latest `Tick` per `(EXCHANGE, SYMBOL)`.

| Command | Description |
| :--- | :--- |
| `edge tick status` | Shows WebSocket connection state, active reference-counted subscriptions, tick counts, and last `LTP`. |
| `edge tick subscribe <exchange> <symbol> [--mode QUOTE|LTP|FULL]` | Increments the tick subscription reference count for an instrument. |
| `edge tick unsubscribe <exchange> <symbol> [--force]` | Decrements the reference count (or unsubscribes immediately with `--force`). |
| `edge tick get <exchange> <symbol>` | Returns the latest cached tick snapshot (`ltp`, `timestamp`, `mode`, etc.). |

### Examples

```powershell
# Subscribe to MCX crude oil futures ticks in QUOTE mode
edge tick subscribe MCX CRUDEOIL18DEC26FUT --mode QUOTE

# Inspect WebSocket status, ref counts, and last LTPs across all active symbols
edge tick status

# Fetch the latest cached tick snapshot for a specific instrument
edge tick get MCX CRUDEOIL18DEC26FUT

# Decrement the subscription reference count for an instrument
edge tick unsubscribe MCX CRUDEOIL18DEC26FUT

# Force-remove a tick subscription regardless of active reference count
edge tick unsubscribe MCX CRUDEOIL18DEC26FUT --force
```

## Market Data: Candles (`edge candle`)

`CandleStreamer` shares a single scheduled historical/live bar poll per `EXCHANGE:SYMBOL:INTERVAL` across all registered subscribers, maintaining a rolling chronological buffer (`deque`) and publishing `list[Candle]` onto `Topic.CANDLE` at each bar close.

| Command | Description |
| :--- | :--- |
| `edge candle status` | Lists all active candle registrations (`reg_id`, `stream_key`, `buffer_size`, `buffered_bars`, `active_subscribers`, `last_published_ts`). |
| `edge candle subscribe <exchange> <symbol> <interval> [--buffer-size 100]` | Registers a candle stream and returns a unique `reg_id` (`creg_...`). |
| `edge candle unsubscribe <reg_id>` | Detaches a single registration by `reg_id`. Stops polling only when zero subscribers remain. |
| `edge candle history <exchange> <symbol> <interval> [--bars 20]` | Fetches or displays buffered/historical bars for the given stream. |

### Examples

```powershell
# Subscribe to 5-minute candles for Nifty 50 with a 100-bar rolling buffer
edge candle subscribe NSE "Nifty 50" 5 --buffer-size 100

# Check active registrations, buffer fill levels, and last published bar timestamps
edge candle status

# Fetch the last 20 historical/buffered 5-minute bars
edge candle history NSE "Nifty 50" 5 --bars 20

# Unsubscribe a specific registration handle without affecting other consumers
edge candle unsubscribe creg_886fb11b10
```

> **Note:** Strategies such as `MirrorStrategy` automatically register their required candle stream on `edge strategy start` and unregister it on `edge strategy stop`.

## Order Management (`edge order`)

`OrderManager` validates lot sizes, routes live orders to the broker (or simulates fills locally when `--paper` is set), and emits `Topic.ORDER_UPDATE` events.

| Command | Description |
| :--- | :--- |
| `edge order place ...` | Places a live or paper order (`BUY`/`SELL`, `MARKET`/`LIMIT`/`STOPLOSS_LIMIT`). |
| `edge order modify <order_id> ...` | Modifies price, trigger price, quantity, or order type of an open order. |
| `edge order cancel <order_id> [--variety NORMAL|STOPLOSS|ROBO]` | Cancels an active live or paper order. |
| `edge order get <order_id>` | Retrieves full `ManagedOrder` metadata and current order status. |
| `edge order list [--strategy <id>] [--group <group_id>] [--active]` | Lists tracked orders filtered by strategy, logical trade group, or non-terminal status. |

### Common `edge order place` Options

* `--exchange <EXCHANGE>` / `--symbol <SYMBOL>`
* `--side BUY|SELL`
* `--qty <INT>` (must be a positive multiple of `instrument.lot_size`)
* `--type MARKET|LIMIT|STOPLOSS_LIMIT`
* `--product INTRADAY|DELIVERY|CARRYFORWARD`
* `--variety NORMAL|STOPLOSS|ROBO`
* `--price <FLOAT>` / `--trigger-price <FLOAT>`
* `--strategy <STRATEGY_ID>` / `--group <GROUP_ID>`
* `--paper` (simulates order locally in `OrderManager`; `MARKET` fills immediately, `LIMIT`/`STOPLOSS_LIMIT` rest as `OPEN`)

### Examples

```powershell
# Place a paper MARKET buy order
edge order place --exchange NFO --symbol NIFTY26DEC24500CE --side BUY --qty 50 --type MARKET --paper

# Place a paper STOPLOSS_LIMIT buy order tagged to a strategy and trade group
edge order place --exchange NFO --symbol NIFTY26DEC24500CE --side BUY --qty 50 --type STOPLOSS_LIMIT --variety STOPLOSS --trigger-price 120.0 --price 120.5 --strategy mirror_nifty --group m_ce_1234abcd --paper

# Modify the price and trigger price of an open order
edge order modify paper_a1b2c3d4e5f6 --price 122.5 --trigger-price 122.0

# Inspect full details and fill status for a single order
edge order get paper_a1b2c3d4e5f6

# List all currently active (non-terminal) orders for a strategy
edge order list --strategy mirror_nifty --active

# List all orders belonging to a specific leg group_id
edge order list --group m_ce_1234abcd

# Cancel an open order
edge order cancel paper_a1b2c3d4e5f6 --variety STOPLOSS
```

## Position & Group Tracking (`edge position`)

`PositionManager` consumes `FILL` events from `Topic.ORDER_UPDATE`, maintaining strictly isolated **live** and **paper** position books as well as per-leg `OrderGroup` aggregates.

| Command | Description |
| :--- | :--- |
| `edge position list [--strategy <id>] [--paper|--live] [--include-flat]` | Lists net positions, weighted average entry prices, and realized P&L. |
| `edge position valuate [--strategy <id>] [--paper|--live]` | Computes mark-to-market unrealized and total P&L using live `LTP`. |
| `edge position groups [--strategy <id>] [--paper|--live]` | Lists per-group fill summaries (`buy_qty`, `sell_qty`, `net_qty`, `avg_price`, `realized_pnl`). |
| `edge position reconcile` | Reconciles live strategy positions against the broker position book and reports any quantity or average-price drift. |

### Examples

```powershell
# List all open paper positions across strategies
edge position list --paper

# List all live positions (including closed/flat positions) for a specific strategy
edge position list --strategy mirror_nifty --live --include-flat

# Compute mark-to-market unrealized and realized P&L for open paper positions
edge position valuate --strategy mirror_nifty --paper

# Inspect leg-level OrderGroups (ENTRY, REENTRY, T1, SL) for a strategy
edge position groups --strategy mirror_nifty --paper

# Reconcile local live positions against the broker position book
edge position reconcile
```

## Strategy Lifecycle (`edge strategy`)

`StrategyManager` hosts `BaseStrategy` implementations with fault-isolated `MsgBus` listeners (`Topic.TICK`, `Topic.CANDLE`, `Topic.ORDER_UPDATE`) and per-strategy metrics.

| Command | Description |
| :--- | :--- |
| `edge strategy register <strategy_id> <module:ClassName> [--paper] [--replace] [--params '<json>']` | Instantiates and registers a strategy class. |
| `edge strategy start <strategy_id>` | Attaches bus listeners, runs `on_start()`, and transitions the strategy to `RUNNING`. |
| `edge strategy pause <strategy_id>` | Pauses tick/candle dispatch (`state=PAUSED`) while keeping order updates active. |
| `edge strategy resume <strategy_id>` | Resumes a paused strategy back to `RUNNING`. |
| `edge strategy stop <strategy_id>` | Detaches listeners, runs `on_stop()`, cancels open slot orders, and cleans up stream subscriptions. |
| `edge strategy get <strategy_id>` | Displays full strategy state, runtime metrics (`ticks_processed`, `candles_processed`, `orders_processed`, `error_count`, `last_error`), config, and `status()` details. |
| `edge strategy list` | Lists all registered strategies with mode (`PAPER`/`LIVE`), state, and counters. |

### Examples

```powershell
# Register MirrorStrategy for NIFTY options in paper mode (replacing if already registered)
edge strategy register --% mirror_nifty edge.strategies.mirror:MirrorStrategy --paper --replace --params "{\"candle_inst_exchange\":\"NSE\",\"candle_inst_name\":\"Nifty 50\",\"candle_interval\":5,\"trade_inst_exchange\":\"NFO\",\"trade_inst_name\":\"NIFTY\",\"trade_inst_strike_steps\":50,\"entry_qty\":50,\"t1_qty_ratio\":0.5}"

# List all registered strategies with mode, state, and event counters
edge strategy list

# Start the strategy (automatically registers its candle & tick streams)
edge strategy start mirror_nifty

# Inspect detailed runtime metrics, active CE/PE slots, and realized P&L
edge strategy get mirror_nifty

# Pause new tick/candle signal evaluation while keeping order tracking active
edge strategy pause mirror_nifty

# Resume a paused strategy back to RUNNING
edge strategy resume mirror_nifty

# Stop the strategy, cancel any open slot orders, and release stream registrations
edge strategy stop mirror_nifty
```

## End-to-End Workflows

### 1. Running a Paper Strategy Session

```powershell
# 1. Start the background server
edge server start

# 2. Register and start the strategy (automatically registers its candle & tick streams)
edge strategy register --% mirror_nifty edge.strategies.mirror:MirrorStrategy --paper --replace --params "{\"candle_inst_exchange\":\"NSE\",\"candle_inst_name\":\"Nifty 50\",\"candle_interval\":5,\"trade_inst_exchange\":\"NFO\",\"trade_inst_name\":\"NIFTY\",\"entry_qty\":50}"
edge strategy start mirror_nifty

# 3. Verify streams and strategy health
edge candle status
edge tick status
edge strategy list

# 4. Monitor positions and orders during the session
edge order list --strategy mirror_nifty
edge position valuate --strategy mirror_nifty --paper

# 5. Stop cleanly at end of day
edge strategy stop mirror_nifty
```

### 2. Inspecting Logs & Troubleshooting

* **Structured Strategy Stage Logs:** Filter `var/log/edge.log` for `MIRROR_CANDLE`, `MIRROR_SIGNAL`, and `MIRROR_STAGE` to trace every candle evaluation, order placement, fill, target/SL update, and position close.
* **Runtime Exceptions:** Strategy handler exceptions are caught by `StrategyManager` so one strategy cannot crash the engine. Check `metrics.error_count` and `metrics.last_error` via `edge strategy get <strategy_id>`.

## PowerShell JSON Escaping Notes

When passing JSON strings to `--params` in Windows PowerShell, use the stop-parsing token (`--%`) and escape inner double quotes with `\"` so PowerShell forwards valid JSON intact to Click/Typer:

```powershell
edge strategy register --% mirror_mcx edge.strategies.mirror:MirrorStrategy --paper --params "{\"candle_inst_exchange\":\"MCX\",\"candle_inst_name\":\"CRUDEOIL18DEC26FUT\",\"candle_interval\":5,\"entry_qty\":1}"
```