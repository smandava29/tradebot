# tradebot

A Python implementation of the strategy in the adjacent Go project.

It implements the same durable strategy hierarchy:

    Limiter -> one cancellation-aware limit order
    Looper  -> repeat one buy then sell pair
    Waller  -> concurrently run a range/grid of loopers
    Watcher -> ticker-based simulation only

State is stored in SQLite as JSON, rather than Go's Badger/Gob format. The
state model is equivalent (jobs, points, child histories, orders, options, and
summaries), but the two databases are intentionally not binary-compatible.

## Quick start

    python -m venv .venv
    .venv/bin/pip install -e .[test]
    cp secrets.example.json secrets.json
    tradebot run --secrets-file secrets.json
    # Start this independently wherever you want to open the web UI:
    tradebot-dashboard --backend-url http://127.0.0.1:8008
    # Browse http://127.0.0.1:8010.
    # In a second terminal, send a job to the running service:
    tradebot wall --exchange coinbase --product BTC-USD \
      --begin-price 80000 --end-price 90000 --buy-interval 500 \
      --buy-size 0.001 --profit-margin 5 --cancel-offset 250

Use sandbox credentials and the watcher mode first. Live exchange adapters are
implemented, but no network call should be treated as safe without verifying
credentials, product IDs, tick sizes, balances, and the exchange's current API
requirements.

## Live prices and dashboard

Configure the optional `alpaca` block in `secrets.json` to add Alpaca market
data alongside venue-native streams. Coinbase crypto products receive both
Coinbase and Alpaca trade updates; E*TRADE stock products receive their normal
poll feed plus Alpaca updates. Orders are still sent only to the configured
execution exchange.

`tradebot-dashboard` is an independent web application. It reads the running
tradebot backend's data API and is not started by `tradebot run`; it can run on
the same machine or separately with `--backend-url`. By default it listens only
on `127.0.0.1:8010`. It filters jobs by asset class, status, and
symbol/exchange search, and displays tracked FIFO holdings, recent fills,
reported exchange balances where supported, and estimated tax metrics. The UI
uses a bidirectional WebSocket and pushes a changed backend snapshot within
roughly half a second. It can pause, resume, or cancel jobs through the same
backend API; it does not place orders. Broker balance calls are cached for 15
seconds to avoid rate-limit pressure. Tax figures are estimates from locally
retained fills, not tax returns or replacements for broker records.

The same data is available from the CLI:

    tradebot dashboard --asset-class crypto
    tradebot portfolio
    tradebot trades --status RUNNING
    tradebot health

## Backtesting

The offline backtester reads a chronological CSV (`timestamp`, `close`) and
never contacts an exchange. It simulates long-only strategies with configurable
starting cash, fees, and adverse slippage. Signals are computed from prior bars
and filled on the next bar to avoid same-close look-ahead.

Available strategies and their primary configuration are:

| Strategy | CLI configuration |
| --- | --- |
| Buy and hold | `buy-hold` |
| Simple/Exponential MA crossover | `sma` or `ema`, `--fast-window`, `--slow-window` |
| Z-score mean reversion | `mean-reversion`, `--window`, `--entry-z`, `--exit-z` |
| RSI reversal | `rsi`, `--rsi-period`, `--rsi-oversold`, `--rsi-overbought` |
| Bollinger Bands | `bollinger`, `--window`, `--band-deviations` |
| Donchian-style breakout | `breakout`, `--breakout-window` |
| Price momentum | `momentum`, `--momentum-lookback`, `--momentum-entry-pct`, `--momentum-exit-pct` |

    tradebot backtest prices.csv --strategy sma --fast-window 20 \
      --slow-window 50 --initial-cash 10000 --fee-pct 0.25 \
      --slippage-bps 5 --periods-per-year 365 --monte-carlo 1000 --seed 42 \
      --output backtest-result.json

Use `--json` to print fills and the equity curve. Results model only the
provided bar data; they do not account for liquidity, spread, taxes, outages,
or live order-book behavior. Monte Carlo bootstrap-resamples historical simple
returns; its percentiles and loss probability are stress-test estimates, not
predictions of future returns.

## Waller compounding

Every looper created by a `Waller` compounds its next buy after a fully settled
buy/sell cycle. The buy price and cancellation boundary remain unchanged; the
next buy size is `previous sell filled value / configured buy price`.

For example, a `1 @ 100` buy followed by a `1 @ 110` sell produces the next
buy point `1.1 @ 100`. The authorizer requires paired buy/sell limiters, every
order terminal, exact target fills, and matching bought/sold quantities. A
partial, open, or mismatched cycle is denied and the looper fails safely for
manual investigation. Compounding uses gross sell proceeds to match this
example; retain enough quote currency to cover any exchange fee charged on the
next buy.

## Verification

Run `make test` before every build or deployment. It compiles the project and
runs the offline strategy, persistence, API, and exchange-payload tests. The
complete test matrix and sandbox-only live pre-release checklist are in
[`TESTING.md`](TESTING.md).
