# tradebot-python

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
    tradebot-python run --secrets-file secrets.json
    # In a second terminal, send a job to the running service:
    tradebot-python wall --exchange coinbase --product BTC-USD \
      --begin-price 80000 --end-price 90000 --buy-interval 500 \
      --buy-size 0.001 --profit-margin 5 --name btc-grid

Use sandbox credentials and the watcher mode first. Live exchange adapters are
implemented, but no network call should be treated as safe without verifying
credentials, product IDs, tick sizes, balances, and the exchange's current API
requirements.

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
