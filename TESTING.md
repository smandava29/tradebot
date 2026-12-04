# Build verification

Run the full offline suite before every build or deployment:

    make test

It performs bytecode compilation and runs all deterministic unit and integration-style tests. The suite never makes an exchange network request and never submits an order.

## Coverage matrix

| Area | Required build checks |
| --- | --- |
| Domain validation | Invalid points/pairs, side inference, activation-corridor bounds, order identity merge. |
| Grid generation | Fixed-range row count, fee-adjusted net profit, invalid/empty ranges. |
| Limiter | Correct corridor activation, full fill, partial fill/remainder, cancellation after a one-minute price escape, restart reconciliation. |
| Looper | First action is buy, inventory triggers sell, raw-fill oversell detection, nested state round trip. |
| Compounding | Full-cycle $100→$110 budget growth, decimal next-buy size, authorizer denial of partial/unpaired cycles, waller policy propagation. |
| Waller / Watcher | Durable nested waller state, watcher buy-downcross and sell-upcross behavior. |
| Persistence / lifecycle | SQLite job creation, persisted completion, pause/cancel cleanup through the runner. |
| HTTP API | Creation of a paused loop and job listing through the full HTTP request handler. |
| Coinbase | ES256 JWT structure and REST URI claim. |
| CoinEx | HTTP signature construction, client UUID normalization, fee parsing. |
| E*TRADE | OAuth 1.0a header construction. |

The GitHub Actions workflow executes this same suite for Python 3.9 and 3.12 on every push and pull request.

## Live pre-release verification

Live exchange tests are deliberately not part of a normal build. Before enabling a new account or changing an adapter, run these manually using sandbox credentials where supported:

1. Authenticate and fetch the target product metadata.
2. Confirm a ticker event is received and timestamps are current.
3. Submit and cancel a smallest-allowed **sandbox** limit order.
4. Restart with that order open; verify one live order is recovered, not duplicated.
5. Confirm a completed order reports size, price, fee, and terminal status.
6. Verify a low-balance notification route with a non-production notification account.

Never point a test run at a funded production account. The automated suite validates signing, payload parsing, recovery logic, and state transitions without performing financial actions.
