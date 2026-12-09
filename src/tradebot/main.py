from __future__ import annotations

import argparse
import asyncio
import json
import signal
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .app import ApiServer, TradebotApp, grid_pairs
from .backtest import make_strategy, monte_carlo, read_csv, run as run_backtest


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="tradebot")
    root.add_argument("--database", default="tradebot.sqlite3")
    root.add_argument("--secrets-file", default="secrets.json")
    root.add_argument("--api", default="http://127.0.0.1:8008")
    commands = root.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--host", default="127.0.0.1")
    run.add_argument("--port", type=int, default=8008)
    commands.add_parser("list")
    for name in ("dashboard", "portfolio", "trades", "health"):
        report = commands.add_parser(name)
        report.add_argument("--asset-class", choices=("stock", "crypto"))
        report.add_argument("--status", choices=("RUNNING", "PAUSED", "STOPPED", "COMPLETED", "FAILED", "CANCELED"))
        report.add_argument("--search")
        report.add_argument("--json", action="store_true")
    for name in ("pause", "resume", "cancel"):
        child = commands.add_parser(name)
        child.add_argument("uid")
    wall = commands.add_parser("wall")
    wall.add_argument("--exchange", required=True)
    wall.add_argument("--product", required=True)
    wall.add_argument("--begin-price", type=Decimal, required=True)
    wall.add_argument("--end-price", type=Decimal, required=True)
    wall.add_argument("--buy-interval", type=Decimal, required=True)
    wall.add_argument("--buy-size", type=Decimal, required=True)
    wall.add_argument("--profit-margin", type=Decimal, required=True)
    wall.add_argument("--cancel-offset", type=Decimal, required=True)
    wall.add_argument("--fee-pct", type=Decimal, default=Decimal("0"))
    backtest = commands.add_parser("backtest", help="run an offline CSV backtest; never contacts an exchange")
    backtest.add_argument("prices", help="CSV with timestamp and close columns")
    backtest.add_argument("--strategy", choices=("buy-hold", "sma", "ema", "mean-reversion", "rsi", "bollinger", "breakout", "momentum"), default="buy-hold")
    backtest.add_argument("--initial-cash", type=Decimal, default=Decimal("10000"))
    backtest.add_argument("--fee-pct", type=Decimal, default=Decimal("0"))
    backtest.add_argument("--slippage-bps", type=Decimal, default=Decimal("0"))
    backtest.add_argument("--periods-per-year", type=int, default=365,
                          help="annualization factor for Sharpe (365 for crypto daily bars; 252 for US stocks)")
    backtest.add_argument("--fast-window", type=int, default=20)
    backtest.add_argument("--slow-window", type=int, default=50)
    backtest.add_argument("--window", type=int, default=20)
    backtest.add_argument("--entry-z", type=Decimal, default=Decimal("1"))
    backtest.add_argument("--exit-z", type=Decimal, default=Decimal("0"))
    backtest.add_argument("--rsi-period", type=int, default=14)
    backtest.add_argument("--rsi-oversold", type=Decimal, default=Decimal("30"))
    backtest.add_argument("--rsi-overbought", type=Decimal, default=Decimal("70"))
    backtest.add_argument("--band-deviations", type=Decimal, default=Decimal("2"))
    backtest.add_argument("--breakout-window", type=int, default=20)
    backtest.add_argument("--momentum-lookback", type=int, default=20)
    backtest.add_argument("--momentum-entry-pct", type=Decimal, default=Decimal("0"))
    backtest.add_argument("--momentum-exit-pct", type=Decimal, default=Decimal("0"))
    backtest.add_argument("--monte-carlo", type=int, default=0, metavar="RUNS",
                          help="bootstrap RUNS synthetic price paths after the historical backtest")
    backtest.add_argument("--horizon-bars", type=int, help="bars per Monte Carlo path; defaults to input length")
    backtest.add_argument("--seed", type=int, help="random seed for reproducible Monte Carlo output")
    backtest.add_argument("--timestamp-column", default="timestamp")
    backtest.add_argument("--price-column", default="close")
    backtest.add_argument("--output", help="write the complete JSON result to this path")
    backtest.add_argument("--json", action="store_true", help="print the complete JSON result")
    return root


async def execute(args: argparse.Namespace) -> None:
    if args.command == "run":
        app = TradebotApp.from_files(database=args.database, secrets_file=args.secrets_file)
        await app.runner.resume_saved()
        server = ApiServer(app)
        task = asyncio.create_task(server.serve(args.host, args.port))
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        await stop.wait()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await app.runner.shutdown()
        return
    if args.command == "backtest":
        bars = read_csv(args.prices, timestamp_column=args.timestamp_column, price_column=args.price_column)
        strategy = make_strategy(args.strategy, fast_window=args.fast_window, slow_window=args.slow_window,
                                 window=args.window, entry_z=args.entry_z, exit_z=args.exit_z,
                                 rsi_period=args.rsi_period, rsi_oversold=args.rsi_oversold,
                                 rsi_overbought=args.rsi_overbought, band_deviations=args.band_deviations,
                                 breakout_window=args.breakout_window, momentum_lookback=args.momentum_lookback,
                                 momentum_entry_pct=args.momentum_entry_pct, momentum_exit_pct=args.momentum_exit_pct)
        result = run_backtest(bars, strategy, initial_cash=args.initial_cash, fee_pct=args.fee_pct,
                              slippage_bps=args.slippage_bps, periods_per_year=args.periods_per_year)
        data = {"backtest": result.as_dict()}
        if args.monte_carlo:
            simulation = monte_carlo(bars, strategy, simulations=args.monte_carlo, horizon_bars=args.horizon_bars,
                                     initial_cash=args.initial_cash, fee_pct=args.fee_pct, slippage_bps=args.slippage_bps,
                                     periods_per_year=args.periods_per_year, seed=args.seed)
            data["monte_carlo"] = simulation.as_dict()
        if args.output:
            Path(args.output).write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        if args.json:
            print(json.dumps(data, indent=2))
        else:
            print(f"strategy: {result.strategy}")
            print(f"bars: {result.bars}; fills: {len(result.fills)}")
            print(f"final equity: {result.final_equity}")
            print(f"return: {result.total_return_pct}%")
            print(f"max drawdown: {result.max_drawdown_pct}%")
            print(f"sharpe ratio: {result.sharpe_ratio if result.sharpe_ratio is not None else 'n/a'}")
            if "monte_carlo" in data:
                simulation = data["monte_carlo"]
                print(f"Monte Carlo runs: {simulation['simulations']}; loss probability: {simulation['probability_of_loss_pct']}%")
                print(f"Monte Carlo median return: {simulation['return_percentiles']['p50']}%")
        return
    async def post(path, payload=None):
        raw = json.dumps(payload or {}).encode()
        request = Request(args.api.rstrip("/") + path, data=raw, method="POST",
                          headers={"Content-Type": "application/json"})
        def send():
            with urlopen(request, timeout=15) as response:
                return json.loads(response.read().decode())
        return await asyncio.to_thread(send)
    async def get(path, query=None):
        suffix = "?" + urlencode({key: value for key, value in (query or {}).items() if value}) if query else ""
        request = Request(args.api.rstrip("/") + path + suffix, method="GET")
        def send():
            with urlopen(request, timeout=15) as response:
                return json.loads(response.read().decode())
        return await asyncio.to_thread(send)
    if args.command == "list":
        for item in await post("/trader/jobs"):
            print(f"{item['uid']} {item['type']:<8} {item['state']:<10} {item['exchange']}:{item['product']}")
        return
    if args.command in ("dashboard", "portfolio", "trades", "health"):
        data = await get("/dashboard/api", {"asset_class": args.asset_class, "status": args.status, "search": args.search})
        if args.json or args.command == "dashboard":
            print(json.dumps(data, indent=2))
            return
        if args.command == "portfolio":
            for holding in data["holdings"]:
                print("{exchange:<10} {product:<12} {quantity:>16} basis={cost_basis} value={market_value}".format(**holding))
            for balance in data["reported_balances"]:
                print(f"reported {balance['exchange']}: {balance.get('quantities', balance.get('error'))}")
            return
        if args.command == "trades":
            for trade in data["trades"]:
                print("{at} {exchange:<10} {product:<12} {side:<4} {size:>16} @ {price} fee={fee}".format(**trade))
            return
        for key, value in data["financial_health"].items():
            print(f"{key}: {value}")
        return
    if args.command == "pause":
        await post(f"/trader/job/pause/{args.uid}")
    elif args.command == "resume":
        await post(f"/trader/job/resume/{args.uid}")
    elif args.command == "cancel":
        await post(f"/trader/job/cancel/{args.uid}")
    elif args.command == "wall":
        pairs = grid_pairs(begin=args.begin_price, end=args.end_price, interval=args.buy_interval,
                           size=args.buy_size, profit_margin=args.profit_margin,
                           cancel_offset=args.cancel_offset, fee_pct=args.fee_pct)
        response = await post("/trader/wall", {"exchange": args.exchange, "product": args.product,
                                                "pairs": [{"buy": {"size": str(pair.buy.size), "price": str(pair.buy.price), "cancel": str(pair.buy.cancel)},
                                                           "sell": {"size": str(pair.sell.size), "price": str(pair.sell.price), "cancel": str(pair.sell.cancel)}} for pair in pairs]})
        print(response["uid"])


def main() -> None:
    asyncio.run(execute(parser().parse_args()))


if __name__ == "__main__":
    main()
