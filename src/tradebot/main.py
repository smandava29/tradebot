from __future__ import annotations

import argparse
import asyncio
import json
import signal
from decimal import Decimal
from urllib.request import Request, urlopen

from .app import ApiServer, TradebotApp, grid_pairs


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="tradebot-python")
    root.add_argument("--database", default="tradebot.sqlite3")
    root.add_argument("--secrets-file", default="secrets.json")
    root.add_argument("--api", default="http://127.0.0.1:8008")
    commands = root.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--host", default="127.0.0.1")
    run.add_argument("--port", type=int, default=8008)
    commands.add_parser("list")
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
    async def post(path, payload=None):
        raw = json.dumps(payload or {}).encode()
        request = Request(args.api.rstrip("/") + path, data=raw, method="POST",
                          headers={"Content-Type": "application/json"})
        def send():
            with urlopen(request, timeout=15) as response:
                return json.loads(response.read().decode())
        return await asyncio.to_thread(send)
    if args.command == "list":
        for item in await post("/trader/jobs"):
            print(f"{item['uid']} {item['type']:<8} {item['state']:<10} {item['exchange']}:{item['product']}")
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
