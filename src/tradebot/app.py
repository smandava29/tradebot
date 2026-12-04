from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

from .exchanges import CoinbaseExchange, CoinExExchange, ETradeExchange
from .exchanges.coinbase import CoinbaseCredentials
from .exchanges.coinex import CoinExCredentials
from .exchanges.etrade import ETradeCredentials
from .models import Pair, Point, decimal, json_value, pair_from_json, point_from_json
from .runner import JobRunner
from .store import StateStore
from .strategy import Limiter, Looper, Waller, Watcher


def grid_pairs(*, begin: Decimal, end: Decimal, interval: Decimal, size: Decimal,
               profit_margin: Decimal, cancel_offset: Decimal, fee_pct: Decimal = Decimal(0)) -> list[Pair]:
    """Equivalent fixed-interval/fixed-margin waller spec generator."""
    pairs: list[Pair] = []
    price = decimal(begin)
    while price < decimal(end):
        buy = Point(decimal(size), price, price + decimal(cancel_offset))
        target_margin = decimal(profit_margin)
        # sell value * (1-fee) = requested margin + buy value + buy fee
        divisor = Decimal(1) - decimal(fee_pct) / Decimal(100)
        sell_value = (target_margin + buy.value + buy.fee_at(decimal(fee_pct))) / divisor
        sell_price = sell_value / buy.size
        pairs.append(Pair(buy, Point(buy.size, sell_price, sell_price - decimal(cancel_offset))))
        price += decimal(interval)
    if not pairs:
        raise ValueError("price range produced no pairs")
    return pairs


class TradebotApp:
    def __init__(self, runner: JobRunner) -> None:
        self.runner = runner

    @classmethod
    def from_files(cls, *, database: str, secrets_file: str) -> "TradebotApp":
        data = json.loads(Path(secrets_file).read_text())
        exchanges = {}
        if coinbase := data.get("coinbase"):
            exchanges["coinbase"] = CoinbaseExchange(CoinbaseCredentials(**coinbase))
        if coinex := data.get("coinex"):
            exchanges["coinex"] = CoinExExchange(CoinExCredentials(**coinex))
        if etrade := data.get("etrade"):
            exchanges["etrade"] = ETradeExchange(ETradeCredentials(**etrade))
        if not exchanges:
            raise ValueError("at least one configured exchange is required")
        return cls(JobRunner(StateStore(database), exchanges))

    async def create_limit(self, payload: dict[str, Any]) -> dict[str, str]:
        point = point_from_json(payload["point"])
        strategy = Limiter(str(uuid4()), payload["exchange"], payload["product"], point)
        record = await self.runner.create(strategy)
        return {"uid": record.uid}

    async def create_loop(self, payload: dict[str, Any]) -> dict[str, str]:
        strategy = Looper(str(uuid4()), payload["exchange"], payload["product"],
                          Pair(point_from_json(payload["buy"]), point_from_json(payload["sell"])))
        record = await self.runner.create(strategy, paused=bool(payload.get("pause", False)))
        return {"uid": record.uid}

    async def create_wall(self, payload: dict[str, Any]) -> dict[str, str]:
        pairs = [pair_from_json(item) for item in payload["pairs"]]
        strategy = Waller(str(uuid4()), payload["exchange"], payload["product"], pairs)
        record = await self.runner.create(strategy)
        return {"uid": record.uid}

    async def create_watcher(self, payload: dict[str, Any]) -> dict[str, str]:
        pairs = [pair_from_json(item) for item in payload["pairs"]]
        strategy = Watcher(str(uuid4()), payload["exchange"], payload["product"], pairs, decimal(payload.get("fee_pct", 0)))
        record = await self.runner.create(strategy)
        return {"uid": record.uid}

    async def list_jobs(self) -> list[dict[str, Any]]:
        return [{"uid": item.uid, "type": item.kind, "state": item.status, "manual": item.manual,
                 "exchange": item.payload.get("exchange"), "product": item.payload.get("product")} for item in await self.runner.store.list()]


class ApiServer:
    """Dependency-free JSON API compatible in shape with the Go service's key routes."""

    def __init__(self, app: TradebotApp) -> None:
        self.app = app

    async def handler(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = (await reader.readline()).decode().strip()
            method, path, _ = request_line.split()
            headers: dict[str, str] = {}
            while line := (await reader.readline()).decode().strip():
                key, value = line.split(":", 1)
                headers[key.lower()] = value.strip()
            length = int(headers.get("content-length", "0"))
            body = json.loads((await reader.readexactly(length)).decode()) if length else {}
            if method != "POST":
                raise ValueError("POST required")
            routes = {
                "/trader/limit": self.app.create_limit, "/trader/loop": self.app.create_loop,
                "/trader/wall": self.app.create_wall, "/trader/watch": self.app.create_watcher,
            }
            if path == "/trader/jobs":
                response: Any = await self.app.list_jobs()
            elif path.startswith("/trader/job/"):
                action, uid = path.rsplit("/", 1)
                if action.endswith("pause"):
                    await self.app.runner.pause(uid)
                elif action.endswith("resume"):
                    await self.app.runner.resume(uid)
                elif action.endswith("cancel"):
                    await self.app.runner.cancel(uid)
                else:
                    raise ValueError("unknown job action")
                response = {}
            elif path in routes:
                response = await routes[path](body)
            else:
                raise ValueError("unknown route")
            raw, status = json.dumps(json_value(response)).encode(), "200 OK"
        except Exception as exc:
            raw, status = json.dumps({"error": str(exc)}).encode(), "400 Bad Request"
        writer.write(f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {len(raw)}\r\nConnection: close\r\n\r\n".encode() + raw)
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async def serve(self, host: str, port: int) -> None:
        server = await asyncio.start_server(self.handler, host, port)
        async with server:
            await server.serve_forever()

