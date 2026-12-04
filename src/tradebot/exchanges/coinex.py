from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any
from uuid import UUID

import websockets

from ..models import Order, PriceEvent, decimal, utcnow
from .base import Exchange, ExchangeError, JsonHttp, Product


@dataclass
class CoinExCredentials:
    key: str
    secret: str


class CoinExProduct(Product):
    def __init__(self, exchange: "CoinExExchange", market: str, minimum_size: Decimal) -> None:
        super().__init__("coinex", market, minimum_size)
        self.exchange, self._task = exchange, None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._listen(), name=f"coinex:{self.product_id}")

    async def _place(self, side: str, client_id: str, size: Decimal, price: Decimal) -> Order:
        body = {"market": self.product_id, "market_type": "SPOT", "side": side.lower(), "type": "limit",
                "amount": str(size), "price": str(price), "client_id": client_id.replace("-", "")}
        raw = await self.exchange.private("POST", "/spot/order", body)
        data = raw["data"]
        return self._parse_order(data)

    async def limit_buy(self, client_id: str, size: Decimal, price: Decimal) -> Order:
        return await self._place("BUY", client_id, size, price)

    async def limit_sell(self, client_id: str, size: Decimal, price: Decimal) -> Order:
        return await self._place("SELL", client_id, size, price)

    async def get_order(self, server_id: str) -> Order:
        raw = await self.exchange.private("GET", "/spot/order-status", {"market": self.product_id, "order_id": server_id})
        return self._parse_order(raw["data"])

    async def cancel(self, server_id: str) -> None:
        await self.exchange.private("POST", "/spot/cancel-order", {"market": self.product_id, "order_id": server_id})

    def _parse_order(self, raw: dict[str, Any]) -> Order:
        status = str(raw.get("status", "open"))
        done = status.lower() in {"filled", "canceled", "cancelled", "rejected"}
        size, value = decimal(raw.get("filled_amount", 0)), decimal(raw.get("filled_value", 0))
        client = str(raw.get("client_id", ""))
        if len(client) == 32:
            client = str(UUID(hex=client))
        created = int(raw.get("created_at", 0))
        finished = int(raw.get("updated_at", 0)) if done else 0
        from datetime import datetime, timezone
        return Order(str(raw.get("order_id") or raw.get("id")), client, str(raw.get("side", "")).upper(),
                     created_at=datetime.fromtimestamp(created / 1000, timezone.utc) if created else utcnow(),
                     finished_at=datetime.fromtimestamp(finished / 1000, timezone.utc) if finished else (utcnow() if done else None),
                     filled_size=size, filled_price=value / size if size else Decimal(0),
                     fee=max(decimal(raw.get("quote_fee", 0)), decimal(raw.get("quote_ccy_fee", 0))), status=status, done=done,
                     done_reason="" if status.lower() == "filled" else status)

    async def _listen(self) -> None:
        while True:
            try:
                async with websockets.connect("wss://socket.coinex.com/v2/spot", ping_interval=20) as ws:
                    await ws.send(json.dumps({"method": "bbo.subscribe", "params": {"market_list": [self.product_id]}, "id": 1}))
                    await self.exchange.websocket_sign(ws)
                    await ws.send(json.dumps({"method": "order.subscribe", "params": {"market_list": [self.product_id]}, "id": 2}))
                    async for message in ws:
                        data = json.loads(message)
                        if data.get("method") == "bbo.update":
                            book = data["data"]
                            self.publish_price(PriceEvent(decimal(book["best_bid_price"])))
                        elif data.get("method") == "order.update":
                            for raw in data.get("data", []):
                                if raw.get("market") == self.product_id:
                                    self.publish_order(self._parse_order(raw))
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(2)

    async def close(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)


class CoinExExchange(Exchange):
    name = "coinex"

    def __init__(self, credentials: CoinExCredentials) -> None:
        self.credentials, self.http, self.products = credentials, JsonHttp("https://api.coinex.com/v2"), {}

    def _headers(self, prepared: str, timestamp: str) -> dict[str, str]:
        sign = hmac.new(self.credentials.secret.encode(), prepared.encode(), hashlib.sha256).hexdigest()
        return {"X-COINEX-KEY": self.credentials.key, "X-COINEX-SIGN": sign, "X-COINEX-TIMESTAMP": timestamp}

    async def private(self, method: str, path: str, body: dict[str, Any]) -> dict[str, Any]:
        timestamp = str(int(time.time() * 1000))
        if method == "GET":
            from urllib.parse import urlencode
            query = urlencode(body)
            headers = self._headers(f"{method.upper()}{path}?{query}{timestamp}", timestamp)
            raw = await self.http.request(method, path, headers=headers, query=query)
        else:
            # CoinEx signs the exact compact JSON request body, matching the Go implementation.
            compact = json.dumps(body, separators=(",", ":"))
            headers = self._headers(f"{method.upper()}{path}{compact}{timestamp}", timestamp)
            raw = await self.http.request(method, path, headers=headers, body=body)
        if raw.get("code", 0) != 0:
            raise ExchangeError(str(raw))
        return raw

    async def websocket_sign(self, websocket: Any) -> None:
        timestamp = str(int(time.time() * 1000))
        digest = hmac.new(self.credentials.secret.encode(), timestamp.encode(), hashlib.sha256).hexdigest()
        await websocket.send(json.dumps({"method": "server.sign", "params": {"access_id": self.credentials.key, "timestamp": int(timestamp), "signed_str": digest}, "id": 0}))

    async def open_product(self, product_id: str) -> CoinExProduct:
        if product_id in self.products:
            return self.products[product_id]
        raw = await self.http.request("GET", "/spot/market", query=f"market={product_id}")
        data = raw["data"][0]
        product = CoinExProduct(self, product_id, decimal(data["min_amount"]))
        self.products[product_id] = product
        await product.start()
        return product

    async def close(self) -> None:
        await asyncio.gather(*(product.close() for product in self.products.values()), return_exceptions=True)
