from __future__ import annotations

import asyncio
import base64
import json
import secrets
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import websockets
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

from ..models import Order, PriceEvent, decimal, utcnow
from .alpaca import AlpacaPriceFeed
from .base import Exchange, ExchangeError, JsonHttp, Product


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


@dataclass
class CoinbaseCredentials:
    kid: str
    pem: str


class CoinbaseAuth:
    """ES256 JWT signer for Coinbase Advanced Trade REST and WebSocket requests."""

    def __init__(self, credentials: CoinbaseCredentials) -> None:
        self.kid = credentials.kid
        self.key = serialization.load_pem_private_key(credentials.pem.replace("\\n", "\n").encode(), password=None)

    def jwt(self, *, uri: str | None = None) -> str:
        now = int(time.time())
        header = {"alg": "ES256", "typ": "JWT", "kid": self.kid, "nonce": secrets.token_hex(16)}
        claims: dict[str, Any] = {"sub": self.kid, "iss": "cdp", "nbf": now, "exp": now + 120}
        if uri:
            claims["uri"] = uri
        signing_input = f"{_b64(json.dumps(header, separators=(',', ':')).encode())}.{_b64(json.dumps(claims, separators=(',', ':')).encode())}".encode()
        der = self.key.sign(signing_input, __import__("cryptography.hazmat.primitives.asymmetric.ec", fromlist=["ECDSA"]).ECDSA(hashes.SHA256()))
        r, s = decode_dss_signature(der)
        signature = r.to_bytes(32, "big") + s.to_bytes(32, "big")
        return f"{signing_input.decode()}.{_b64(signature)}"


class CoinbaseProduct(Product):
    def __init__(self, exchange: "CoinbaseExchange", product_id: str, minimum_size: Decimal, quote_increment: Decimal,
                 alpaca_prices: AlpacaPriceFeed | None = None) -> None:
        super().__init__("coinbase", product_id, minimum_size)
        self.exchange, self.quote_increment = exchange, decimal(quote_increment)
        self._task: asyncio.Task[None] | None = None
        self._alpaca_prices, self._alpaca_task = alpaca_prices, None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._listen(), name=f"coinbase:{self.product_id}")
        if self._alpaca_prices:
            self._alpaca_task = await self._alpaca_prices.start(self.product_id, "crypto", self.publish_price)

    def _round_price(self, price: Decimal) -> Decimal:
        return decimal(price) - (decimal(price) % self.quote_increment)

    async def _place(self, side: str, client_id: str, size: Decimal, price: Decimal) -> Order:
        if size < self.minimum_size:
            raise ExchangeError(f"{self.product_id}: order size below base_min_size {self.minimum_size}")
        body = {
            "client_order_id": client_id, "product_id": self.product_id, "side": side,
            "order_configuration": {"limit_limit_gtc": {"base_size": str(size), "limit_price": str(self._round_price(price))}},
        }
        payload = await self.exchange.request("POST", "/api/v3/brokerage/orders", body=body)
        success = payload.get("success_response")
        if not success:
            raise ExchangeError(str(payload.get("error_response") or payload))
        return Order(str(success["order_id"]), client_id, side, status="OPEN")

    async def limit_buy(self, client_id: str, size: Decimal, price: Decimal) -> Order:
        return await self._place("BUY", client_id, size, price)

    async def limit_sell(self, client_id: str, size: Decimal, price: Decimal) -> Order:
        return await self._place("SELL", client_id, size, price)

    async def get_order(self, server_id: str) -> Order:
        payload = await self.exchange.request("GET", f"/api/v3/brokerage/orders/historical/{server_id}")
        return self._parse_order(payload["order"])

    async def cancel(self, server_id: str) -> None:
        payload = await self.exchange.request("POST", "/api/v3/brokerage/orders/batch_cancel", body={"order_ids": [server_id]})
        result = (payload.get("results") or [{}])[0]
        if not result.get("success", False) and result.get("failure_reason") != "DUPLICATE_CANCEL_REQUEST":
            raise ExchangeError(str(result))

    def _parse_order(self, raw: dict[str, Any]) -> Order:
        size, value = decimal(raw.get("filled_size", 0)), decimal(raw.get("filled_value", 0))
        status = str(raw.get("status", "OPEN"))
        done = status.upper() in {"FILLED", "CANCELLED", "EXPIRED", "FAILED", "REJECTED"}
        return Order(
            str(raw["order_id"]), str(raw.get("client_order_id", "")), str(raw.get("side", "")).upper(),
            created_at=utcnow(), finished_at=utcnow() if done else None,
            filled_size=size, filled_price=(value / size if size else Decimal(0)),
            fee=decimal(raw.get("total_fees", 0)), status=status, done=done,
            done_reason="" if status.upper() == "FILLED" else status,
        )

    async def _listen(self) -> None:
        """Reconnects a public ticker + authenticated user stream and publishes normalized events."""
        while True:
            try:
                async with websockets.connect("wss://advanced-trade-ws.coinbase.com", ping_interval=20) as ws:
                    await ws.send(json.dumps({"type": "subscribe", "channel": "ticker", "product_ids": [self.product_id], "jwt": self.exchange.auth.jwt()}))
                    await ws.send(json.dumps({"type": "subscribe", "channel": "user", "product_ids": [self.product_id], "jwt": self.exchange.auth.jwt()}))
                    async for message in ws:
                        data = json.loads(message)
                        for event in data.get("events", []):
                            for ticker in event.get("tickers", []):
                                if ticker.get("product_id") == self.product_id:
                                    self.publish_price(PriceEvent(decimal(ticker["price"])))
                            for order in event.get("orders", []):
                                if order.get("product_id") == self.product_id:
                                    self.publish_order(self._parse_order(order))
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(2)

    async def close(self) -> None:
        tasks = [task for task in (self._task, self._alpaca_task) if task]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


class CoinbaseExchange(Exchange):
    name = "coinbase"

    def __init__(self, credentials: CoinbaseCredentials, *, alpaca_prices: AlpacaPriceFeed | None = None) -> None:
        self.auth, self.http, self.products = CoinbaseAuth(credentials), JsonHttp("https://api.coinbase.com"), {}
        self.alpaca_prices = alpaca_prices

    async def request(self, method: str, path: str, *, body: dict[str, Any] | None = None) -> dict[str, Any]:
        token = self.auth.jwt(uri=f"{method.upper()} api.coinbase.com{path}")
        return await self.http.request(method, path, headers={"Authorization": f"Bearer {token}"}, body=body)

    async def open_product(self, product_id: str) -> CoinbaseProduct:
        if product_id in self.products:
            return self.products[product_id]
        raw = (await self.request("GET", f"/api/v3/brokerage/products/{product_id}"))["product"]
        product = CoinbaseProduct(self, product_id, decimal(raw["base_min_size"]), decimal(raw["quote_increment"]), self.alpaca_prices)
        self.products[product_id] = product
        await product.start()
        return product

    async def portfolio(self) -> dict[str, Decimal]:
        """Return the account quantities currently reported by Coinbase."""
        raw = await self.request("GET", "/api/v3/brokerage/accounts")
        balances: dict[str, Decimal] = {}
        for account in raw.get("accounts", []):
            currency = account.get("currency")
            available = decimal((account.get("available_balance") or {}).get("value", 0))
            held = decimal((account.get("hold") or {}).get("value", 0))
            if currency:
                balances[str(currency)] = available + held
        return balances

    async def close(self) -> None:
        await asyncio.gather(*(product.close() for product in self.products.values()), return_exceptions=True)
