from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any
from urllib.parse import quote, urlencode

from ..models import Order, PriceEvent, decimal, utcnow
from .alpaca import AlpacaPriceFeed
from .base import Exchange, ExchangeError, JsonHttp, Product


@dataclass
class ETradeCredentials:
    consumer_key: str
    consumer_secret: str
    access_token: str
    access_token_secret: str
    account_id_key: str
    sandbox: bool = False


def oauth_escape(value: str) -> str:
    return quote(str(value), safe="~-._")


class ETradeExchange(Exchange):
    """E*TRADE OAuth 1.0a adapter; prices/orders use conservative polling."""

    name = "etrade"

    def __init__(self, credentials: ETradeCredentials, poll_seconds: float = 2, *, alpaca_prices: AlpacaPriceFeed | None = None) -> None:
        self.credentials, self.poll_seconds, self.products = credentials, poll_seconds, {}
        self.alpaca_prices = alpaca_prices
        host = "https://apisb.etrade.com" if credentials.sandbox else "https://api.etrade.com"
        self.http = JsonHttp(host)

    def _authorization(self, method: str, path: str, query: dict[str, str] | None = None) -> str:
        oauth = {
            "oauth_consumer_key": self.credentials.consumer_key, "oauth_nonce": hashlib.sha256(f"{time.time_ns()}".encode()).hexdigest(),
            "oauth_signature_method": "HMAC-SHA1", "oauth_timestamp": str(int(time.time())),
            "oauth_token": self.credentials.access_token, "oauth_version": "1.0",
        }
        parameters = {**(query or {}), **oauth}
        normalized = "&".join(f"{oauth_escape(key)}={oauth_escape(parameters[key])}" for key in sorted(parameters))
        base = "&".join([method.upper(), oauth_escape(self.http.base_url + path), oauth_escape(normalized)])
        key = f"{oauth_escape(self.credentials.consumer_secret)}&{oauth_escape(self.credentials.access_token_secret)}"
        signature = base64.b64encode(hmac.new(key.encode(), base.encode(), hashlib.sha1).digest()).decode()
        oauth["oauth_signature"] = signature
        return "OAuth " + ", ".join(f'{key}="{oauth_escape(value)}"' for key, value in sorted(oauth.items()))

    async def request(self, method: str, path: str, *, query: dict[str, str] | None = None, body: dict[str, Any] | None = None) -> dict[str, Any]:
        query = query or {}
        return await self.http.request(method, path, headers={"Authorization": self._authorization(method, path, query)}, query=urlencode(query), body=body)

    async def open_product(self, product_id: str) -> "ETradeProduct":
        if product_id not in self.products:
            product = ETradeProduct(self, product_id, self.alpaca_prices)
            self.products[product_id] = product
            await product.start()
        return self.products[product_id]

    async def close(self) -> None:
        await asyncio.gather(*(product.close() for product in self.products.values()), return_exceptions=True)


class ETradeProduct(Product):
    """US equity/ETF limit-order product. E*TRADE does not expose the crypto spot contract."""

    def __init__(self, exchange: ETradeExchange, symbol: str, alpaca_prices: AlpacaPriceFeed | None = None) -> None:
        super().__init__("etrade", symbol, Decimal("1"))
        self.exchange, self._task, self._order_tasks, self._server_clients = exchange, None, {}, {}
        self._alpaca_prices, self._alpaca_task = alpaca_prices, None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._poll_prices(), name=f"etrade:{self.product_id}")
        if self._alpaca_prices:
            self._alpaca_task = await self._alpaca_prices.start(self.product_id, "stock", self.publish_price)

    def _order_details(self, side: str, size: Decimal, price: Decimal) -> list[dict[str, Any]]:
        action = "BUY" if side == "BUY" else "SELL"
        return [{"allOrNone": False, "priceType": "LIMIT", "orderTerm": "GOOD_FOR_DAY",
                "marketSession": "REGULAR", "limitPrice": str(price),
                "Instrument": [{"Product": {"securityType": "EQ", "symbol": self.product_id},
                                "orderAction": action, "quantityType": "QUANTITY", "quantity": int(size)}]}]

    async def _place(self, side: str, client_id: str, size: Decimal, price: Decimal) -> Order:
        root = f"/v1/accounts/{self.exchange.credentials.account_id_key}/orders"
        details = self._order_details(side, size, price)
        preview = await self.exchange.request("POST", root + "/preview", body={"PreviewOrderRequest": {
            "clientOrderId": client_id, "orderType": "EQ", "Order": details}})
        preview_id = preview["PreviewOrderResponse"]["PreviewIds"][0]["previewId"]
        raw = await self.exchange.request("POST", root + "/place", body={"PlaceOrderRequest": {
            "clientOrderId": client_id, "orderType": "EQ", "PreviewIds": [{"previewId": preview_id}], "Order": details}})
        data = raw["PlaceOrderResponse"]["OrderIds"][0]
        order = Order(str(data["orderId"]), client_id, side, status="OPEN")
        self._server_clients[order.server_id] = client_id
        self._order_tasks[order.server_id] = asyncio.create_task(self._poll_order(order.server_id))
        return order

    async def limit_buy(self, client_id: str, size: Decimal, price: Decimal) -> Order:
        return await self._place("BUY", client_id, size, price)

    async def limit_sell(self, client_id: str, size: Decimal, price: Decimal) -> Order:
        return await self._place("SELL", client_id, size, price)

    async def get_order(self, server_id: str) -> Order:
        path = f"/v1/accounts/{self.exchange.credentials.account_id_key}/orders/{server_id}"
        raw = await self.exchange.request("GET", path)
        item = raw["OrderDetail"]
        status = str(item["status"])
        done = status.upper() in {"EXECUTED", "CANCELLED", "REJECTED", "EXPIRED"}
        executed = item.get("executedOrder") or {}
        size, price = decimal(executed.get("quantity", 0)), decimal(executed.get("price", 0))
        return Order(server_id, self._server_clients.get(server_id, ""), str(item.get("orderAction", "")).upper(),
                     filled_size=size, filled_price=price, status=status, done=done,
                     finished_at=utcnow() if done else None, done_reason="" if status.upper() == "EXECUTED" else status)

    async def cancel(self, server_id: str) -> None:
        path = f"/v1/accounts/{self.exchange.credentials.account_id_key}/orders/cancel"
        await self.exchange.request("PUT", path, body={"CancelOrderRequest": {"orderId": int(server_id)}})

    async def _poll_order(self, server_id: str) -> None:
        """E*TRADE has no product order stream, so normalize its poll loop into order updates."""
        while True:
            try:
                order = await self.get_order(server_id)
                self.publish_order(order)
                if order.done:
                    return
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            await asyncio.sleep(self.exchange.poll_seconds)

    async def _poll_prices(self) -> None:
        while True:
            try:
                raw = await self.exchange.request("GET", f"/v1/market/quote/{self.product_id}.json")
                quote_data = raw["QuoteResponse"]["QuoteData"][0]
                quote = quote_data.get("All") or quote_data
                self.publish_price(PriceEvent(decimal(quote["lastTrade"])))
                await asyncio.sleep(self.exchange.poll_seconds)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(self.exchange.poll_seconds)

    async def close(self) -> None:
        tasks = [task for task in [self._task, self._alpaca_task, *self._order_tasks.values()] if task]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
