from __future__ import annotations

import asyncio
import json
from abc import ABC, abstractmethod
from decimal import Decimal
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from ..models import Order, PriceEvent, decimal


class ExchangeError(RuntimeError):
    pass


class Product(ABC):
    """The common async contract consumed by the strategy engine."""

    def __init__(self, exchange_name: str, product_id: str, minimum_size: Decimal) -> None:
        self.exchange_name, self.product_id, self.minimum_size = exchange_name, product_id, decimal(minimum_size)
        self.prices: asyncio.Queue[PriceEvent] = asyncio.Queue(maxsize=256)
        self.orders: asyncio.Queue[Order] = asyncio.Queue(maxsize=256)
        self.last_price: PriceEvent | None = None

    def publish_price(self, event: PriceEvent) -> None:
        self.last_price = event
        if self.prices.full():
            self.prices.get_nowait()
        self.prices.put_nowait(event)

    def publish_order(self, order: Order) -> None:
        if self.orders.full():
            self.orders.get_nowait()
        self.orders.put_nowait(order)

    @abstractmethod
    async def limit_buy(self, client_id: str, size: Decimal, price: Decimal) -> Order: ...

    @abstractmethod
    async def limit_sell(self, client_id: str, size: Decimal, price: Decimal) -> Order: ...

    @abstractmethod
    async def get_order(self, server_id: str) -> Order: ...

    @abstractmethod
    async def cancel(self, server_id: str) -> None: ...

    async def close(self) -> None:
        return None


class Exchange(ABC):
    name: str

    @abstractmethod
    async def open_product(self, product_id: str) -> Product: ...

    async def close(self) -> None:
        return None

    async def portfolio(self) -> dict[str, Decimal]:
        """Return available+held quantities by currency when supported.

        An empty mapping means the adapter does not expose an authoritative
        balance endpoint. Consumers must not treat it as a zero balance.
        """
        return {}


class JsonHttp:
    """Small stdlib HTTP client; adapters keep signing and response parsing local."""

    def __init__(self, base_url: str, timeout: float = 20) -> None:
        self.base_url, self.timeout = base_url.rstrip("/"), timeout

    async def request(self, method: str, path: str, *, headers: dict[str, str] | None = None,
                      query: str = "", body: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.base_url}{path}" + (f"?{query}" if query else "")
        payload = json.dumps(body, separators=(",", ":")).encode() if body is not None else None
        request = Request(url, data=payload, method=method.upper())
        request.add_header("Accept", "application/json")
        if payload:
            request.add_header("Content-Type", "application/json")
        for key, value in (headers or {}).items():
            request.add_header(key, value)

        def send() -> dict[str, Any]:
            try:
                with urlopen(request, timeout=self.timeout) as response:
                    return json.loads(response.read().decode())
            except HTTPError as exc:
                message = exc.read().decode(errors="replace")
                raise ExchangeError(f"{method} {path}: HTTP {exc.code}: {message}") from exc

        return await asyncio.to_thread(send)

