"""Alpaca market-data websocket feed used alongside venue-native prices."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Callable

import websockets

from ..models import PriceEvent, decimal


@dataclass(frozen=True)
class AlpacaCredentials:
    key: str
    secret: str
    stock_feed: str = "iex"
    crypto_feed: str = "us"


class AlpacaPriceFeed:
    """A reconnecting, read-only source for US equity and crypto trades."""

    def __init__(self, credentials: AlpacaCredentials) -> None:
        self.credentials = credentials

    @staticmethod
    def _symbol(product_id: str, asset_class: str) -> str:
        if asset_class == "stock":
            return product_id
        if "/" in product_id:
            return product_id
        if "-" in product_id:
            base, quote = product_id.split("-", 1)
            return f"{base}/{quote}"
        for quote in ("USDT", "USDC", "USD"):
            if product_id.endswith(quote):
                return f"{product_id[:-len(quote)]}/{quote}"
        return product_id

    async def start(self, product_id: str, asset_class: str, publish: Callable[[PriceEvent], None]) -> asyncio.Task[None]:
        return asyncio.create_task(self._listen(product_id, asset_class, publish), name=f"alpaca:{product_id}")

    async def _listen(self, product_id: str, asset_class: str, publish: Callable[[PriceEvent], None]) -> None:
        symbol = self._symbol(product_id, asset_class)
        endpoint = (
            f"wss://stream.data.alpaca.markets/v1beta3/crypto/{self.credentials.crypto_feed}"
            if asset_class == "crypto"
            else f"wss://stream.data.alpaca.markets/v2/{self.credentials.stock_feed}"
        )
        while True:
            try:
                async with websockets.connect(endpoint, ping_interval=20) as ws:
                    await ws.send(json.dumps({"action": "auth", "key": self.credentials.key, "secret": self.credentials.secret}))
                    await ws.send(json.dumps({"action": "subscribe", "trades": [symbol]}))
                    async for message in ws:
                        for item in json.loads(message):
                            if item.get("T") == "t" and item.get("S") == symbol and "p" in item:
                                publish(PriceEvent(decimal(item["p"])))
            except asyncio.CancelledError:
                raise
            except Exception:
                # This is a supplemental source. A reconnect failure must not
                # take the venue-native product stream down.
                await asyncio.sleep(2)
