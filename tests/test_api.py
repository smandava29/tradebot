import asyncio
import importlib.util
import json
import tempfile
import unittest

from tradebot.exchanges.base import Product
from tradebot.runner import JobRunner
from tradebot.store import StateStore

ADAPTERS_AVAILABLE = importlib.util.find_spec("cryptography") is not None and importlib.util.find_spec("websockets") is not None


class FakeProduct(Product):
    def __init__(self) -> None:
        from decimal import Decimal
        super().__init__("fake", "BTC-USD", Decimal("0.001"))

    async def limit_buy(self, client_id, size, price):
        raise AssertionError("a paused API loop must not place orders")

    async def limit_sell(self, client_id, size, price):
        raise AssertionError("a paused API loop must not place orders")

    async def get_order(self, server_id):
        raise KeyError(server_id)

    async def cancel(self, server_id):
        return None


class FakeExchange:
    def __init__(self) -> None:
        self.product = FakeProduct()

    async def open_product(self, product_id):
        if product_id != "BTC-USD":
            raise KeyError(product_id)
        return self.product

    async def close(self):
        return None


class FakeWriter:
    def __init__(self) -> None:
        self.data = bytearray()

    def write(self, data) -> None:
        self.data.extend(data)

    async def drain(self) -> None:
        return None

    def close(self) -> None:
        return None

    async def wait_closed(self) -> None:
        return None


@unittest.skipUnless(ADAPTERS_AVAILABLE, "install project dependencies to verify the HTTP service")
class ApiTests(unittest.TestCase):
    def test_http_creates_paused_loop_and_lists_it(self) -> None:
        async def post(handler, path, payload):
            body = json.dumps(payload).encode()
            reader = asyncio.StreamReader()
            reader.feed_data(
                f"POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body
            )
            reader.feed_eof()
            writer = FakeWriter()
            await handler(reader, writer)
            head, raw = bytes(writer.data).split(b"\r\n\r\n", 1)
            return head.decode(), json.loads(raw)

        async def run() -> None:
            from tradebot.app import ApiServer, TradebotApp

            with tempfile.NamedTemporaryFile() as database:
                store = StateStore(database.name)
                app = TradebotApp(JobRunner(store, {"fake": FakeExchange()}))
                handler = ApiServer(app).handler
                try:
                    status, created = await post(handler, "/trader/loop", {
                        "exchange": "fake", "product": "BTC-USD", "pause": True,
                        "buy": {"size": "1", "price": "90", "cancel": "95"},
                        "sell": {"size": "1", "price": "100", "cancel": "95"},
                    })
                    self.assertIn("200 OK", status)
                    status, jobs = await post(handler, "/trader/jobs", {})
                    self.assertIn("200 OK", status)
                    self.assertEqual(len(jobs), 1)
                    self.assertEqual(jobs[0]["uid"], created["uid"])
                    self.assertEqual(jobs[0]["state"], "PAUSED")
                    self.assertTrue(jobs[0]["manual"])
                finally:
                    await store.close()
        asyncio.run(run())
