import asyncio
import tempfile
import unittest
from decimal import Decimal

from tradebot.exchanges.base import Product
from tradebot.models import Order, Pair, Point, PriceEvent
from tradebot.runner import JobRunner
from tradebot.store import StateStore
from tradebot.strategy import Limiter, Looper


class FakeProduct(Product):
    def __init__(self) -> None:
        super().__init__("fake", "BTC-USD", Decimal("0.001"))
        self.created: list[Order] = []

    async def limit_buy(self, client_id, size, price):
        order = Order(str(len(self.created) + 1), client_id, "BUY", status="OPEN")
        self.created.append(order)
        return order

    async def limit_sell(self, client_id, size, price):
        order = Order(str(len(self.created) + 1), client_id, "SELL", status="OPEN")
        self.created.append(order)
        return order

    async def get_order(self, server_id):
        return next(order for order in self.created if order.server_id == server_id)

    async def cancel(self, server_id):
        order = await self.get_order(server_id)
        order.done, order.status, order.done_reason = True, "CANCELED", "CANCELED"


class FakeExchange:
    def __init__(self, product) -> None:
        self.product = product

    async def open_product(self, product_id):
        assert product_id == self.product.product_id
        return self.product

    async def close(self):
        return None


class StrategyTests(unittest.TestCase):
    def test_limiter_completes_from_order_event(self) -> None:
        async def run() -> None:
            product = FakeProduct()
            limiter = Limiter("00000000-0000-0000-0000-000000000001", "fake", "BTC-USD",
                              Point(Decimal("1"), Decimal("90"), Decimal("95")))
            task = asyncio.create_task(limiter.run(product, lambda: asyncio.sleep(0)))
            await product.prices.put(PriceEvent(Decimal("92")))
            while not product.created:
                await asyncio.sleep(0)
            created = product.created[0]
            await product.orders.put(Order(created.server_id, created.client_id, "BUY",
                                           filled_size=Decimal("1"), filled_price=Decimal("90"),
                                           status="FILLED", done=True))
            await task
            self.assertEqual(limiter.pending_size, 0)
        asyncio.run(run())

    def test_looper_sells_only_after_buy(self) -> None:
        looper = Looper("00000000-0000-0000-0000-000000000002", "fake", "BTC-USD",
                        Pair(Point(1, 90, 95), Point(1, 100, 95)))
        self.assertEqual(looper._next_action(), "BUY")

    def test_runner_persists_completed_job(self) -> None:
        async def run() -> None:
            product = FakeProduct()
            with tempfile.NamedTemporaryFile() as database:
                runner = JobRunner(StateStore(database.name), {"fake": FakeExchange(product)})
                limiter = Limiter("00000000-0000-0000-0000-000000000003", "fake", "BTC-USD", Point(1, 90, 95))
                record = await runner.create(limiter)
                task = runner.tasks[record.uid]
                await product.prices.put(PriceEvent(92))
                while not product.created:
                    await asyncio.sleep(0)
                order = product.created[0]
                await product.orders.put(Order(order.server_id, order.client_id, "BUY", filled_size=Decimal(1), filled_price=Decimal(90), status="FILLED", done=True))
                await task
                self.assertEqual((await runner.store.load(record.uid)).status.value, "COMPLETED")
                await runner.store.close()
        asyncio.run(run())
