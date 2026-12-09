import asyncio
import unittest
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch

from tradebot.compounder import CompoundingAuthorizer
from tradebot.exchanges.base import Product
from tradebot.models import Order, Pair, Point, PriceEvent, utcnow
from tradebot.strategy import Limiter, Looper, Watcher, Waller, strategy_from_payload


class FakeProduct(Product):
    def __init__(self) -> None:
        super().__init__("fake", "BTC-USD", Decimal("0.001"))
        self.created = []
        self.cancelled = []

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
        self.cancelled.append(server_id)
        order.done, order.status, order.done_reason = True, "CANCELED", "CANCELED"


async def wait_until(predicate) -> None:
    for _ in range(1_000):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition did not become true")


class StrategyEdgeTests(unittest.TestCase):
    def test_partial_fill_creates_exact_remainder(self) -> None:
        async def run() -> None:
            product, saves = FakeProduct(), []
            limiter = Limiter("00000000-0000-0000-0000-000000000010", "fake", "BTC-USD", Point(2, 90, 95))
            task = asyncio.create_task(limiter.run(product, lambda: self._save(saves)))
            await product.prices.put(PriceEvent(92))
            await wait_until(lambda: len(product.created) == 1)
            first = product.created[0]
            await product.orders.put(Order(first.server_id, first.client_id, "BUY", filled_size=Decimal(1),
                                           filled_price=Decimal(90), status="FILLED", done=True))
            await wait_until(lambda: limiter.orders[0].done)
            await product.prices.put(PriceEvent(92))
            await wait_until(lambda: len(product.created) == 2)
            self.assertEqual(product.created[1].server_id, "2")
            self.assertEqual(limiter.pending_size, Decimal(1))
            second = product.created[1]
            await product.orders.put(Order(second.server_id, second.client_id, "BUY", filled_size=Decimal(1),
                                           filled_price=Decimal(90), status="FILLED", done=True))
            await task
            self.assertEqual(limiter.pending_size, Decimal(0))
            self.assertGreaterEqual(len(saves), 4)
        asyncio.run(run())

    def test_price_escape_cancels_active_order_after_one_minute(self) -> None:
        async def run() -> None:
            product = FakeProduct()
            limiter = Limiter("00000000-0000-0000-0000-000000000011", "fake", "BTC-USD", Point(1, 90, 95))
            task = asyncio.create_task(limiter.run(product, self._noop))
            await product.prices.put(PriceEvent(92))
            await wait_until(lambda: bool(product.created))
            order = product.created[0]
            # Cancellation timing is based on wall-clock order age, not the
            # timestamp attached to a ticker event.
            order.created_at = utcnow() - timedelta(seconds=61)
            await product.prices.put(PriceEvent(96, order.created_at + timedelta(seconds=61)))
            await wait_until(lambda: bool(product.cancelled))
            self.assertEqual(product.cancelled, [order.server_id])
            self.assertTrue(order.done)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        asyncio.run(run())

    def test_cancel_waits_for_terminal_exchange_state(self) -> None:
        class DelayedCancelProduct(FakeProduct):
            def __init__(self) -> None:
                super().__init__()
                self.cancel_checks = 0

            async def cancel(self, server_id):
                self.cancelled.append(server_id)

            async def get_order(self, server_id):
                current = await super().get_order(server_id)
                if server_id in self.cancelled:
                    self.cancel_checks += 1
                    if self.cancel_checks == 1:
                        return Order(current.server_id, current.client_id, current.side,
                                     created_at=current.created_at, status="OPEN")
                    current.done, current.status, current.done_reason = True, "CANCELED", "CANCELED"
                return current

        async def run() -> None:
            product = DelayedCancelProduct()
            order = Order("delayed", "client", "BUY", status="OPEN")
            product.created.append(order)
            limiter = Limiter("00000000-0000-0000-0000-000000000020", "fake", "BTC-USD", Point(1, 90, 95))
            original_sleep = asyncio.sleep

            async def yield_once(_: float) -> None:
                await original_sleep(0)

            with patch("tradebot.strategy.asyncio.sleep", yield_once):
                await limiter._cancel(product, order)
            self.assertEqual(product.cancel_checks, 2)
            self.assertTrue(order.done)

        asyncio.run(run())

    def test_cancelled_event_wait_leaves_no_orphan_queue_read(self) -> None:
        async def run() -> None:
            product = FakeProduct()
            limiter = Limiter("00000000-0000-0000-0000-000000000021", "fake", "BTC-USD", Point(1, 90, 95))
            task = asyncio.create_task(limiter._next_event(product))
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await product.prices.put(PriceEvent(92))
            self.assertEqual(product.prices.qsize(), 1)

        asyncio.run(run())

    def test_recovery_uses_saved_filled_order_without_new_order(self) -> None:
        async def run() -> None:
            product = FakeProduct()
            complete = Order("old", "client", "BUY", filled_size=Decimal(1), filled_price=Decimal(90),
                             status="FILLED", done=True)
            product.created.append(complete)
            limiter = Limiter("00000000-0000-0000-0000-000000000012", "fake", "BTC-USD", Point(1, 90, 95),
                              orders=[Order("old", "client", "BUY")])
            await limiter.run(product, self._noop)
            self.assertEqual(len(product.created), 1)
            self.assertEqual(limiter.pending_size, 0)
        asyncio.run(run())

    def test_looper_detects_oversold_and_selects_sell_for_inventory(self) -> None:
        pair = Pair(Point(1, 90, 95), Point(1, 100, 95))
        looper = Looper("00000000-0000-0000-0000-000000000013", "fake", "BTC-USD", pair)
        self.assertEqual(looper._next_action(), "BUY")
        looper.buys = [Limiter("00000000-0000-0000-0000-000000000013/buy-000000", "fake", "BTC-USD", pair.buy,
                               orders=[Order("b", "cb", "BUY", filled_size=Decimal(1), done=True)])]
        self.assertEqual(looper._next_action(), "SELL")
        looper.sells = [Limiter("00000000-0000-0000-0000-000000000013/sell-000000", "fake", "BTC-USD", pair.sell,
                                orders=[Order("s", "cs", "SELL", filled_size=Decimal(2), done=True)])]
        self.assertEqual(looper._next_action(), "STOP")

    def test_watcher_only_records_required_price_crossings(self) -> None:
        async def run() -> None:
            product = FakeProduct()
            watcher = Watcher("00000000-0000-0000-0000-000000000014", "fake", "BTC-USD",
                              [Pair(Point(1, 90, 95), Point(1, 100, 95))])
            task = asyncio.create_task(watcher.run(product, self._noop))
            await wait_until(lambda: bool(watcher.buys))
            await product.prices.put(PriceEvent(91))
            await product.prices.put(PriceEvent(89))
            await wait_until(lambda: len(watcher.buys[0]) == 1)
            await product.prices.put(PriceEvent(100))
            self.assertEqual(len(watcher.sells[0]), 0)
            await product.prices.put(PriceEvent(101))
            await wait_until(lambda: len(watcher.sells[0]) == 1)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        asyncio.run(run())

    def test_payload_round_trip_preserves_nested_waller_state(self) -> None:
        pair = Pair(Point(1, 90, 95), Point(1, 100, 95))
        waller = Waller("00000000-0000-0000-0000-000000000015", "fake", "BTC-USD", [pair])
        looper = Looper(waller.uid + "/loop-000000", "fake", "BTC-USD", pair)
        looper.buys.append(Limiter(looper.uid + "/buy-000000", "fake", "BTC-USD", pair.buy,
                                   orders=[Order("order", "client", "BUY", filled_size=Decimal(1), done=True)]))
        waller.loopers.append(looper)
        restored = strategy_from_payload(waller.uid, "Waller", waller.dump())
        self.assertEqual(restored.dump(), waller.dump())

    def test_compounder_uses_completed_sell_proceeds_for_next_buy(self) -> None:
        pair = Pair(Point(1, 100, 105), Point(1, 110, 105))
        buy = Limiter("00000000-0000-0000-0000-000000000016/buy-000000", "fake", "BTC-USD", pair.buy,
                      orders=[Order("buy", "client-buy", "BUY", filled_size=Decimal(1), filled_price=Decimal(100), done=True)])
        sell = Limiter("00000000-0000-0000-0000-000000000016/sell-000000", "fake", "BTC-USD", pair.sell,
                       orders=[Order("sell", "client-sell", "SELL", filled_size=Decimal(1), filled_price=Decimal(110), done=True)])
        permission = CompoundingAuthorizer().authorize_next_buy(pair.buy, [buy], [sell])
        self.assertTrue(permission.permitted)
        self.assertEqual(permission.budget, Decimal(110))
        self.assertEqual(permission.point.price, Decimal(100))
        self.assertEqual(permission.point.size, Decimal("1.1"))

    def test_compounder_rejects_partial_or_unpaired_cycle(self) -> None:
        pair = Pair(Point(1, 100, 105), Point(1, 110, 105))
        partial = Limiter("00000000-0000-0000-0000-000000000017/buy-000000", "fake", "BTC-USD", pair.buy,
                          orders=[Order("buy", "client", "BUY", filled_size=Decimal("0.5"), done=True)])
        permission = CompoundingAuthorizer().authorize_next_buy(pair.buy, [partial], [])
        self.assertFalse(permission.permitted)
        self.assertIn("paired", permission.reason)
        permission = CompoundingAuthorizer().authorize_next_buy(pair.buy, [partial], [partial])
        self.assertFalse(permission.permitted)
        self.assertIn("partial", permission.reason)

    def test_waller_loopers_enable_compounding(self) -> None:
        pair = Pair(Point(1, 100, 105), Point(1, 110, 105))
        waller = Waller("00000000-0000-0000-0000-000000000018", "fake", "BTC-USD", [pair])
        looper = Looper(waller.uid + "/loop-000000", "fake", "BTC-USD", pair, compounding=waller.compounding)
        self.assertTrue(looper.compounding)

    def test_compounding_looper_calls_authorizer_when_creating_next_buy(self) -> None:
        pair = Pair(Point(1, 100, 105), Point(1, 110, 105))
        looper = Looper("00000000-0000-0000-0000-000000000019", "fake", "BTC-USD", pair, compounding=True)
        looper.buys.append(Limiter(looper.uid + "/buy-000000", "fake", "BTC-USD", pair.buy,
                                   orders=[Order("buy", "client-buy", "BUY", filled_size=Decimal(1), filled_price=Decimal(100), done=True)]))
        looper.sells.append(Limiter(looper.uid + "/sell-000000", "fake", "BTC-USD", pair.sell,
                                    orders=[Order("sell", "client-sell", "SELL", filled_size=Decimal(1), filled_price=Decimal(110), done=True)]))
        self.assertEqual(looper._next_action(), "BUY")
        next_buy = looper._new_limiter("BUY")
        self.assertEqual(next_buy.point.size, Decimal("1.1"))
        looper.buys.append(next_buy)
        next_sell = looper._new_limiter("SELL")
        self.assertEqual(next_sell.point.size, Decimal("1.1"))

    @staticmethod
    async def _noop() -> None:
        return None

    @staticmethod
    async def _save(entries) -> None:
        entries.append(utcnow())
