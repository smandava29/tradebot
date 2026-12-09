import unittest
from decimal import Decimal

from tradebot.analytics import asset_class, summarize
from tradebot.app import grid_pairs
from tradebot.models import JobRecord, JobStatus, Order, Pair, Point


class ModelAndGridTests(unittest.TestCase):
    def test_point_derives_side_and_activation_corridor(self) -> None:
        buy, sell = Point("2", "90", "95"), Point("2", "100", "95")
        self.assertEqual(buy.side, "BUY")
        self.assertTrue(buy.active(Decimal("90")))
        self.assertTrue(buy.active(Decimal("94.999")))
        self.assertFalse(buy.active(Decimal("95")))
        self.assertEqual(sell.side, "SELL")
        self.assertTrue(sell.active(Decimal("95.001")))
        self.assertTrue(sell.active(Decimal("100")))
        self.assertTrue(sell.active(Decimal("150")))
        self.assertFalse(sell.active(Decimal("95")))

    def test_invalid_points_and_pairs_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Point(1, 100, 100)
        with self.assertRaises(ValueError):
            Pair(Point(1, 90, 95), Point(2, 100, 95))

    def test_order_merge_treats_empty_client_id_as_unknown(self) -> None:
        current = Order("server-1", "client-1", "BUY")
        update = Order("server-1", "", "BUY", filled_size=Decimal("1"), filled_price=Decimal("90"),
                       status="FILLED", done=True)
        self.assertTrue(current.merge(update))
        self.assertEqual(current.client_id, "client-1")
        self.assertTrue(current.done)
        with self.assertRaises(ValueError):
            current.merge(Order("server-2", "client-1", "BUY"))

    def test_grid_fee_adjustment_retains_requested_margin(self) -> None:
        pairs = grid_pairs(begin=Decimal("90"), end=Decimal("100"), interval=Decimal("5"),
                           size=Decimal("2"), profit_margin=Decimal("3"),
                           cancel_offset=Decimal("1"), fee_pct=Decimal("0.25"))
        self.assertEqual(len(pairs), 2)
        for pair in pairs:
            net_margin = pair.sell.value - pair.sell.fee_at(Decimal("0.25")) - pair.buy.value - pair.buy.fee_at(Decimal("0.25"))
            self.assertEqual(net_margin, Decimal("3"))
            self.assertGreater(pair.sell.price, pair.buy.price)

    def test_grid_rejects_empty_range(self) -> None:
        with self.assertRaises(ValueError):
            grid_pairs(begin=Decimal("100"), end=Decimal("100"), interval=Decimal("1"),
                       size=Decimal("1"), profit_margin=Decimal("1"), cancel_offset=Decimal("1"))

    def test_dashboard_fifo_tax_estimate_and_crypto_classification(self) -> None:
        payload = {
            "exchange": "coinbase", "product": "BTC-USD", "pair": {},
            "buys": [{"exchange": "coinbase", "product": "BTC-USD", "orders": [{
                "server_id": "buy", "side": "BUY", "done": True, "filled_size": "1", "filled_price": "100",
                "fee": "1", "created_at": "2026-01-01T00:00:00+00:00", "finished_at": "2026-01-01T00:00:00+00:00",
            }]}],
            "sells": [{"exchange": "coinbase", "product": "BTC-USD", "orders": [{
                "server_id": "sell", "side": "SELL", "done": True, "filled_size": "1", "filled_price": "110",
                "fee": "1", "created_at": "2026-01-02T00:00:00+00:00", "finished_at": "2026-01-02T00:00:00+00:00",
            }]}],
        }
        record = JobRecord("job", "Looper", JobStatus.COMPLETED, False, payload)
        result = summarize([record], tax_rate=Decimal("20"))
        self.assertEqual(asset_class("BTCUSDT"), "crypto")
        self.assertEqual(result["financial_health"]["net_realized"], "8")
        self.assertEqual(result["financial_health"]["estimated_tax_liability"], "1.6")

