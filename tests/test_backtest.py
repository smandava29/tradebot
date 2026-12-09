import tempfile
import unittest
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from tradebot.backtest import Bar, BuyAndHold, SMACrossover, monte_carlo, read_csv, run


class BacktestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.begin = datetime(2026, 1, 1)

    def bars(self, *prices: str) -> list[Bar]:
        return [Bar(self.begin + timedelta(days=index), Decimal(price)) for index, price in enumerate(prices)]

    def test_buy_and_hold_accounts_for_portfolio_return(self) -> None:
        result = run(self.bars("100", "110"), BuyAndHold(), initial_cash=Decimal("1000"))
        self.assertEqual(len(result.fills), 1)
        self.assertEqual(result.final_equity, Decimal("1100"))
        self.assertEqual(result.total_return_pct, Decimal("10"))

    def test_sma_signal_is_filled_on_following_bar_without_lookahead(self) -> None:
        # A cross visible at the third close is only eligible for a fill at
        # the fourth bar. The engine passes only prior bars to the strategy.
        result = run(self.bars("100", "90", "110", "120"), SMACrossover(1, 2), initial_cash=Decimal("1000"))
        self.assertEqual(len(result.fills), 1)
        self.assertEqual(result.fills[0].at, self.begin + timedelta(days=3))
        self.assertEqual(result.fills[0].price, Decimal("120"))

    def test_csv_rejects_missing_required_columns(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "prices.csv"
            path.write_text("time,value\n2026-01-01,100\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                read_csv(path)

    def test_monte_carlo_is_repeatable_with_a_seed(self) -> None:
        bars = self.bars("100", "105", "95", "110", "100")
        first = monte_carlo(bars, BuyAndHold(), simulations=20, seed=7, initial_cash=Decimal("1000"))
        second = monte_carlo(bars, BuyAndHold(), simulations=20, seed=7, initial_cash=Decimal("1000"))
        self.assertEqual(first.return_percentiles, second.return_percentiles)
        self.assertEqual(first.final_equity_percentiles, second.final_equity_percentiles)
