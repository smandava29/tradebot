"""Deterministic, offline long-only strategy backtesting.

The engine consumes CSV bars and never opens an exchange connection. Strategies
produce a target fraction of equity to hold; orders are filled at the next bar
price with configurable adverse slippage and fees.
"""

from __future__ import annotations

import csv
import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import mean, pstdev
from typing import Protocol

from .models import ZERO, decimal


@dataclass(frozen=True)
class Bar:
    at: datetime
    price: Decimal

    def __post_init__(self) -> None:
        if self.price <= ZERO:
            raise ValueError("bar price must be positive")


@dataclass(frozen=True)
class Fill:
    at: datetime
    side: str
    size: Decimal
    price: Decimal
    fee: Decimal
    reason: str

    @property
    def value(self) -> Decimal:
        return self.size * self.price


class Strategy(Protocol):
    name: str

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]: ...


def _moving_average(prices: list[Decimal], kind: str, *, period: int | None = None) -> Decimal:
    if not prices:
        raise ValueError("moving average needs at least one price")
    if kind == "sma":
        return sum(prices, ZERO) / len(prices)
    if kind == "ema":
        alpha = Decimal("2") / Decimal((period or len(prices)) + 1)
        value = prices[0]
        for price in prices[1:]:
            value = alpha * price + (Decimal("1") - alpha) * value
        return value
    raise ValueError(f"unsupported moving-average type {kind!r}")


@dataclass(frozen=True)
class BuyAndHold:
    name: str = "buy-hold"

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]:
        return Decimal("1"), "buy and hold"


@dataclass(frozen=True)
class SMACrossover:
    fast_window: int = 20
    slow_window: int = 50
    name: str = "sma"

    def __post_init__(self) -> None:
        if self.fast_window <= 0 or self.slow_window <= self.fast_window:
            raise ValueError("SMA windows must be positive and slow_window must exceed fast_window")

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]:
        if len(history) < self.slow_window:
            return ZERO, "SMA warmup"
        fast = sum((bar.price for bar in history[-self.fast_window:]), ZERO) / self.fast_window
        slow = sum((bar.price for bar in history[-self.slow_window:]), ZERO) / self.slow_window
        return (Decimal("1"), "fast SMA above slow SMA") if fast > slow else (ZERO, "fast SMA below slow SMA")


@dataclass(frozen=True)
class EMACrossover:
    fast_window: int = 20
    slow_window: int = 50
    name: str = "ema"

    def __post_init__(self) -> None:
        if self.fast_window <= 0 or self.slow_window <= self.fast_window:
            raise ValueError("EMA windows must be positive and slow_window must exceed fast_window")

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]:
        if len(history) < self.slow_window:
            return ZERO, "EMA warmup"
        # EMA uses all available prior bars to preserve its previous state; no
        # current bar is included, so the signal remains look-ahead safe.
        prices = [bar.price for bar in history]
        fast = _moving_average(prices, "ema", period=self.fast_window)
        slow = _moving_average(prices, "ema", period=self.slow_window)
        return (Decimal("1"), "fast EMA above slow EMA") if fast > slow else (ZERO, "fast EMA below slow EMA")


@dataclass(frozen=True)
class MeanReversion:
    window: int = 20
    entry_z: Decimal = Decimal("1")
    exit_z: Decimal = Decimal("0")
    name: str = "mean-reversion"

    def __post_init__(self) -> None:
        if self.window < 2 or self.entry_z <= ZERO or self.exit_z < ZERO:
            raise ValueError("mean-reversion window must be at least two and z thresholds must be non-negative")

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]:
        if len(history) < self.window:
            return ZERO, "mean-reversion warmup"
        values = [float(bar.price) for bar in history[-self.window:]]
        deviation = pstdev(values)
        if deviation == 0:
            return ZERO, "flat price history"
        z_score = Decimal(str((values[-1] - mean(values)) / deviation))
        if z_score <= -self.entry_z:
            return Decimal("1"), f"z-score {z_score:.3f} below entry"
        if z_score >= -self.exit_z:
            return ZERO, f"z-score {z_score:.3f} above exit"
        # Keep the previously selected side in the neutral band. The engine
        # exposes it by accepting the last requested target below.
        return Decimal("-1"), f"z-score {z_score:.3f} neutral"


@dataclass(frozen=True)
class RSI:
    period: int = 14
    oversold: Decimal = Decimal("30")
    overbought: Decimal = Decimal("70")
    name: str = "rsi"

    def __post_init__(self) -> None:
        if self.period <= 0 or not (ZERO <= self.oversold < self.overbought <= Decimal("100")):
            raise ValueError("RSI period must be positive and thresholds must satisfy 0 <= oversold < overbought <= 100")

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]:
        if len(history) < self.period + 1:
            return ZERO, "RSI warmup"
        changes = [history[index].price - history[index - 1].price for index in range(len(history) - self.period, len(history))]
        gains = sum((change for change in changes if change > ZERO), ZERO) / self.period
        losses = sum((-change for change in changes if change < ZERO), ZERO) / self.period
        rsi = Decimal("100") if losses == ZERO else Decimal("100") - Decimal("100") / (Decimal("1") + gains / losses)
        if rsi <= self.oversold:
            return Decimal("1"), f"RSI {rsi:.2f} below oversold"
        if rsi >= self.overbought:
            return ZERO, f"RSI {rsi:.2f} above overbought"
        return Decimal("-1"), f"RSI {rsi:.2f} neutral"


@dataclass(frozen=True)
class BollingerBands:
    window: int = 20
    deviations: Decimal = Decimal("2")
    name: str = "bollinger"

    def __post_init__(self) -> None:
        if self.window < 2 or self.deviations <= ZERO:
            raise ValueError("Bollinger window must be at least two and deviations must be positive")

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]:
        if len(history) < self.window:
            return ZERO, "Bollinger warmup"
        values = [float(bar.price) for bar in history[-self.window:]]
        middle, spread = Decimal(str(mean(values))), Decimal(str(pstdev(values))) * self.deviations
        last = history[-1].price
        if spread == ZERO:
            return Decimal("-1"), "flat Bollinger window"
        if last <= middle - spread:
            return Decimal("1"), "price at or below lower Bollinger band"
        if last >= middle + spread:
            return ZERO, "price at or above upper Bollinger band"
        return Decimal("-1"), "price within Bollinger bands"


@dataclass(frozen=True)
class Breakout:
    window: int = 20
    name: str = "breakout"

    def __post_init__(self) -> None:
        if self.window < 2:
            raise ValueError("breakout window must be at least two")

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]:
        if len(history) < self.window + 1:
            return ZERO, "breakout warmup"
        previous = [bar.price for bar in history[-self.window - 1:-1]]
        last = history[-1].price
        if last > max(previous):
            return Decimal("1"), "price broke above rolling high"
        if last < min(previous):
            return ZERO, "price broke below rolling low"
        return Decimal("-1"), "inside breakout range"


@dataclass(frozen=True)
class Momentum:
    lookback: int = 20
    entry_pct: Decimal = Decimal("0")
    exit_pct: Decimal = Decimal("0")
    name: str = "momentum"

    def __post_init__(self) -> None:
        if self.lookback <= 0 or self.exit_pct > self.entry_pct:
            raise ValueError("momentum lookback must be positive and exit_pct cannot exceed entry_pct")

    def target_fraction(self, history: list[Bar]) -> tuple[Decimal, str]:
        if len(history) < self.lookback + 1:
            return ZERO, "momentum warmup"
        change = (history[-1].price / history[-self.lookback - 1].price - Decimal("1")) * Decimal("100")
        if change >= self.entry_pct:
            return Decimal("1"), f"momentum {change:.2f}% above entry"
        if change <= self.exit_pct:
            return ZERO, f"momentum {change:.2f}% below exit"
        return Decimal("-1"), f"momentum {change:.2f}% neutral"


@dataclass
class BacktestResult:
    strategy: str
    initial_cash: Decimal
    final_cash: Decimal
    final_position: Decimal
    final_equity: Decimal
    total_return_pct: Decimal
    max_drawdown_pct: Decimal
    sharpe_ratio: Decimal | None
    bars: int
    fills: list[Fill] = field(default_factory=list)
    equity_curve: list[tuple[datetime, Decimal]] = field(default_factory=list)

    def as_dict(self) -> dict[str, object]:
        return {
            "strategy": self.strategy, "initial_cash": str(self.initial_cash), "final_cash": str(self.final_cash),
            "final_position": str(self.final_position), "final_equity": str(self.final_equity),
            "total_return_pct": str(self.total_return_pct), "max_drawdown_pct": str(self.max_drawdown_pct),
            "sharpe_ratio": str(self.sharpe_ratio) if self.sharpe_ratio is not None else None, "bars": self.bars,
            "fills": [{"at": fill.at.isoformat(), "side": fill.side, "size": str(fill.size), "price": str(fill.price),
                       "value": str(fill.value), "fee": str(fill.fee), "reason": fill.reason} for fill in self.fills],
            "equity_curve": [{"at": at.isoformat(), "equity": str(equity)} for at, equity in self.equity_curve],
        }


@dataclass(frozen=True)
class MonteCarloResult:
    simulations: int
    horizon_bars: int
    probability_of_loss_pct: Decimal
    return_percentiles: dict[str, Decimal]
    final_equity_percentiles: dict[str, Decimal]
    value_at_risk_95_pct: Decimal
    conditional_value_at_risk_95_pct: Decimal
    seed: int | None

    def as_dict(self) -> dict[str, object]:
        return {
            "simulations": self.simulations, "horizon_bars": self.horizon_bars,
            "probability_of_loss_pct": str(self.probability_of_loss_pct),
            "return_percentiles": {key: str(value) for key, value in self.return_percentiles.items()},
            "final_equity_percentiles": {key: str(value) for key, value in self.final_equity_percentiles.items()},
            "value_at_risk_95_pct": str(self.value_at_risk_95_pct),
            "conditional_value_at_risk_95_pct": str(self.conditional_value_at_risk_95_pct), "seed": self.seed,
            "method": "bootstrap resampling of historical simple returns; not a forecast",
        }


def read_csv(path: str | Path, *, timestamp_column: str = "timestamp", price_column: str = "close") -> list[Bar]:
    """Read timestamped close prices from a CSV file in chronological order."""
    with Path(path).open(newline="", encoding="utf-8") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames or timestamp_column not in reader.fieldnames or price_column not in reader.fieldnames:
            raise ValueError(f"CSV must include {timestamp_column!r} and {price_column!r} columns")
        bars = [Bar(datetime.fromisoformat(row[timestamp_column].replace("Z", "+00:00")), decimal(row[price_column])) for row in reader]
    if len(bars) < 2:
        raise ValueError("at least two price bars are required")
    if any(right.at <= left.at for left, right in zip(bars, bars[1:])):
        raise ValueError("CSV timestamps must be strictly increasing")
    return bars


def make_strategy(name: str, *, fast_window: int = 20, slow_window: int = 50, window: int = 20,
                  entry_z: Decimal = Decimal("1"), exit_z: Decimal = ZERO, rsi_period: int = 14,
                  rsi_oversold: Decimal = Decimal("30"), rsi_overbought: Decimal = Decimal("70"),
                  band_deviations: Decimal = Decimal("2"), breakout_window: int = 20,
                  momentum_lookback: int = 20, momentum_entry_pct: Decimal = ZERO,
                  momentum_exit_pct: Decimal = ZERO) -> Strategy:
    if name == "buy-hold":
        return BuyAndHold()
    if name == "sma":
        return SMACrossover(fast_window, slow_window)
    if name == "ema":
        return EMACrossover(fast_window, slow_window)
    if name == "mean-reversion":
        return MeanReversion(window, decimal(entry_z), decimal(exit_z))
    if name == "rsi":
        return RSI(rsi_period, decimal(rsi_oversold), decimal(rsi_overbought))
    if name == "bollinger":
        return BollingerBands(window, decimal(band_deviations))
    if name == "breakout":
        return Breakout(breakout_window)
    if name == "momentum":
        return Momentum(momentum_lookback, decimal(momentum_entry_pct), decimal(momentum_exit_pct))
    raise ValueError(f"unsupported strategy {name!r}")


def _percentile(values: list[Decimal], percentile: int) -> Decimal:
    if not values:
        raise ValueError("cannot calculate a percentile of no values")
    values = sorted(values)
    position = Decimal(len(values) - 1) * Decimal(percentile) / Decimal("100")
    lower, upper = int(position), math.ceil(float(position))
    if lower == upper:
        return values[lower]
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


def monte_carlo(bars: list[Bar], strategy: Strategy, *, simulations: int = 1_000, horizon_bars: int | None = None,
                initial_cash: Decimal = Decimal("10000"), fee_pct: Decimal = ZERO, slippage_bps: Decimal = ZERO,
                periods_per_year: int = 365, seed: int | None = None) -> MonteCarloResult:
    """Bootstrap price paths from observed returns and backtest each path.

    Returns are sampled independently with replacement. This is useful for
    stress-testing assumptions, but deliberately makes no claim about future
    market distributions, serial correlation, or regime changes.
    """
    if simulations <= 0:
        raise ValueError("simulations must be positive")
    if len(bars) < 2:
        raise ValueError("at least two source bars are required")
    horizon = horizon_bars or len(bars)
    if horizon < 2:
        raise ValueError("horizon_bars must be at least two")
    source_returns = [right.price / left.price - Decimal("1") for left, right in zip(bars, bars[1:])]
    interval = bars[1].at - bars[0].at
    if interval <= timedelta(0):
        raise ValueError("bars must be chronologically ordered")
    generator = random.Random(seed)
    returns: list[Decimal] = []
    equities: list[Decimal] = []
    initial_cash = decimal(initial_cash)
    for _ in range(simulations):
        synthetic = [Bar(bars[0].at, bars[0].price)]
        for index in range(1, horizon):
            sampled = generator.choice(source_returns)
            synthetic.append(Bar(bars[0].at + interval * index, synthetic[-1].price * (Decimal("1") + sampled)))
        outcome = run(synthetic, strategy, initial_cash=initial_cash, fee_pct=fee_pct,
                      slippage_bps=slippage_bps, periods_per_year=periods_per_year)
        returns.append(outcome.total_return_pct)
        equities.append(outcome.final_equity)
    p5 = _percentile(returns, 5)
    tail = [value for value in returns if value <= p5]
    return MonteCarloResult(
        simulations, horizon, Decimal(sum(value < ZERO for value in returns)) * Decimal("100") / simulations,
        {f"p{point}": _percentile(returns, point) for point in (5, 25, 50, 75, 95)},
        {f"p{point}": _percentile(equities, point) for point in (5, 25, 50, 75, 95)},
        max(ZERO, -p5), max(ZERO, -(sum(tail, ZERO) / len(tail))), seed,
    )


def run(bars: list[Bar], strategy: Strategy, *, initial_cash: Decimal = Decimal("10000"),
        fee_pct: Decimal = ZERO, slippage_bps: Decimal = ZERO, periods_per_year: int = 365) -> BacktestResult:
    """Run an all-cash/all-asset, no-leverage simulation.

    A strategy sees only prior bars. Its requested allocation is then filled at
    the current bar, avoiding a same-close look-ahead assumption.
    """
    initial_cash, fee_pct, slippage_bps = decimal(initial_cash), decimal(fee_pct), decimal(slippage_bps)
    if initial_cash <= ZERO or fee_pct < ZERO or slippage_bps < ZERO:
        raise ValueError("initial cash must be positive; fees and slippage cannot be negative")
    if fee_pct >= Decimal("100") or slippage_bps >= Decimal("10000"):
        raise ValueError("fee percentage must be below 100 and slippage must be below 10,000 bps")
    if periods_per_year <= 0:
        raise ValueError("periods_per_year must be positive")
    cash, position, target = initial_cash, ZERO, ZERO
    fills: list[Fill] = []
    curve: list[tuple[datetime, Decimal]] = []
    history: list[Bar] = []
    fee_rate, slip_rate = fee_pct / Decimal("100"), slippage_bps / Decimal("10000")

    for bar in bars:
        requested, reason = strategy.target_fraction(history)
        if requested >= ZERO:
            target = min(Decimal("1"), requested)
        equity = cash + position * bar.price
        target_value = equity * target
        current_value = position * bar.price
        difference = target_value - current_value
        if difference > ZERO and cash > ZERO:
            price = bar.price * (Decimal("1") + slip_rate)
            affordable = cash / (price * (Decimal("1") + fee_rate))
            size = min(difference / price, affordable)
            if size > ZERO:
                value, fee = size * price, size * price * fee_rate
                cash, position = cash - value - fee, position + size
                fills.append(Fill(bar.at, "BUY", size, price, fee, reason))
        elif difference < ZERO and position > ZERO:
            price = bar.price * (Decimal("1") - slip_rate)
            size = min((-difference) / price, position)
            if size > ZERO:
                value, fee = size * price, size * price * fee_rate
                cash, position = cash + value - fee, position - size
                fills.append(Fill(bar.at, "SELL", size, price, fee, reason))
        equity = cash + position * bar.price
        curve.append((bar.at, equity))
        history.append(bar)

    final_equity = curve[-1][1]
    returns = [float(current / previous - Decimal("1")) for (_, previous), (_, current) in zip(curve, curve[1:]) if previous != ZERO]
    sharpe = None
    if len(returns) > 1 and pstdev(returns) > 0:
        sharpe = decimal(mean(returns) / pstdev(returns) * math.sqrt(periods_per_year))
    peak, max_drawdown = curve[0][1], ZERO
    for _, equity in curve:
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, (peak - equity) * Decimal("100") / peak if peak else ZERO)
    return BacktestResult(strategy.name, initial_cash, cash, position, final_equity,
                          (final_equity / initial_cash - Decimal("1")) * Decimal("100"), max_drawdown,
                          sharpe, len(bars), fills, curve)
