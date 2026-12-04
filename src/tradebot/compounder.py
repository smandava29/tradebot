"""Safe capital compounding for completed buy/sell looper cycles."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING

from .models import Pair, Point, ZERO

if TYPE_CHECKING:
    from .strategy import Limiter


@dataclass(frozen=True)
class CompoundPermission:
    """Result of deciding whether a looper may start its next compounded buy."""

    permitted: bool
    point: Point | None = None
    budget: Decimal = ZERO
    reason: str = ""


class CompoundingAuthorizer:
    """Authorizes a new buy only after the immediately prior loop is fully settled.

    Capital is the preceding sell's *gross* filled quote value. This deliberately
    follows the requested 100 -> 110 -> next 110 example. If the exchange takes
    fees from quote currency, configure enough available quote balance for the
    next buy fee; fee-net compounding can be added later as an explicit policy.
    """

    @staticmethod
    def _filled_size(limiter: "Limiter") -> Decimal:
        return sum((order.filled_size for order in limiter.orders), ZERO)

    @staticmethod
    def _filled_value(limiter: "Limiter") -> Decimal:
        return sum((order.filled_size * order.filled_price for order in limiter.orders), ZERO)

    @classmethod
    def _is_settled(cls, limiter: "Limiter") -> bool:
        # A limiter may contain several canceled zero-fill orders. They are safe;
        # every retained order must nevertheless be terminal and the aggregate
        # fill must exactly equal the limiter target.
        return bool(limiter.orders) and all(order.done for order in limiter.orders) and cls._filled_size(limiter) == limiter.point.size

    def authorize_next_buy(self, buy_template: Point, buys: list["Limiter"], sells: list["Limiter"]) -> CompoundPermission:
        """Return a safely compounded point, or deny the new buy with a reason."""

        if not buys and not sells:
            return CompoundPermission(True, buy_template, buy_template.value)

        if len(buys) != len(sells):
            return CompoundPermission(False, reason="previous buy/sell cycle is not paired")

        buy, sell = buys[-1], sells[-1]
        if not self._is_settled(buy):
            return CompoundPermission(False, reason="previous buy has an open or partial fill")
        if not self._is_settled(sell):
            return CompoundPermission(False, reason="previous sell has an open or partial fill")

        bought, sold = self._filled_size(buy), self._filled_size(sell)
        if bought != sold:
            return CompoundPermission(False, reason="previous cycle buy and sell quantities do not match")

        budget = self._filled_value(sell)
        if budget <= ZERO:
            return CompoundPermission(False, reason="previous sell has no quote proceeds")

        return CompoundPermission(
            True,
            Point(size=budget / buy_template.price, price=buy_template.price, cancel=buy_template.cancel),
            budget,
        )

