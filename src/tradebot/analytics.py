"""Read-only trade ledger and explicitly estimated financial-health metrics."""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal
from typing import Any

from .models import ZERO, decimal


def asset_class(product: str) -> str:
    normalized = product.upper()
    if any(normalized.endswith(separator + quote) for separator in ("-", "/") for quote in ("USD", "USDT", "USDC")):
        return "crypto"
    # CoinEx-style market IDs omit a separator (for example BTCUSDT).
    return "crypto" if any(normalized.endswith(quote) and len(normalized) > len(quote) for quote in ("USDT", "USDC")) else "stock"


def _limiters(kind: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    if kind == "Limiter":
        return [payload]
    if kind == "Looper":
        return [*payload.get("buys", []), *payload.get("sells", [])]
    if kind == "Waller":
        return [limiter for loop in payload.get("loopers", []) for limiter in [*loop.get("buys", []), *loop.get("sells", [])]]
    return []


def trade_events(records: list[Any]) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for record in records:
        for limiter in _limiters(record.kind, record.payload):
            for order in limiter.get("orders", []):
                size = decimal(order.get("filled_size", 0))
                if not order.get("done") or size <= ZERO:
                    continue
                price, fee = decimal(order.get("filled_price", 0)), decimal(order.get("fee", 0))
                events.append({
                    "job": record.uid, "job_type": record.kind, "status": record.status.value,
                    "exchange": limiter.get("exchange", record.payload.get("exchange", "")),
                    "product": limiter.get("product", record.payload.get("product", "")),
                    "asset_class": asset_class(limiter.get("product", record.payload.get("product", ""))),
                    "order_id": order.get("server_id", ""), "side": order.get("side", "").upper(),
                    "size": size, "price": price, "value": size * price, "fee": fee,
                    "at": order.get("finished_at") or order.get("created_at") or "",
                })
    return sorted(events, key=lambda event: event["at"])


def summarize(records: list[Any], *, tax_rate: Decimal = ZERO, prices: dict[tuple[str, str], Decimal] | None = None) -> dict[str, Any]:
    """FIFO estimates from local history; not a tax return or broker statement."""
    prices = prices or {}
    lots: dict[tuple[str, str], list[list[Decimal]]] = defaultdict(list)
    realized_gain = realized_loss = unmatched_sales = ZERO
    events = trade_events(records)
    for event in events:
        key, remaining = (event["exchange"], event["product"]), event["size"]
        if event["side"] == "BUY":
            lots[key].append([remaining, event["value"] + event["fee"]])
            continue
        proceeds = event["value"] - event["fee"]
        cost = ZERO
        while remaining > ZERO and lots[key]:
            quantity, basis = lots[key][0]
            used = min(quantity, remaining)
            allocated = basis * used / quantity
            cost += allocated
            quantity, basis, remaining = quantity - used, basis - allocated, remaining - used
            if quantity == ZERO:
                lots[key].pop(0)
            else:
                lots[key][0] = [quantity, basis]
        if remaining > ZERO:
            unmatched_sales += remaining
            continue
        pnl = proceeds - cost
        if pnl >= ZERO:
            realized_gain += pnl
        else:
            realized_loss += -pnl

    holdings: list[dict[str, Any]] = []
    unrealized = ZERO
    for (exchange, product), entries in lots.items():
        quantity = sum((entry[0] for entry in entries), ZERO)
        basis = sum((entry[1] for entry in entries), ZERO)
        price = prices.get((exchange, product))
        market_value = quantity * price if price is not None else None
        if market_value is not None:
            unrealized += market_value - basis
        holdings.append({"exchange": exchange, "product": product, "asset_class": asset_class(product),
                         "quantity": str(quantity), "cost_basis": str(basis),
                         "last_price": str(price) if price is not None else None,
                         "market_value": str(market_value) if market_value is not None else None})

    net = realized_gain - realized_loss
    return {
        "trades": [{**event, "size": str(event["size"]), "price": str(event["price"]), "value": str(event["value"]), "fee": str(event["fee"])} for event in events],
        "holdings": holdings,
        "financial_health": {
            "basis_method": "FIFO estimate from locally persisted fills",
            "realized_gains": str(realized_gain), "realized_losses": str(realized_loss),
            "net_realized": str(net), "loss_carryforward_estimate": str(max(ZERO, -net)),
            "estimated_tax_rate_pct": str(tax_rate),
            "estimated_tax_liability": str(max(ZERO, net) * tax_rate / Decimal("100")),
            "unrealized_pnl": str(unrealized), "unmatched_sold_quantity": str(unmatched_sales),
            "disclaimer": "Estimate only. It excludes prior-year carryforwards, wash-sale rules, jurisdiction, transfers, and broker tax documents.",
        },
    }
