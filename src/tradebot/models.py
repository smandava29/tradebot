from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import uuid4


ZERO = Decimal("0")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def decimal(value: Any) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


class JobStatus(str, Enum):
    PAUSED = "PAUSED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    CANCELED = "CANCELED"
    FAILED = "FAILED"

    @property
    def done(self) -> bool:
        return self in {self.COMPLETED, self.CANCELED, self.FAILED}


@dataclass
class Point:
    size: Decimal
    price: Decimal
    cancel: Decimal

    def __post_init__(self) -> None:
        self.size, self.price, self.cancel = map(decimal, (self.size, self.price, self.cancel))
        if self.size <= ZERO or self.price <= ZERO or self.cancel <= ZERO or self.price == self.cancel:
            raise ValueError("point size, price and cancel must be positive; price and cancel must differ")

    @property
    def side(self) -> str:
        return "BUY" if self.cancel > self.price else "SELL"

    def active(self, ticker: Decimal) -> bool:
        ticker = decimal(ticker)
        # A sell limit is executable at its limit price *or any higher market
        # price*.  Keeping an upper bound at ``self.price`` strands sells when
        # a ticker jumps through the limit price, and also makes an existing
        # sell look ineligible just when it should remain live.
        return self.price <= ticker < self.cancel if self.side == "BUY" else ticker > self.cancel

    @property
    def value(self) -> Decimal:
        return self.size * self.price

    def fee_at(self, pct: Decimal) -> Decimal:
        return self.value * decimal(pct) / Decimal("100")


@dataclass
class Pair:
    buy: Point
    sell: Point

    def __post_init__(self) -> None:
        if self.buy.side != "BUY" or self.sell.side != "SELL":
            raise ValueError("pair requires BUY then SELL points")
        if self.sell.size > self.buy.size:
            raise ValueError("sell size cannot exceed buy size")

    @property
    def margin(self) -> Decimal:
        return self.sell.value - self.buy.value


@dataclass
class Order:
    server_id: str
    client_id: str
    side: str
    created_at: datetime = field(default_factory=utcnow)
    finished_at: datetime | None = None
    filled_size: Decimal = ZERO
    filled_price: Decimal = ZERO
    fee: Decimal = ZERO
    status: str = "PENDING"
    done: bool = False
    done_reason: str = ""

    def merge(self, update: "Order") -> bool:
        # Some E*TRADE single-order responses omit the original client order ID.
        # Server ID remains mandatory; an empty update client ID means "unknown", not mismatch.
        if self.server_id != update.server_id or (update.client_id and self.client_id != update.client_id):
            raise ValueError("order update identity mismatch")
        changed = False
        if update.filled_size > self.filled_size:
            self.filled_size, self.filled_price, changed = update.filled_size, update.filled_price, True
        if update.fee > self.fee:
            self.fee, changed = update.fee, True
        if update.done and not self.done:
            self.done, self.status, self.done_reason, self.finished_at = True, update.status, update.done_reason or update.status, update.finished_at or utcnow()
            changed = True
        return changed


@dataclass
class PriceEvent:
    price: Decimal
    at: datetime = field(default_factory=utcnow)

    def __post_init__(self) -> None:
        self.price = decimal(self.price)


@dataclass
class JobRecord:
    uid: str
    kind: str
    status: JobStatus
    manual: bool
    payload: dict[str, Any]
    updated_at: datetime = field(default_factory=utcnow)

    @classmethod
    def new(cls, kind: str, payload: dict[str, Any], *, manual: bool = False) -> "JobRecord":
        return cls(str(uuid4()), kind, JobStatus.PAUSED, manual, payload)


def json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Point):
        return {"size": str(value.size), "price": str(value.price), "cancel": str(value.cancel)}
    if isinstance(value, Pair):
        return {"buy": json_value(value.buy), "sell": json_value(value.sell)}
    if isinstance(value, Order):
        result = asdict(value)
        return {key: json_value(item) for key, item in result.items()}
    if isinstance(value, dict):
        return {key: json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(item) for item in value]
    return value


def point_from_json(data: dict[str, Any]) -> Point:
    return Point(decimal(data["size"]), decimal(data["price"]), decimal(data["cancel"]))


def pair_from_json(data: dict[str, Any]) -> Pair:
    return Pair(point_from_json(data["buy"]), point_from_json(data["sell"]))


def order_from_json(data: dict[str, Any]) -> Order:
    return Order(
        server_id=data["server_id"], client_id=data["client_id"], side=data["side"],
        created_at=datetime.fromisoformat(data["created_at"]),
        finished_at=datetime.fromisoformat(data["finished_at"]) if data.get("finished_at") else None,
        filled_size=decimal(data.get("filled_size", 0)), filled_price=decimal(data.get("filled_price", 0)),
        fee=decimal(data.get("fee", 0)), status=data.get("status", "PENDING"),
        done=bool(data.get("done")), done_reason=data.get("done_reason", ""),
    )
