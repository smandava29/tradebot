from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Awaitable, Callable
from uuid import UUID, uuid5

from .compounder import CompoundingAuthorizer
from .exchanges.base import Product
from .models import Order, Pair, Point, PriceEvent, ZERO, decimal, json_value, order_from_json, pair_from_json, point_from_json, utcnow

Save = Callable[[], Awaitable[None]]


@dataclass
class Limiter:
    """One cancellation-aware point; the only strategy that contacts an exchange."""

    uid: str
    exchange: str
    product: str
    point: Point
    client_seed: str | None = None
    offset: int = 0
    orders: list[Order] = field(default_factory=list)

    @classmethod
    def from_payload(cls, uid: str, data: dict[str, Any]) -> "Limiter":
        return cls(uid, data["exchange"], data["product"], point_from_json(data["point"]),
                   data.get("client_seed") or uid, int(data.get("offset", 0)),
                   [order_from_json(item) for item in data.get("orders", [])])

    def dump(self) -> dict[str, Any]:
        return json_value({"exchange": self.exchange, "product": self.product, "point": self.point,
                           "client_seed": self.client_seed or self.uid, "offset": self.offset, "orders": self.orders})

    @property
    def pending_size(self) -> Decimal:
        return max(ZERO, self.point.size - sum((order.filled_size for order in self.orders), ZERO))

    def _next_client_id(self) -> str:
        seed = UUID(bytes=__import__("hashlib").md5((self.client_seed or self.uid).encode()).digest())
        client = str(uuid5(seed, str(self.offset)))
        self.offset += 1
        return client

    async def _reconcile(self, product: Product) -> None:
        for order in self.orders:
            if not order.done:
                try:
                    order.merge(await product.get_order(order.server_id))
                except KeyError:
                    order.done, order.status, order.done_reason = True, "CANCELED", "NOTFOUND/CANCELED"

    async def _next_event(self, product: Product) -> tuple[str, Order | PriceEvent] | None:
        price = asyncio.create_task(product.prices.get())
        order = asyncio.create_task(product.orders.get())
        try:
            done, _ = await asyncio.wait((price, order), timeout=60, return_when=asyncio.FIRST_COMPLETED)
            if not done:
                return None
            task = done.pop()
            return ("price", task.result()) if task is price else ("order", task.result())
        finally:
            # A pause/cancel may interrupt asyncio.wait itself.  Always cancel
            # both outstanding queue reads so they cannot consume a future
            # exchange event after this limiter has stopped.
            for task in (price, order):
                if not task.done():
                    task.cancel()
            await asyncio.gather(price, order, return_exceptions=True)

    async def _create(self, product: Product, save: Save) -> Order:
        client = self._next_client_id()
        # Persist sequence advancement before I/O: a crash must not reuse a possibly-submitted ID.
        await save()
        size = max(self.pending_size, product.minimum_size)
        order = await (product.limit_buy(client, size, self.point.price)
                       if self.point.side == "BUY" else product.limit_sell(client, size, self.point.price))
        self.orders.append(order)
        await save()
        return order

    async def _cancel(self, product: Product, order: Order) -> None:
        await product.cancel(order.server_id)
        # Cancellation is asynchronous on several exchanges.  Do not clear
        # ``active`` and permit another create until a GET has confirmed a
        # terminal state; otherwise a delayed cancellation can produce two
        # live orders for the same limiter.
        while True:
            try:
                update = await product.get_order(order.server_id)
            except KeyError:
                # Some exchanges discard a zero-fill cancelled order.  This
                # has the same safe interpretation as a confirmed cancel.
                order.done, order.status, order.done_reason = True, "CANCELED", "NOTFOUND/CANCELED"
                order.finished_at = utcnow()
                return
            order.merge(update)
            if order.done:
                return
            await asyncio.sleep(1)

    async def run(self, product: Product, save: Save) -> None:
        if (product.exchange_name, product.product_id) != (self.exchange, self.product):
            raise ValueError("strategy product does not match exchange product")
        await self._reconcile(product)
        await save()
        if self.pending_size == ZERO:
            return
        live = [order for order in self.orders if not order.done]
        if len(live) > 1:
            raise RuntimeError(f"{self.uid}: unsafe recovery found {len(live)} live orders")
        active = live[0] if live else None
        try:
            while self.pending_size > ZERO:
                event = await self._next_event(product)
                if event is None:
                    await save()
                    continue
                kind, data = event
                if kind == "order":
                    update = data
                    current = next((item for item in self.orders if item.server_id == update.server_id), None)
                    if current:
                        current.merge(update)
                        if active and active.server_id == current.server_id and current.done:
                            active = None
                        await save()
                    continue

                ticker = data.price
                if active and not active.done and not self.point.active(ticker):
                    # Same one-minute cancellation guard as tradebot-main.
                    # The exchange event timestamp must not control this:
                    # delayed, replayed, or future-dated tickers must not
                    # shorten or extend a live order's cancellation window.
                    if (utcnow() - active.created_at).total_seconds() >= 60:
                        await self._cancel(product, active)
                        active = None
                        await save()
                if active is None and self.point.active(ticker):
                    active = await self._create(product, save)

            await self._reconcile(product)
            await save()
        except asyncio.CancelledError:
            if active and not active.done:
                try:
                    await self._cancel(product, active)
                finally:
                    await save()
            raise


@dataclass
class Looper:
    """Runs one pair forever, while refusing to continue from unsafe fill accounting."""

    uid: str
    exchange: str
    product: str
    pair: Pair
    buys: list[Limiter] = field(default_factory=list)
    sells: list[Limiter] = field(default_factory=list)
    retire: bool = False
    freeze: str = "none"
    # Standalone loopers retain the original fixed-size behavior. Waller turns
    # this on for every one of its grid rows.
    compounding: bool = False

    @classmethod
    def from_payload(cls, uid: str, data: dict[str, Any]) -> "Looper":
        return cls(uid=uid, exchange=data["exchange"], product=data["product"], pair=pair_from_json(data["pair"]),
                   buys=[Limiter.from_payload(item["uid"], item) for item in data.get("buys", [])],
                   sells=[Limiter.from_payload(item["uid"], item) for item in data.get("sells", [])],
                   retire=bool(data.get("retire", False)), freeze=data.get("freeze", "none"),
                   compounding=bool(data.get("compounding", False)))

    def dump(self) -> dict[str, Any]:
        return json_value({"exchange": self.exchange, "product": self.product, "pair": self.pair,
                           "buys": [dict(limiter.dump(), uid=limiter.uid) for limiter in self.buys],
                           "sells": [dict(limiter.dump(), uid=limiter.uid) for limiter in self.sells],
                           "retire": self.retire, "freeze": self.freeze, "compounding": self.compounding})

    def _next_action(self) -> str:
        # Use raw exchange fills here, rather than a limiter's clamped pending
        # size. The latter intentionally caps at the target size, while this
        # accounting layer must still detect an accidental overfill/oversell.
        bought = sum((sum((order.filled_size for order in limiter.orders), ZERO) for limiter in self.buys), ZERO)
        sold = sum((sum((order.filled_size for order in limiter.orders), ZERO) for limiter in self.sells), ZERO)
        if sold > bought or len(self.sells) > len(self.buys):
            return "STOP"

        # A matching buy/sell history has one pair of limiter records per
        # cycle. This supports variable point sizes generated by compounding.
        for index, buyer in enumerate(self.buys):
            seller = self.sells[index] if index < len(self.sells) else None
            if seller is None:
                return "BUY" if buyer.pending_size > ZERO else "SELL"
            if buyer.pending_size > ZERO:
                return "STOP"
            if seller.pending_size > ZERO:
                return "SELL"
            if sum((order.filled_size for order in seller.orders), ZERO) > sum((order.filled_size for order in buyer.orders), ZERO):
                return "STOP"

        if len(self.sells) < len(self.buys):
            return "SELL"
        return "BUY"

    def _new_limiter(self, side: str) -> Limiter:
        members, point = (self.buys, self.pair.buy) if side == "BUY" else (self.sells, self.pair.sell)
        if side == "BUY" and self.compounding:
            permission = CompoundingAuthorizer().authorize_next_buy(self.pair.buy, self.buys, self.sells)
            if not permission.permitted or permission.point is None:
                raise RuntimeError(f"{self.uid}: compounding denied: {permission.reason}")
            point = permission.point
        elif side == "SELL" and self.buys:
            # Sell exactly the decimal quantity acquired by this cycle's buy.
            point = Point(size=self.buys[-1].point.size, price=self.pair.sell.price, cancel=self.pair.sell.cancel)
        return Limiter(f"{self.uid}/{side.lower()}-{len(members):06d}", self.exchange, self.product, point)

    async def run(self, product: Product, save: Save) -> None:
        while True:
            action = self._next_action()
            if action == "STOP":
                raise RuntimeError(f"{self.uid}: unsafe buy/sell accounting; manual investigation required")
            if self.retire and action == "BUY":
                return
            if self.freeze in ("both", action.lower(), action.lower() + "s"):
                await asyncio.Future()  # cancelled by pause/cancel
            members = self.buys if action == "BUY" else self.sells
            if not members or members[-1].pending_size == ZERO:
                members.append(self._new_limiter(action))
                await save()
            await members[-1].run(product, save)
            await save()


@dataclass
class Waller:
    """Runs every price-row looper concurrently and persists child progress."""

    uid: str
    exchange: str
    product: str
    pairs: list[Pair]
    loopers: list[Looper] = field(default_factory=list)
    retire: bool = False
    freeze: str = "none"
    # Every grid row compounds once its previous buy/sell pair is fully settled.
    compounding: bool = True

    @classmethod
    def from_payload(cls, uid: str, data: dict[str, Any]) -> "Waller":
        pairs = [pair_from_json(item) for item in data["pairs"]]
        waller = cls(uid=uid, exchange=data["exchange"], product=data["product"], pairs=pairs,
                     loopers=[Looper.from_payload(item["uid"], item) for item in data.get("loopers", [])],
                     retire=bool(data.get("retire", False)), freeze=data.get("freeze", "none"),
                     compounding=bool(data.get("compounding", True)))
        for looper in waller.loopers:
            looper.compounding = waller.compounding
        return waller

    def dump(self) -> dict[str, Any]:
        # A looper owned by a waller must never lose its wall-level compounding
        # policy when state is serialized between runs.
        for looper in self.loopers:
            looper.compounding = self.compounding
        return json_value({"exchange": self.exchange, "product": self.product, "pairs": self.pairs,
                           "loopers": [dict(looper.dump(), uid=looper.uid) for looper in self.loopers],
                           "retire": self.retire, "freeze": self.freeze, "compounding": self.compounding})

    async def run(self, product: Product, save: Save) -> None:
        if not self.loopers:
            self.loopers = [Looper(f"{self.uid}/loop-{index:06d}", self.exchange, self.product, pair,
                                   retire=self.retire, freeze=self.freeze, compounding=self.compounding)
                            for index, pair in enumerate(self.pairs)]
            await save()
        for looper in self.loopers:
            looper.compounding = self.compounding
        await asyncio.gather(*(looper.run(product, save) for looper in self.loopers))


@dataclass
class Watcher:
    """No-order simulation; preserves the crossing rules from tradebot-main."""

    uid: str
    exchange: str
    product: str
    pairs: list[Pair]
    fee_pct: Decimal = ZERO
    buys: list[list[str]] = field(default_factory=list)
    sells: list[list[str]] = field(default_factory=list)

    @classmethod
    def from_payload(cls, uid: str, data: dict[str, Any]) -> "Watcher":
        return cls(uid, data["exchange"], data["product"], [pair_from_json(item) for item in data["pairs"]],
                   decimal(data.get("fee_pct", 0)), data.get("buys", []), data.get("sells", []))

    def dump(self) -> dict[str, Any]:
        return json_value({"exchange": self.exchange, "product": self.product, "pairs": self.pairs,
                           "fee_pct": self.fee_pct, "buys": self.buys, "sells": self.sells})

    async def run(self, product: Product, save: Save) -> None:
        if not self.buys:
            self.buys, self.sells = [[] for _ in self.pairs], [[] for _ in self.pairs]
        last: PriceEvent | None = None
        while True:
            current = await product.prices.get()
            if last:
                for index, pair in enumerate(self.pairs):
                    if len(self.buys[index]) == len(self.sells[index]):
                        if last.price >= pair.buy.price and current.price < pair.buy.price:
                            self.buys[index].append(current.at.isoformat())
                            await save()
                    elif len(self.buys[index]) > len(self.sells[index]) and current.price > pair.sell.price:
                        self.sells[index].append(current.at.isoformat())
                        await save()
            last = current


def strategy_from_payload(uid: str, kind: str, data: dict[str, Any]) -> Limiter | Looper | Waller | Watcher:
    table = {"Limiter": Limiter, "Looper": Looper, "Waller": Waller, "Watcher": Watcher}
    try:
        return table[kind].from_payload(uid, data)
    except KeyError as exc:
        raise ValueError(f"unsupported strategy kind {kind}") from exc
