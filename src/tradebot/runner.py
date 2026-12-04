from __future__ import annotations

import asyncio
from typing import Any

from .exchanges.base import Exchange
from .models import JobRecord, JobStatus, Pair, Point, json_value
from .store import StateStore
from .strategy import Limiter, Looper, Waller, Watcher, strategy_from_payload


class JobRunner:
    """Persisted job lifecycle with pause/cancel semantics matching tradebot-main."""

    def __init__(self, store: StateStore, exchanges: dict[str, Exchange]) -> None:
        self.store, self.exchanges, self.tasks, self.stop_reason = store, exchanges, {}, {}

    async def create(self, strategy: Limiter | Looper | Waller | Watcher, *, paused: bool = False) -> JobRecord:
        kind, record = type(strategy).__name__, JobRecord.new(type(strategy).__name__, strategy.dump(), manual=paused)
        record.uid = strategy.uid
        await self.store.save(record)
        if not paused:
            await self.resume(record.uid)
        return record

    async def resume(self, uid: str) -> None:
        if uid in self.tasks and not self.tasks[uid].done():
            raise RuntimeError(f"{uid} is already running")
        record = await self.store.load(uid)
        if record.status.done:
            raise RuntimeError(f"{uid} is already complete")
        record.manual = False
        record.status = JobStatus.RUNNING
        await self.store.save(record)
        self.stop_reason.pop(uid, None)
        self.tasks[uid] = asyncio.create_task(self._run(record), name=f"job:{uid}")

    async def _run(self, record: JobRecord) -> None:
        strategy = strategy_from_payload(record.uid, record.kind, record.payload)
        try:
            exchange = self.exchanges[strategy.exchange]
            product = await exchange.open_product(strategy.product)

            async def save() -> None:
                record.payload = strategy.dump()
                await self.store.save(record)

            await strategy.run(product, save)
            record.status = JobStatus.COMPLETED
        except asyncio.CancelledError:
            record.status = JobStatus.CANCELED if self.stop_reason.get(record.uid) == "cancel" else JobStatus.PAUSED
            raise
        except Exception:
            record.status = JobStatus.FAILED
            raise
        finally:
            record.payload = strategy.dump()
            await self.store.save(record)
            self.tasks.pop(record.uid, None)

    async def pause(self, uid: str) -> None:
        record = await self.store.load(uid)
        record.manual, self.stop_reason[uid] = True, "pause"
        task = self.tasks.get(uid)
        if task and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        else:
            record.status = JobStatus.PAUSED
            await self.store.save(record)

    async def cancel(self, uid: str) -> None:
        record = await self.store.load(uid)
        self.stop_reason[uid] = "cancel"
        task = self.tasks.get(uid)
        if task and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        else:
            record.status = JobStatus.CANCELED
            await self.store.save(record)

    async def resume_saved(self) -> None:
        for record in await self.store.runnable():
            await self.resume(record.uid)

    async def shutdown(self) -> None:
        await asyncio.gather(*(self.pause(uid) for uid in list(self.tasks)), return_exceptions=True)
        await asyncio.gather(*(exchange.close() for exchange in self.exchanges.values()), return_exceptions=True)

