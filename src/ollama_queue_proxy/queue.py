"""Priority queue: three-tier asyncio queues with event-based worker."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from .config import QueueConfig

logger = logging.getLogger(__name__)

TIERS = ("high", "normal", "low")


@dataclass
class QueueItem:
    tier: str
    enqueue_time: float
    request_id: str
    future: asyncio.Future
    dispatch_fn: Callable[[], Awaitable[Any]]
    position: int = 0
    nbytes: int = 0
    # Monotonic admission order across ALL tiers. The scheduler dispatches by
    # (tier rank, seq), so seq is what makes an exact queue position derivable
    # without inspecting the asyncio queues themselves.
    seq: int = 0


@dataclass
class TierStats:
    processed: int = 0
    rejected: int = 0
    expired: int = 0
    # Rolling window of recent wait times (last 20)
    recent_waits: deque = field(default_factory=lambda: deque(maxlen=20))

    def mean_wait(self) -> float:
        if len(self.recent_waits) < 3:
            return 5.0
        return sum(self.recent_waits) / len(self.recent_waits)


class PriorityQueueManager:
    def __init__(self, config: QueueConfig, max_concurrent: int) -> None:
        self._config = config
        tier_cfgs = {
            "high": config.high,
            "normal": config.normal,
            "low": config.low,
        }
        self._queues: dict[str, asyncio.Queue] = {
            t: asyncio.Queue(maxsize=tier_cfgs[t].max_depth) for t in TIERS
        }
        self._max_waits = {t: tier_cfgs[t].max_wait for t in TIERS}
        self._watermark_pcts = {t: tier_cfgs[t].high_watermark_pct for t in TIERS}
        self._paused: set[str] = set()
        self._stats: dict[str, TierStats] = {t: TierStats() for t in TIERS}
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._max_concurrent = max_concurrent
        self._active = 0
        self._active_lock = asyncio.Lock()
        self._has_items = asyncio.Event()
        self._worker_tasks: list[asyncio.Task] = []
        self._overflow_code = config.overflow_status_code
        self._max_queued_bytes = config.max_queued_mb * 1024 * 1024
        self._queued_bytes = 0
        self._watermark_fired: set[str] = set()
        self._event_callbacks: list[Callable] = []
        # The event loop keeps only a WEAK reference to a running task, so a task
        # whose only other reference was the create_task() return value can be
        # garbage-collected mid-execution — the callback simply never finishes, with
        # no error anywhere. Holding a strong reference until the task completes is
        # the documented way to prevent it (RUF006).
        self._event_tasks: set[asyncio.Task] = set()
        # Mirror of what is WAITING, by tier, in dispatch order. Holds request
        # ids only — never QueueItems, which retain request bodies via their
        # dispatch closure. This is what `dispatch_order()` reads, so a status
        # query costs a list walk and allocates nothing per request.
        self._waiting: dict[str, OrderedDict[int, str]] = {t: OrderedDict() for t in TIERS}
        self._next_seq = 0

    def add_event_callback(self, cb: Callable) -> None:
        self._event_callbacks.append(cb)

    async def _fire_event(self, event: str, tier: str | None = None, **kwargs) -> None:
        for cb in self._event_callbacks:
            task = asyncio.create_task(cb(event, tier=tier, **kwargs))
            self._event_tasks.add(task)
            task.add_done_callback(self._event_tasks.discard)

    def start_workers(self) -> None:
        for _ in range(self._max_concurrent):
            t = asyncio.create_task(self._worker())
            self._worker_tasks.append(t)

    async def stop_workers(self) -> None:
        for t in self._worker_tasks:
            t.cancel()
        await asyncio.gather(*self._worker_tasks, return_exceptions=True)

    async def enqueue(self, item: QueueItem) -> int:
        """
        Enqueue item. Returns queue position (1-based) or raises QueueFull.
        Raises QueuePaused if tier is paused.
        """
        tier = item.tier
        q = self._queues[tier]

        if tier in self._paused:
            raise QueuePaused(tier)

        if q.full():
            self._stats[tier].rejected += 1
            await self._fire_event("queue.full", tier=tier, client_id=item.request_id)
            raise QueueFull(tier, self._overflow_code)

        # Global queued-bytes ceiling. Depth limits bound the NUMBER of waiting
        # requests; this bounds their total size, which is the figure that actually
        # determines memory use.
        #
        # The empty-queue exemption is load-bearing, not a convenience. Without it a
        # single body larger than the whole ceiling could never be admitted under any
        # circumstances — it would be refused against an empty queue forever, which is
        # a deadlock dressed as backpressure. Admitting it when nothing else is waiting
        # costs one oversized body's memory (already bounded by max_request_body_mb)
        # and guarantees forward progress.
        if self._queued_bytes + item.nbytes > self._max_queued_bytes and not self._all_empty():
            self._stats[tier].rejected += 1
            await self._fire_event("queue.over_capacity", tier=tier, client_id=item.request_id)
            logger.warning(
                "queue.over_capacity tier=%s request_id=%s queued_bytes=%d incoming=%d cap=%d",
                tier,
                item.request_id,
                self._queued_bytes,
                item.nbytes,
                self._max_queued_bytes,
            )
            raise QueueOverCapacity(tier, self._overflow_code)

        # Rank in the real dispatch order: everything already waiting in a
        # higher tier, plus everything ahead in this tier, plus this item.
        # The old `q.qsize() + 1` counted only this tier, so a request behind
        # fifty low-priority jobs and nothing else was reported as "position 1".
        self._next_seq += 1
        item.seq = self._next_seq
        position = self._position_for_enqueue(tier, item.seq)
        item.position = position
        await q.put(item)
        self._waiting[tier][item.seq] = item.request_id
        self._queued_bytes += item.nbytes
        self._has_items.set()

        # Check high watermark
        tier_cfg = getattr(self._config, tier)
        pct = (q.qsize() / tier_cfg.max_depth) * 100
        if pct >= self._watermark_pcts[tier] and tier not in self._watermark_fired:
            self._watermark_fired.add(tier)
            await self._fire_event("queue.high_watermark", tier=tier, queue_depth=q.qsize())
        elif pct < self._watermark_pcts[tier]:
            self._watermark_fired.discard(tier)

        return position

    async def _worker(self) -> None:
        while True:
            await self._has_items.wait()
            async with self._semaphore:
                item = None
                for tier in TIERS:
                    try:
                        item = self._queues[tier].get_nowait()
                        break
                    except asyncio.QueueEmpty:
                        pass

                if item is not None:
                    self._waiting[item.tier].pop(item.seq, None)
                    # Released at DEQUEUE, not at completion: the ceiling is on bytes
                    # WAITING in the queue. Bytes in flight are bounded separately by
                    # proxy.max_concurrent. Placed before the expiry branch below so
                    # an expired item releases its bytes too — releasing only on the
                    # success path would leak the ceiling down to zero under load.
                    self._queued_bytes = max(0, self._queued_bytes - item.nbytes)

                if item is None:
                    # Check if all queues truly empty before clearing the event.
                    # Known benign race: a new item may arrive between get_nowait()
                    # missing it and clear() here. The item won't be picked up until
                    # the next enqueue() sets the event again — a brief extra wait,
                    # not a loss. Every enqueue() always sets _has_items.
                    if all(q.empty() for q in self._queues.values()):
                        self._has_items.clear()
                    continue

                async with self._active_lock:
                    self._active += 1

                tier = item.tier
                age = time.monotonic() - item.enqueue_time
                if age > self._max_waits[tier]:
                    self._stats[tier].expired += 1
                    logger.warning(
                        "queue.expired tier=%s request_id=%s age=%.1fs",
                        tier,
                        item.request_id,
                        age,
                    )
                    item.future.set_exception(RequestExpired(tier, item.request_id))
                else:
                    try:
                        result = await item.dispatch_fn()
                        if not item.future.done():
                            item.future.set_result(result)
                        wait_ms = (time.monotonic() - item.enqueue_time) * 1000
                        self._stats[tier].recent_waits.append(wait_ms / 1000)
                        self._stats[tier].processed += 1
                    except Exception as e:
                        if not item.future.done():
                            item.future.set_exception(e)

                async with self._active_lock:
                    self._active -= 1

                # Check if queues drained
                if all(q.empty() for q in self._queues.values()):
                    await self._fire_event("queue.drained", tier=None)

    def _all_empty(self) -> bool:
        return all(q.empty() for q in self._queues.values())

    def _higher_tier_depth(self, tier: str) -> int:
        return sum(self._queues[t].qsize() for t in TIERS[: TIERS.index(tier)])

    def _position_for_enqueue(self, tier: str, seq: int) -> int:
        """1-based rank this request will occupy once queued.

        Dispatch order is tier rank first, then arrival, so everything ahead is
        exactly the waiting items in higher tiers plus the earlier items in this
        one. `seq` is the maximum admission order so far, which is what makes
        that count sound without enumerating the queue.
        """
        ahead_same_tier = sum(1 for s in self._waiting[tier] if s < seq)
        return self._higher_tier_depth(tier) + ahead_same_tier + 1

    def dispatch_order(self) -> list[str]:
        """Request ids in the order the scheduler will dispatch them.

        Workers pull from `high`, then `normal`, then `low`, and each asyncio
        queue is FIFO — which matches the per-tier OrderedDict exactly.
        """
        return [rid for tier in TIERS for rid in self._waiting[tier].values()]

    def position_of(self, request_id: str) -> tuple[int | None, bool]:
        """(rank, exact) for a waiting request.

        `exact` is False when the id is not in the waiting index: the item was
        just dequeued by a worker, or it never queued. Reporting the stale
        enqueue rank as exact would be the guess this feature exists to avoid.
        """
        order = self.dispatch_order()
        try:
            return order.index(request_id) + 1, True
        except ValueError:
            return None, False

    async def cancel(self, request_id: str) -> bool:
        """Remove a WAITING request from its tier. True if one was removed.

        Draining and refilling the tier uses only non-blocking queue calls, so
        no other task can observe the queue mid-move: between `get_nowait()`
        and `put_nowait()` there is no await. That is what makes the removal
        atomic without touching asyncio.Queue internals.
        """
        for tier in TIERS:
            index = self._waiting[tier]
            seq = next((s for s, rid in index.items() if rid == request_id), None)
            if seq is None:
                continue
            q = self._queues[tier]
            keep: list[QueueItem] = []
            target: QueueItem | None = None
            while True:
                try:
                    queued = q.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if target is None and queued.request_id == request_id:
                    target = queued
                else:
                    keep.append(queued)
            for queued in keep:
                q.put_nowait(queued)
            index.pop(seq, None)
            if target is None:
                # Lost the race to a worker that already dequeued it. Its own
                # dispatch path owns the outcome from here.
                return False
            self._queued_bytes = max(0, self._queued_bytes - target.nbytes)
            if not target.future.done():
                target.future.set_exception(RequestCancelled(tier, request_id))
            if not q.empty():
                self._has_items.set()
            return True
        return False

    def queue_depths(self) -> dict[str, int]:
        return {t: self._queues[t].qsize() for t in TIERS}

    def queued_bytes(self) -> int:
        return self._queued_bytes

    def active_count(self) -> int:
        return self._active

    def stats(self) -> dict[str, TierStats]:
        return self._stats

    def retry_after(self, tier: str) -> int:
        q = self._queues[tier]
        depth = q.qsize()
        mean_wait = self._stats[tier].mean_wait()
        return math.ceil(depth / max(self._max_concurrent, 1) * mean_wait)

    def pause(self, tier: str | None) -> None:
        tiers = TIERS if tier is None else (tier,)
        for t in tiers:
            self._paused.add(t)

    def resume(self, tier: str | None) -> None:
        tiers = TIERS if tier is None else (tier,)
        for t in tiers:
            self._paused.discard(t)

    async def flush(self, tier: str | None) -> int:
        """Drop all pending items in tier(s). Returns count of dropped items."""
        tiers = TIERS if tier is None else (tier,)
        dropped = 0
        for t in tiers:
            while not self._queues[t].empty():
                try:
                    item = self._queues[t].get_nowait()
                    self._waiting[t].pop(item.seq, None)
                    item.future.set_exception(QueueFlushed(t))
                    dropped += 1
                except asyncio.QueueEmpty:
                    break
        return dropped

    async def drain(self) -> None:
        """Wait until all queues are empty."""
        while any(not q.empty() for q in self._queues.values()):
            await asyncio.sleep(0.1)


class QueueFull(Exception):
    def __init__(self, tier: str, status_code: int) -> None:
        self.tier = tier
        self.status_code = status_code


class QueueOverCapacity(Exception):
    """Total bytes already waiting would exceed queue.max_queued_mb."""

    def __init__(self, tier: str, status_code: int) -> None:
        self.tier = tier
        self.status_code = status_code


class QueuePaused(Exception):
    def __init__(self, tier: str) -> None:
        self.tier = tier


class QueueFlushed(Exception):
    def __init__(self, tier: str) -> None:
        self.tier = tier


class RequestExpired(Exception):
    def __init__(self, tier: str, request_id: str) -> None:
        self.tier = tier
        self.request_id = request_id


class RequestCancelled(Exception):
    """Cancelled by its owner (or an administrator) while still waiting."""

    def __init__(self, tier: str, request_id: str) -> None:
        self.tier = tier
        self.request_id = request_id
