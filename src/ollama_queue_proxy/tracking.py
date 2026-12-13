"""Live, bounded request tracking for the priority queue.

One record per inference request the proxy accepted, keyed by the request id the
caller supplied (or the one the middleware minted). The record holds scheduling
metadata only — never a prompt, a model response, a body or a credential — so a
few thousand of them cost well under a megabyte.

Positions are NOT stored guesses. They are derived on read from the queue
manager's actual dispatch order (tier, then arrival), so a caller sees the rank
the scheduler will really use at that moment. When the queue cannot prove the
rank — the item was just dequeued by a worker, for example — the payload says
`position_exact: false` instead of presenting the enqueue-time figure as truth.

Cleanup is lazy: `prune()` runs on every read and every admission. There is no
background task, because a proxy that rations a scarce GPU should not add a
timer of its own.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass

TIERS = ("high", "normal", "low")

QUEUED = "queued"
GENERATING = "generating"
COMPLETED = "completed"
CANCELLED = "cancelled"
EXPIRED = "expired"
REJECTED = "rejected"
FAILED = "failed"

TERMINAL_STATES = frozenset({COMPLETED, CANCELLED, EXPIRED, REJECTED, FAILED})
PENDING_STATES = frozenset({QUEUED, GENERATING})

#: Bumped only for a breaking change to `GET /queue/request/{id}`.
STATUS_API_VERSION = 1

#: Feature id a client probes for before it relies on the endpoint.
STATUS_CAPABILITY = "queue.request.status/v1"


@dataclass
class TrackedRequest:
    request_id: str
    client_id: str | None
    model: str | None
    endpoint: str
    tier: str
    created_monotonic: float
    created_at: float
    state: str = QUEUED
    seq: int = 0
    position_at_enqueue: int | None = None
    dispatched_monotonic: float | None = None
    finished_monotonic: float | None = None
    finished_at: float | None = None
    final_wait_ms: int | None = None
    detail: str | None = None


def _now() -> float:
    return time.monotonic()


def _wall() -> float:
    return time.time()


class RequestRegistry:
    """Bounded, in-memory registry of requests the proxy is handling."""

    def __init__(
        self,
        *,
        enabled: bool = True,
        max_records: int = 2048,
        retention_seconds: int = 300,
    ) -> None:
        self.enabled = enabled
        self._max_records = max(1, max_records)
        self._retention = max(0, retention_seconds)
        self._records: OrderedDict[str, TrackedRequest] = OrderedDict()
        # Counters are cheap and make the dashboard's "recently finished" list
        # meaningful without keeping every record forever.
        self._finished_total = 0

    # -- lifecycle ---------------------------------------------------------

    def start(
        self,
        request_id: str,
        *,
        client_id: str | None,
        model: str | None,
        endpoint: str,
        tier: str,
    ) -> TrackedRequest | None:
        """Create the record before the request is admitted.

        A duplicate id replaces the older record: the proxy echoes a
        caller-supplied id, and a client that reuses one must not be able to
        read (or cancel) a request that is not its own under the stale entry.
        """
        if not self.enabled:
            return None
        self.prune()
        record = TrackedRequest(
            request_id=request_id,
            client_id=client_id,
            model=model,
            endpoint=endpoint,
            tier=tier if tier in TIERS else "normal",
            created_monotonic=_now(),
            created_at=_wall(),
        )
        self._records.pop(request_id, None)
        self._records[request_id] = record
        while len(self._records) > self._max_records:
            self._records.popitem(last=False)
        return record

    def mark_queued(self, request_id: str, *, seq: int, position: int | None) -> None:
        record = self._records.get(request_id)
        if record is None or record.state in TERMINAL_STATES:
            return
        record.state = QUEUED
        record.seq = seq
        record.position_at_enqueue = position

    def mark_dispatched(self, request_id: str) -> None:
        record = self._records.get(request_id)
        if record is None or record.state in TERMINAL_STATES:
            return
        if record.dispatched_monotonic is None:
            record.dispatched_monotonic = _now()
            record.final_wait_ms = int(
                (record.dispatched_monotonic - record.created_monotonic) * 1000
            )
        record.state = GENERATING

    def finish(self, request_id: str, state: str, *, detail: str | None = None) -> None:
        """Move a record to a terminal state. Idempotent for terminal records."""
        record = self._records.get(request_id)
        if record is None or record.state in TERMINAL_STATES:
            return
        record.state = state if state in TERMINAL_STATES else FAILED
        record.detail = detail
        record.finished_monotonic = _now()
        record.finished_at = _wall()
        self._finished_total += 1

    def is_terminal(self, request_id: str) -> bool:
        record = self._records.get(request_id)
        return record is None or record.state in TERMINAL_STATES

    # -- reads -------------------------------------------------------------

    def get(self, request_id: str) -> TrackedRequest | None:
        self.prune()
        return self._records.get(request_id)

    def prune(self, now: float | None = None) -> None:
        """Drop expired terminal records, and the oldest records past the cap.

        Called from reads and admissions only. Dropping a `queued` record here
        would make a live request unqueryable, so only terminal records age out;
        the hard cap still applies, oldest first, because a proxy that has been
        up for weeks must not grow without bound.
        """
        current = _now() if now is None else now
        if self._retention and self._records:
            expired = [
                rid
                for rid, rec in self._records.items()
                if rec.state in TERMINAL_STATES
                and rec.finished_monotonic is not None
                and current - rec.finished_monotonic > self._retention
            ]
            for rid in expired:
                self._records.pop(rid, None)
        while len(self._records) > self._max_records:
            self._records.popitem(last=False)

    def counts(self) -> dict[str, int]:
        self.prune()
        counts = {state: 0 for state in TERMINAL_STATES | PENDING_STATES}
        for rec in self._records.values():
            counts[rec.state] = counts.get(rec.state, 0) + 1
        counts["tracked"] = len(self._records)
        return counts

    def pending(self) -> list[TrackedRequest]:
        self.prune()
        return [rec for rec in self._records.values() if rec.state in PENDING_STATES]

    def items(self, *, include_terminal: bool = True) -> list[TrackedRequest]:
        self.prune()
        if include_terminal:
            return list(self._records.values())
        return self.pending()

    # -- secure identity ---------------------------------------------------

    def owned_by(self, record: TrackedRequest, client_id: str | None) -> bool:
        """A record belongs to the client that admitted it, and to no one else."""
        if client_id is None:
            return False
        return record.client_id is not None and record.client_id == client_id


def request_payload(
    record: TrackedRequest,
    *,
    queue_position: tuple[int | None, bool] | None = None,
    now: float | None = None,
    cancellable: bool = False,
) -> dict:
    """The versioned wire payload for one request.

    `queue_position` is (rank, exact) computed by the queue manager at this
    instant. It is None once the request is no longer waiting.
    """
    current = _now() if now is None else now
    elapsed_ms = int((current - record.created_monotonic) * 1000)

    position: int | None = None
    exact = False
    if record.state == QUEUED:
        if queue_position is not None:
            position, exact = queue_position
        if position is None:
            # Dequeued by a worker but not yet marked generating. The enqueue
            # rank is history, not the current place in line, so say so.
            position = record.position_at_enqueue
            exact = False
    requests_ahead = position - 1 if position is not None and position > 0 else None

    if record.state in TERMINAL_STATES:
        wait_ms = record.final_wait_ms if record.final_wait_ms is not None else elapsed_ms
    elif record.state == GENERATING and record.final_wait_ms is not None:
        wait_ms = record.final_wait_ms
    else:
        wait_ms = elapsed_ms

    return {
        "api_version": STATUS_API_VERSION,
        "request_id": record.request_id,
        "state": record.state,
        "priority": record.tier,
        "position": position,
        "position_exact": bool(position is not None and exact),
        "requests_ahead": requests_ahead,
        "wait_ms": wait_ms,
        "final_wait_ms": record.final_wait_ms,
        "elapsed_ms": elapsed_ms,
        "model": record.model,
        "endpoint": record.endpoint,
        "created_at": record.created_at,
        "finished_at": record.finished_at,
        "cancellable": bool(cancellable and record.state == QUEUED),
        "detail": record.detail,
    }
