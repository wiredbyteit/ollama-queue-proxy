"""Live request tracking: exact positions, ownership, cancellation, cleanup.

The queue is the product here, so these tests target the two properties that
make the new status API trustworthy rather than decorative:

* a reported position is the rank the scheduler will really use, derived from
  the waiting items themselves — never `qsize() + 1` dressed up as a place in
  line; and
* a caller can see and cancel its own requests only, while a management key
  keeps the administrative view it already had.

Every access check is tested from both sides, because a check that refuses
everyone satisfies the negative half on its own.
"""

from __future__ import annotations

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from ollama_queue_proxy import main
from ollama_queue_proxy.auth import AuthManager
from ollama_queue_proxy.config import ApiKeyConfig, QueueConfig, TierConfig
from ollama_queue_proxy.main import AppState
from ollama_queue_proxy.middleware import RequestContextMiddleware
from ollama_queue_proxy.queue import (
    PriorityQueueManager,
    QueueItem,
    RequestCancelled,
)
from ollama_queue_proxy.routes import requests as requests_routes
from ollama_queue_proxy.routes import status as status_routes
from ollama_queue_proxy.tracking import (
    CANCELLED,
    COMPLETED,
    QUEUED,
    STATUS_CAPABILITY,
    RequestRegistry,
    request_payload,
)
from tests.conftest import make_config

ALICE_KEY = "alice-key-000000000000000"
BOB_KEY = "bob-key-111111111111111111"
ADMIN_KEY = "admin-key-2222222222222222"

ALICE = ApiKeyConfig(key=ALICE_KEY, client_id="alice", max_priority="normal")
BOB = ApiKeyConfig(key=BOB_KEY, client_id="bob", max_priority="normal")
ADMIN = ApiKeyConfig(key=ADMIN_KEY, client_id="admin", max_priority="high", management=True)


def _queue_config() -> QueueConfig:
    return QueueConfig(
        high=TierConfig(max_depth=5, max_wait=60),
        normal=TierConfig(max_depth=10, max_wait=60),
        low=TierConfig(max_depth=20, max_wait=60),
    )


def _item(request_id: str, tier: str) -> QueueItem:
    return QueueItem(
        tier=tier,
        enqueue_time=time.monotonic(),
        request_id=request_id,
        future=asyncio.get_running_loop().create_future(),
        dispatch_fn=AsyncMock(),
    )


# ---------------------------------------------------------------------------
# Positions come from dispatch order, not from a per-tier size
# ---------------------------------------------------------------------------


async def test_position_counts_higher_tiers_and_earlier_arrivals():
    qm = PriorityQueueManager(_queue_config(), max_concurrent=1)

    assert await qm.enqueue(_item("low-1", "low")) == 1
    # A normal request behind a waiting low one still dispatches FIRST.
    assert await qm.enqueue(_item("normal-1", "normal")) == 1
    # Third in line, not second: the waiting normal request is ahead of it even
    # though it arrived later. That is the whole point of a priority queue, and
    # it is why a per-tier `qsize() + 1` was never a position.
    assert await qm.enqueue(_item("low-2", "low")) == 3

    assert qm.dispatch_order() == ["normal-1", "low-1", "low-2"]
    assert qm.position_of("low-1") == (2, True)
    assert qm.position_of("low-2") == (3, True)


async def test_position_moves_when_a_higher_priority_request_arrives():
    qm = PriorityQueueManager(_queue_config(), max_concurrent=1)
    await qm.enqueue(_item("slow-batch", "low"))
    assert qm.position_of("slow-batch") == (1, True)

    await qm.enqueue(_item("interactive", "high"))
    # The rank changed; the API must report the NEW one, not the enqueue-time one.
    assert qm.position_of("slow-batch") == (2, True)


async def test_unknown_request_has_no_exact_position():
    qm = PriorityQueueManager(_queue_config(), max_concurrent=1)
    assert qm.position_of("never-queued") == (None, False)


# ---------------------------------------------------------------------------
# Cancellation frees the slot, the bytes, and fails the waiting future
# ---------------------------------------------------------------------------


async def test_cancel_removes_only_the_named_waiting_request():
    qm = PriorityQueueManager(_queue_config(), max_concurrent=1)
    first = _item("a", "low")
    second = _item("b", "low")
    first.nbytes = 10
    second.nbytes = 10
    await qm.enqueue(first)
    await qm.enqueue(second)

    assert await qm.cancel("a") is True
    assert qm.queue_depths()["low"] == 1
    assert qm.queued_bytes() == 10
    assert qm.position_of("b") == (1, True)
    with pytest.raises(RequestCancelled):
        await first.future
    assert not second.future.done()


async def test_cancel_of_an_unknown_or_dispatched_request_reports_failure():
    qm = PriorityQueueManager(_queue_config(), max_concurrent=1)
    assert await qm.cancel("missing") is False

    item = _item("gone", "normal")
    await qm.enqueue(item)
    qm._queues["normal"].get_nowait()  # a worker took it
    assert await qm.cancel("gone") is False


# ---------------------------------------------------------------------------
# The registry is bounded and keeps metadata only
# ---------------------------------------------------------------------------


def test_registry_is_bounded_and_drops_the_oldest_record():
    registry = RequestRegistry(max_records=3, retention_seconds=300)
    for i in range(5):
        registry.start(f"r{i}", client_id=None, model="m", endpoint="/api/chat", tier="normal")

    assert registry.counts()["tracked"] == 3
    assert registry.get("r0") is None
    assert registry.get("r4") is not None


def test_terminal_records_expire_but_waiting_ones_do_not():
    registry = RequestRegistry(max_records=10, retention_seconds=60)
    registry.start("done", client_id=None, model="m", endpoint="/api/chat", tier="normal")
    registry.finish("done", COMPLETED)
    registry.start("waiting", client_id=None, model="m", endpoint="/api/chat", tier="normal")

    # Age both records past the retention window by moving the monotonic clock
    # they were stamped with; only the terminal one may disappear.
    stale = time.monotonic() + 120
    registry.prune(now=stale)

    assert registry.get("done") is None
    assert registry.get("waiting") is not None


def test_a_duplicate_request_id_replaces_the_previous_record():
    """A reused id must not let one client read the other client's request."""
    registry = RequestRegistry()
    registry.start("same", client_id="alice", model="m", endpoint="/api/chat", tier="normal")
    registry.start("same", client_id="bob", model="m", endpoint="/api/chat", tier="normal")

    record = registry.get("same")
    assert record is not None
    assert record.client_id == "bob"
    assert registry.owned_by(record, "alice") is False


def test_payload_reports_the_live_rank_and_freezes_the_final_wait():
    registry = RequestRegistry()
    record = registry.start(
        "r", client_id="alice", model="qwen", endpoint="/api/chat", tier="normal"
    )
    registry.mark_queued("r", seq=1, position=1)

    queued = request_payload(record, queue_position=(3, True), cancellable=True)
    assert queued["state"] == QUEUED
    assert queued["position"] == 3
    assert queued["position_exact"] is True
    assert queued["requests_ahead"] == 2
    assert queued["cancellable"] is True
    assert queued["model"] == "qwen"

    # Dispatched: no position, and the wait stops growing at dispatch time.
    registry.mark_dispatched("r")
    dispatched = request_payload(record)
    assert dispatched["state"] == "generating"
    assert dispatched["position"] is None
    assert dispatched["position_exact"] is False
    assert dispatched["final_wait_ms"] is not None
    assert dispatched["cancellable"] is False


def test_payload_marks_an_unprovable_rank_as_inexact():
    """CONTROL: the exact flag is not hardcoded true."""
    registry = RequestRegistry()
    record = registry.start("r", client_id=None, model=None, endpoint="/api/chat", tier="normal")
    registry.mark_queued("r", seq=1, position=4)

    payload = request_payload(record, queue_position=(None, False))
    assert payload["position"] == 4, "the enqueue-time figure may still be shown"
    assert payload["position_exact"] is False, "but never presented as the current rank"


# ---------------------------------------------------------------------------
# Ownership and routes
# ---------------------------------------------------------------------------


def _client(auth_enabled: bool = True) -> TestClient:
    cfg = make_config(auth_enabled=auth_enabled, keys=[ALICE, BOB, ADMIN])
    cfg.auth.enabled = auth_enabled

    app = FastAPI()
    app.add_middleware(RequestContextMiddleware)
    app.include_router(requests_routes.router)
    app.include_router(status_routes.router)

    registry = RequestRegistry()
    record = registry.start(
        "alice-request",
        client_id="alice",
        model="qwen",
        endpoint="/api/chat",
        tier="normal",
    )
    registry.mark_queued("alice-request", seq=1, position=1)

    state = MagicMock()
    state.config = cfg
    state.auth_manager = AuthManager(cfg.auth)
    state.tracking = registry
    state.queue_manager = MagicMock()
    state.queue_manager.position_of = MagicMock(return_value=(1, True))
    state.queue_manager.cancel = AsyncMock(return_value=True)
    app.state.oqp = state

    client = TestClient(app)
    client.app_state = state  # type: ignore[attr-defined]
    client.record = record  # type: ignore[attr-defined]
    return client


def _auth(key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {key}"}


def test_owner_reads_its_own_request_with_a_verified_position():
    client = _client()
    response = client.get("/queue/request/alice-request", headers=_auth(ALICE_KEY))

    assert response.status_code == 200
    body = response.json()
    assert body["request_id"] == "alice-request"
    assert body["state"] == "queued"
    assert body["priority"] == "normal"
    assert body["position"] == 1
    assert body["position_exact"] is True
    assert body["cancellable"] is True
    assert body["api_version"] == 1
    assert "model" in body and body["model"] == "qwen"
    # No prompt, response or credential is ever part of this payload.
    assert "prompt" not in body and "response" not in body and "key" not in body
    assert response.headers["cache-control"] == "no-store"


def test_another_client_gets_exactly_the_same_answer_as_a_missing_request():
    client = _client()
    other = client.get("/queue/request/alice-request", headers=_auth(BOB_KEY))
    missing = client.get("/queue/request/does-not-exist", headers=_auth(BOB_KEY))

    assert other.status_code == 404
    assert missing.status_code == 404
    other_body = other.json()
    missing_body = missing.json()
    # The correlation id is the caller's OWN request id, so it differs per call.
    # Everything else must be byte-identical, or the endpoint becomes an oracle
    # for "does this request id exist?".
    assert set(other_body) == set(missing_body)
    assert other_body["error"] == missing_body["error"] == "unknown request id"
    assert "alice" not in other_body["error"] and "alice" not in repr(other_body)


def test_management_key_keeps_the_administrative_view():
    client = _client()
    response = client.get("/queue/request/alice-request", headers=_auth(ADMIN_KEY))
    assert response.status_code == 200
    assert response.json()["request_id"] == "alice-request"


def test_request_list_is_own_only_unless_management():
    client = _client()

    own = client.get("/queue/requests", headers=_auth(ALICE_KEY))
    assert own.status_code == 200
    assert [r["request_id"] for r in own.json()["requests"]] == ["alice-request"]
    assert "client_id" not in own.json()["requests"][0]

    other = client.get("/queue/requests", headers=_auth(BOB_KEY))
    assert other.json()["requests"] == []

    admin = client.get("/queue/requests", headers=_auth(ADMIN_KEY))
    assert [r["request_id"] for r in admin.json()["requests"]] == ["alice-request"]
    assert admin.json()["requests"][0]["client_id"] == "alice"


def test_cancel_is_owner_only_and_transitions_the_record_once():
    client = _client()

    denied = client.post("/queue/request/alice-request/cancel", headers=_auth(BOB_KEY))
    assert denied.status_code == 404

    ok = client.post("/queue/request/alice-request/cancel", headers=_auth(ALICE_KEY))
    assert ok.status_code == 200
    assert ok.json()["status"] == "cancelled"
    assert client.record.state == CANCELLED

    # A second cancel must not claim to have interrupted anything.
    again = client.post("/queue/request/alice-request/cancel", headers=_auth(ALICE_KEY))
    assert again.status_code == 409


def test_cancel_after_dispatch_reports_conflict_not_success():
    client = _client()
    client.app_state.tracking.mark_dispatched("alice-request")
    response = client.post("/queue/request/alice-request/cancel", headers=_auth(ALICE_KEY))
    assert response.status_code == 409
    assert response.json()["state"] == "generating"
    client.app_state.queue_manager.cancel.assert_not_awaited()


def test_whoami_reports_the_scope_the_key_really_has():
    client = _client()
    assert client.get("/queue/whoami", headers=_auth(ALICE_KEY)).json()["management"] is False
    assert client.get("/queue/whoami", headers=_auth(ADMIN_KEY)).json()["management"] is True


def test_health_advertises_the_status_capability_without_auth():
    client = _client()
    response = client.get("/health")
    assert response.status_code == 200
    assert STATUS_CAPABILITY in response.json()["capabilities"]


# ---------------------------------------------------------------------------
# End to end through the queue: queued -> generating -> completed
# ---------------------------------------------------------------------------


def _request(request_id: str, path: str = "/api/chat") -> Request:
    scope = {
        "type": "http",
        "method": "POST",
        "path": path,
        "query_string": b"",
        "headers": [],
    }
    request = Request(scope)
    request.state.request_id = request_id
    return request


async def test_request_moves_from_queued_to_generating_to_completed():
    cfg = make_config(max_concurrent=1)
    qm = PriorityQueueManager(cfg.queue, max_concurrent=1)
    registry = RequestRegistry()

    state = MagicMock(spec=AppState)
    state.config = cfg
    state.tracking = registry
    state.queue_manager = qm
    state.embedding_cache = None
    state.concurrency_manager = None
    state.client_stats = {}
    state.http_client = AsyncMock()
    state.routing_table = MagicMock()

    started = asyncio.Event()

    async def slow_dispatch(**_kwargs):
        started.set()
        await asyncio.sleep(0.02)
        return JSONResponse(status_code=200, content={"message": {"content": "hi"}})

    qm.start_workers()
    try:
        with (
            patch(
                "ollama_queue_proxy.main.read_body",
                new=AsyncMock(return_value=(b'{"model":"qwen"}', None)),
            ),
            patch("ollama_queue_proxy.main.dispatch_request", new=slow_dispatch),
        ):
            task = asyncio.create_task(
                main._enqueue_request(
                    request=_request("e2e-1"),
                    client_id="alice",
                    tier="normal",
                    state=state,
                )
            )
            await started.wait()
            assert registry.get("e2e-1").state == "generating"
            assert registry.get("e2e-1").final_wait_ms is not None

            response = await task
            assert response.status_code == 200
            record = registry.get("e2e-1")
            assert record.state == COMPLETED
            assert record.final_wait_ms is not None
    finally:
        await qm.stop_workers()


async def test_rejected_request_is_recorded_as_rejected():
    cfg = make_config(max_concurrent=1)
    cfg.queue.normal.max_depth = 1
    qm = PriorityQueueManager(cfg.queue, max_concurrent=1)
    registry = RequestRegistry()

    state = MagicMock(spec=AppState)
    state.config = cfg
    state.tracking = registry
    state.queue_manager = qm
    state.embedding_cache = None
    state.concurrency_manager = None
    state.client_stats = {}
    state.http_client = AsyncMock()
    state.routing_table = MagicMock()

    # Fill the tier without starting workers, then ask for one more.
    await qm.enqueue(_item("occupied", "normal"))
    with patch(
        "ollama_queue_proxy.main.read_body",
        new=AsyncMock(return_value=(b'{"model":"qwen"}', None)),
    ):
        response = await main._enqueue_request(
            request=_request("overflow"),
            client_id="alice",
            tier="normal",
            state=state,
        )

    assert response.status_code == 503
    assert registry.get("overflow").state == "rejected"


def test_the_request_id_header_is_accepted_before_inference_starts():
    """WBIT generates the id itself so it can poll before any byte comes back."""
    client = _client()
    response = client.get(
        "/queue/request/alice-request",
        headers={**_auth(ALICE_KEY), "X-Request-ID": "caller-supplied-id"},
    )
    assert response.headers["x-request-id"] == "caller-supplied-id"


def test_a_malformed_request_id_is_replaced_not_echoed():
    client = _client()
    response = client.get(
        "/queue/request/alice-request",
        headers={**_auth(ALICE_KEY), "X-Request-ID": "bad id\ninjected: value"},
    )
    echoed = response.headers["x-request-id"]
    assert "\n" not in echoed and " " not in echoed
    assert echoed != "bad id\ninjected: value"
