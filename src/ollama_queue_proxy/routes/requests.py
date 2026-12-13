"""Per-request queue status and cancellation.

`GET  /queue/request/{request_id}`        — one request, own or (management) any
`POST /queue/request/{request_id}/cancel` — cancel a WAITING request
`GET  /queue/requests`                    — own requests, or all for management
`GET  /queue/whoami`                      — the caller's identity and scope

Ownership is the whole point: a client may inspect and cancel its own requests
only. A management key keeps the administrative view it already had. A request
that belongs to someone else answers exactly like a request that does not
exist — 404 — so the endpoint cannot be used to enumerate other clients' work.

Nothing here returns a prompt, a response, a credential or a body. The record
holds scheduling metadata only.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from ..auth import require_identity
from ..tracking import STATUS_API_VERSION, STATUS_CAPABILITY, request_payload

if TYPE_CHECKING:
    from ..main import AppState

router = APIRouter()

VALID_TIERS = ("high", "normal", "low")


def _scope_name(key_cfg) -> str:
    return getattr(key_cfg, "scope", "inference") if key_cfg is not None else "inference"


def _may_see_all(key_cfg) -> bool:
    """Administrative monitoring is a management-scope privilege.

    `read` can see the proxy's aggregate state (`/queue/status`, `/metrics`) but
    not other clients' individual requests. That is the same distinction the
    dashboard's read-only contract already made; it is enforced here rather than
    by how the page happens to be reached.
    """
    return key_cfg is not None and key_cfg.allows("management")


def _not_found(request: Request) -> JSONResponse:
    """One body for "no such request" and "not yours".

    Identical by construction: if a denial carried even a different correlation
    field, a caller could tell the two apart and use the endpoint to learn that
    a given request id exists.
    """
    return JSONResponse(
        status_code=404,
        content={
            "error": "unknown request id",
            "request_id": getattr(request.state, "request_id", "unknown"),
        },
    )


def _payload_for(state: AppState, record, *, cancellable: bool) -> dict:
    queue_position = None
    if record.state == "queued":
        queue_position = state.queue_manager.position_of(record.request_id)
    return request_payload(
        record,
        queue_position=queue_position,
        cancellable=cancellable,
    )


@router.get("/queue/request/{request_id}")
async def queue_request_status(request: Request, request_id: str, response: Response):
    key_cfg, err = await require_identity(request, "read")
    if err:
        return err

    state: AppState = request.app.state.oqp
    tracking = state.tracking
    if tracking is None or not tracking.enabled:
        return JSONResponse(
            status_code=404,
            content={
                "error": "request tracking is disabled",
                "request_id": getattr(request.state, "request_id", "unknown"),
            },
        )

    record = tracking.get(request_id)
    if record is None:
        response = _not_found(request)
        response.headers["Cache-Control"] = "no-store"
        return response

    if (
        key_cfg is not None
        and not _may_see_all(key_cfg)
        and not tracking.owned_by(record, key_cfg.client_id)
    ):
        return _not_found(request)

    # Caller-supplied ids are echoed back, so make sure a proxy in front of this
    # one cannot cache one client's status for another.
    response.headers["Cache-Control"] = "no-store"

    return _payload_for(state, record, cancellable=state.queue_manager is not None)


@router.post("/queue/request/{request_id}/cancel")
async def queue_request_cancel(request: Request, request_id: str):
    key_cfg, err = await require_identity(request, "read")
    if err:
        return err

    state: AppState = request.app.state.oqp
    tracking = state.tracking
    if tracking is None or not tracking.enabled:
        return JSONResponse(status_code=404, content={"error": "request tracking is disabled"})
    if state.queue_manager is None:
        return JSONResponse(status_code=503, content={"error": "queue unavailable"})

    record = tracking.get(request_id)
    if record is None:
        return _not_found(request)
    if (
        key_cfg is not None
        and not _may_see_all(key_cfg)
        and not tracking.owned_by(record, key_cfg.client_id)
    ):
        return _not_found(request)

    if record.state != "queued":
        # Already dispatched, finished, or cancelled. Never pretend a cancel
        # interrupted generation the proxy cannot actually stop.
        return JSONResponse(
            status_code=409,
            content={
                "error": "request is no longer waiting",
                "state": record.state,
                "request_id": record.request_id,
            },
        )

    cancelled = await state.queue_manager.cancel(request_id)
    if not cancelled:
        # Lost the race to a worker that just dequeued it.
        return JSONResponse(
            status_code=409,
            content={
                "error": "request is no longer waiting",
                "state": record.state,
                "request_id": record.request_id,
            },
        )
    tracking.finish(request_id, "cancelled", detail="cancelled by caller")
    return {"status": "cancelled", "request_id": request_id}


@router.get("/queue/requests")
async def queue_requests(request: Request):
    """Waiting and active requests, for the dashboard and for a client's own view.

    Management sees every client and gets the client id; everyone else sees only
    its own requests and no per-client field it does not already own.
    """
    key_cfg, err = await require_identity(request, "read")
    if err:
        return err

    state: AppState = request.app.state.oqp
    tracking = state.tracking
    if tracking is None or not tracking.enabled:
        return {
            "api_version": STATUS_API_VERSION,
            "capabilities": [],
            "requests": [],
        }

    # Auth off is single-tenant by definition (the documented caveat in README),
    # so there is no other client to protect there.
    see_all = key_cfg is None or _may_see_all(key_cfg)
    own_id = key_cfg.client_id if key_cfg is not None else None
    records = tracking.items(include_terminal=False)

    out = []
    for record in records:
        if not see_all and not tracking.owned_by(record, own_id):
            continue
        item = _payload_for(state, record, cancellable=True)
        if see_all:
            item["client_id"] = record.client_id
        out.append(item)

    # Waiting first, in dispatch order, then generating.
    out.sort(
        key=lambda r: (
            0 if r["state"] == "queued" else 1,
            r["position"] if r["position"] is not None else 10**9,
        )
    )

    return {
        "api_version": STATUS_API_VERSION,
        "capabilities": [STATUS_CAPABILITY],
        "active": sum(1 for r in out if r["state"] == "generating"),
        "waiting": sum(1 for r in out if r["state"] == "queued"),
        "requests": out,
    }


@router.get("/queue/whoami")
async def queue_whoami(request: Request):
    """Identity and scope of the presented key, for UI that must adapt per key."""
    key_cfg, err = await require_identity(request, "read")
    if err:
        return err

    state: AppState = request.app.state.oqp
    return {
        "api_version": STATUS_API_VERSION,
        "capabilities": [STATUS_CAPABILITY],
        "auth_enabled": state.config.auth.enabled,
        "client_id": key_cfg.client_id if key_cfg is not None else None,
        "scope": _scope_name(key_cfg),
        "management": _may_see_all(key_cfg),
        "max_priority": key_cfg.max_priority if key_cfg is not None else None,
    }
