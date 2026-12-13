"""Request middleware: request ID injection, priority header parsing."""

from __future__ import annotations

import re
import uuid

from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

#: A caller-supplied id is echoed into response headers, the status API and
#: logs. Restrict the alphabet and length so it cannot carry control characters,
#: newlines or an unbounded slug into any of those. WBIT sends UUIDs; the
#: short random fallback matches the ids this proxy has always minted.
_REQUEST_ID_RE = re.compile(r"[A-Za-z0-9._:-]{1,128}")


def _valid_request_id(value: str | None) -> str | None:
    if value and _REQUEST_ID_RE.fullmatch(value):
        return value
    return None


class RequestContextMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        # Echo a well-formed caller id, otherwise mint one. The id is what makes
        # a request queryable BEFORE inference starts, so it must exist on the
        # request the queue records, not only in the response.
        request_id = _valid_request_id(request.headers.get("X-Request-ID")) or str(uuid.uuid4())[:8]
        request.state.request_id = request_id

        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response


def parse_priority(request: Request) -> str:
    """Extract X-Queue-Priority header value; default to 'normal'."""
    raw = request.headers.get("X-Queue-Priority", "normal").lower()
    return raw if raw in ("high", "normal", "low") else "normal"


def get_client_id(request: Request) -> str | None:
    """Get caller-supplied X-Client-ID header (used when auth is disabled)."""
    return request.headers.get("X-Client-ID")
