"""
title: WBIT Ollama Queue Status
author: Wired Byte IT Solutions
version: 1.2.0
required_open_webui_version: 0.5.0
description: Show this Ollama request's place in the WBIT queue proxy.
"""

# WHAT THIS IS
#
# An Open WebUI Filter Function that mirrors queue state into Open WebUI's own
# status line. It never changes the request or the response: `inlet` returns the
# body unchanged and `outlet` returns it unchanged too, so streaming, tool
# calling, custom models, memory imports and automations behave as before.
#
# HOW IT FINDS *THIS* REQUEST
#
# A filter cannot add headers to the provider request (Open WebUI builds those
# separately), so the proxy cannot be told our request id from here. There are
# two supported ways for the id to reach the proxy, and this filter uses both:
#
#  1. Exact: add a custom header to the Ollama connection itself —
#     Admin → Settings → Connections → your Ollama connection → Headers:
#         {"X-Request-ID": "{{CHAT_ID}}"}
#     Open WebUI fills {{CHAT_ID}} per request and the proxy records it. This
#     filter knows the same chat id, so it asks the proxy about that id alone.
#     The position and the attribution are both proven, and no "~" is shown.
#
#  2. Approximate: with no such header, the filter lists the requests this API
#     key owns (`GET /queue/requests`) and adopts only one created at or after
#     this turn started. It never adopts an older request, which is how the
#     previous version could report another chat's place in line. Because the
#     attribution is unproven, the position is always shown with "~" and the
#     word "approximate", even when the proxy says the rank is exact. The
#     scheduler's rank can be exact while our claim on it is not.
#
# The filter never uses a management key: `/queue/requests` and
# `/queue/request/{id}` return only the requests the presented key owns.
#
# POLLING
#
# One asyncio task per turn, about one request every two seconds while the turn
# waits (slower after a minute, slower again after five), stopped on dispatch,
# on a terminal state, on cancellation, on `outlet` and at the timeout. Nothing
# polls while the app is idle. The timeout only stops this watcher; it never
# touches the inference request.

from __future__ import annotations

import asyncio
import contextlib
import inspect
import time
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import quote

from pydantic import BaseModel, Field

try:  # Open WebUI ships aiohttp; the requests fallback keeps the file usable.
    import aiohttp
except ImportError:  # pragma: no cover - exercised only without aiohttp
    aiohttp = None  # type: ignore[assignment]

try:  # pragma: no cover - only used when aiohttp is missing
    import requests
except ImportError:  # pragma: no cover
    requests = None  # type: ignore[assignment]


TERMINAL_STATES = {"completed", "cancelled", "canceled", "failed", "expired", "rejected"}
GENERATING_STATES = {"generating", "completed"}
AUTH_STATUSES = {401, 403, 429}


def _same_model(reported: Any, wanted: str) -> bool:
    """True when a queue record is for the model this turn asked for.

    Open WebUI sends the provider model (a workspace model's base model), so an
    exact match is the normal case. `:latest` is treated as optional because
    Ollama accepts both spellings for the same model.
    """
    if not wanted:
        return True
    if not isinstance(reported, str):
        return False
    left = reported.strip().lower()
    right = wanted.strip().lower()
    if left == right:
        return True
    return left.removesuffix(":latest") == right.removesuffix(":latest")


class Filter:
    class Valves(BaseModel):
        OLLAMA_QUEUE_BASE_URL: str = Field(
            default="http://192.168.20.43:11435",
            description="Base URL of the WBIT Ollama queue proxy (port 11435, not 11434).",
        )
        OLLAMA_QUEUE_API_KEY: str = Field(
            default="",
            description="The same restricted key the Open WebUI Ollama connection uses. "
            "A management key is never needed. It is sent as a bearer token and is never shown.",
            json_schema_extra={"input": {"type": "password"}},
        )
        POLL_SECONDS: float = Field(
            default=2.0,
            ge=0.5,
            le=30.0,
            description="Seconds between queue checks while the request waits. "
            "Slower checks follow automatically during long waits.",
        )
        DISCOVERY_SECONDS: float = Field(
            default=20.0,
            ge=2.0,
            le=120.0,
            description="How long to wait for the request to reach the proxy before reporting "
            "that it is not in the queue. Generation is never assumed during this window.",
        )
        MAX_WAIT_SECONDS: int = Field(
            default=900,
            ge=30,
            le=7200,
            description="Stop reporting after this long. The inference request itself is never "
            "cancelled or affected.",
        )

    def __init__(self) -> None:
        # Open WebUI replaces this with `Filter.Valves(**saved)`; the fields must
        # live on this nested class or the settings panel shows "No valves".
        self.valves = self.Valves()
        self._tasks: dict[str, asyncio.Task[None]] = {}

    # -- helpers ---------------------------------------------------------

    def _base_url(self) -> str:
        return (self.valves.OLLAMA_QUEUE_BASE_URL or "").strip().rstrip("/")

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        key = (self.valves.OLLAMA_QUEUE_API_KEY or "").strip()
        if key:
            headers["Authorization"] = f"Bearer {key}"
        return headers

    async def _get(
        self,
        path: str,
        session: Any = None,
    ) -> tuple[str, Any]:
        """Fetch one proxy path.

        Returns ("ok", payload), ("auth", None) when the key is rejected,
        ("not_found", None) for 404 and ("error", None) for anything else,
        including a proxy that is down. No exception escapes: a queue status
        must never affect inference.
        """
        url = f"{self._base_url()}{path}"
        headers = self._headers()
        try:
            if session is not None:
                async with session.get(url, headers=headers) as response:
                    return await self._read_response(response)
            if aiohttp is not None:
                timeout = aiohttp.ClientTimeout(total=3)
                async with (
                    aiohttp.ClientSession(timeout=timeout) as own_session,
                    own_session.get(url, headers=headers) as response,
                ):
                    return await self._read_response(response)
            if requests is None:  # pragma: no cover - neither client installed
                return "error", None
            return await asyncio.to_thread(self._blocking_get, url, headers)
        except Exception:
            return "error", None

    @staticmethod
    async def _read_response(response: Any) -> tuple[str, Any]:
        if response.status in AUTH_STATUSES:
            return "auth", None
        if response.status == 404:
            return "not_found", None
        if response.status != 200:
            return "error", None
        try:
            return "ok", await response.json()
        except Exception:
            return "error", None

    @staticmethod
    def _blocking_get(url: str, headers: dict[str, str]) -> tuple[str, Any]:  # pragma: no cover
        try:
            response = requests.get(url, headers=headers, timeout=3)
        except Exception:
            return "error", None
        if response.status_code in AUTH_STATUSES:
            return "auth", None
        if response.status_code == 404:
            return "not_found", None
        if response.status_code != 200:
            return "error", None
        try:
            return "ok", response.json()
        except ValueError:
            return "error", None

    async def _emit(
        self,
        emitter: Callable[[dict[str, Any]], Any] | None,
        text: str,
        done: bool = False,
    ) -> None:
        """Send one status line, awaiting the emitter when it returns a coroutine.

        Open WebUI's emitter is async. A status line must never fail the chat, so
        every failure here is swallowed.
        """
        if not emitter:
            return
        payload = {"type": "status", "data": {"description": text, "done": done}}
        try:
            result = emitter(payload)
            if inspect.isawaitable(result):
                await result
        except Exception:
            pass

    def _interval(self, elapsed: float) -> float:
        """Poll about every two seconds, then back off during a long wait."""
        base = max(0.01, float(self.valves.POLL_SECONDS))
        if elapsed >= 300:
            return min(30.0, base * 4)
        if elapsed >= 60:
            return min(30.0, base * 2)
        return base

    @staticmethod
    def _describe(record: dict[str, Any], exact: bool) -> str:
        position = record.get("position")
        wait_ms = int(record.get("wait_ms") or 0)
        minutes, seconds = divmod(max(0, wait_ms) // 1000, 60)
        waited = f"{minutes}m {seconds}s" if minutes else f"{seconds}s"
        if position is None:
            suffix = "" if exact else " · approximate"
            return f"Waiting for Ollama ({waited}){suffix}"
        if exact:
            return f"Queued #{position} · waiting {waited}"
        return f"Queued ~{position} · waiting {waited} · approximate"

    def _match(
        self,
        payload: Any,
        model: str,
        started_wall: float,
    ) -> dict[str, Any] | None:
        """The oldest request this turn could plausibly own.

        Two records are excluded even though the key owns them:

        - anything created well before this turn (another chat's request), and
        - anything already generating at that point, since our request cannot
          reach the proxy before this filter's `inlet` has run.

        The remaining allowance of two seconds covers clock difference between
        the Open WebUI host and the proxy host. It is why the result is still
        labelled approximate.
        """
        if not isinstance(payload, dict):
            return None
        items = [item for item in payload.get("requests") or [] if isinstance(item, dict)]
        candidates = [item for item in items if _same_model(item.get("model"), model)]
        candidates.sort(key=lambda item: float(item.get("created_at") or 0))
        slack = 2.0
        for item in candidates:
            created = float(item.get("created_at") or 0)
            if created < started_wall - slack:
                continue
            if created < started_wall and str(item.get("state")) in GENERATING_STATES:
                continue
            return item
        return None

    def _key(self, chat_id: str | None, body: dict) -> str:
        if chat_id:
            return f"chat:{chat_id}"
        if isinstance(body, dict) and body.get("chat_id"):
            return f"chat:{body.get('chat_id')}"
        return f"body:{id(body)}"

    def _correlation_ids(self, chat_id: str | None, message_id: str | None) -> list[str]:
        """Ids the proxy may know this request by, most specific first."""
        ids: list[str] = []
        if chat_id and message_id:
            ids.append(f"{chat_id}:{message_id}")
        if chat_id:
            ids.append(str(chat_id))
        return ids

    # -- watcher ---------------------------------------------------------

    async def _watch(self, ctx: dict[str, Any]) -> None:
        started = time.monotonic()
        started_wall = ctx["started_wall"]
        deadline = started + float(self.valves.MAX_WAIT_SECONDS)
        discovery_until = started + float(self.valves.DISCOVERY_SECONDS)
        emitter = ctx["emitter"]
        model = ctx["model"]
        targets: list[str] = list(ctx["ids"])
        record_id: str | None = None
        attributed_exactly = False
        approximated = False
        last_text: str | None = None
        session = None
        try:
            if aiohttp is not None:
                session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3))
            while True:
                now = time.monotonic()
                if now >= deadline:
                    await self._emit(
                        emitter,
                        "Ollama queue status timed out · generation is unaffected",
                        True,
                    )
                    return

                record: dict[str, Any] | None = None
                failure: str | None = None

                # 1. Proven attribution: the proxy recorded one of our ids.
                if record_id is not None:
                    status, payload = await self._get(f"/queue/request/{quote(record_id)}", session)
                    if status == "auth":
                        await self._emit_auth_problem(emitter)
                        return
                    if status == "ok" and isinstance(payload, dict):
                        record = payload
                    elif status == "error":
                        failure = "error"
                elif targets:
                    for target in targets:
                        status, payload = await self._get(
                            f"/queue/request/{quote(target)}", session
                        )
                        if status == "auth":
                            await self._emit_auth_problem(emitter)
                            return
                        if status == "ok" and isinstance(payload, dict):
                            record = payload
                            record_id = str(payload.get("request_id") or target)
                            attributed_exactly = True
                            approximated = False
                            break
                        if status == "error":
                            failure = "error"

                # 2. Fallback: our key's own queue, either because no header is
                #    configured or because the record is not there yet.
                if record is None and record_id is None and failure != "error":
                    status, payload = await self._get("/queue/requests", session)
                    if status == "auth":
                        await self._emit_auth_problem(emitter)
                        return
                    if status == "ok":
                        record = self._match(payload, model, started_wall)
                        if record is not None:
                            record_id = str(record.get("request_id") or "") or None
                            approximated = True
                    else:
                        failure = status

                if record is None:
                    if now < discovery_until:
                        # The request has not reached the proxy yet. Say so; do
                        # not claim generation.
                        if last_text != "Waiting for the Ollama queue":
                            last_text = "Waiting for the Ollama queue"
                            await self._emit(emitter, last_text, False)
                    elif failure == "not_found":
                        # An ordinary Ollama server: no queue API at all.
                        await self._emit(
                            emitter,
                            "Ollama queue status is not available on this server",
                            True,
                        )
                        return
                    elif failure == "error":
                        await self._emit(
                            emitter,
                            "Ollama queue status is unavailable; generation is unaffected",
                            True,
                        )
                        return
                    else:
                        await self._emit(
                            emitter,
                            "This request is not in the Ollama queue",
                            True,
                        )
                        return
                else:
                    state = str(record.get("state") or "")
                    if state in GENERATING_STATES:
                        # Open WebUI's own generation indicator takes over.
                        await self._emit(emitter, "Ollama is generating", False)
                        return
                    if state in TERMINAL_STATES:
                        label = "cancelled" if state == "canceled" else state
                        await self._emit(emitter, f"Ollama request {label}", True)
                        return
                    exact = attributed_exactly and not approximated
                    text = self._describe(record, exact=exact)
                    if text != last_text:
                        last_text = text
                        await self._emit(emitter, text, False)

                await asyncio.sleep(self._interval(time.monotonic() - started))
        except asyncio.CancelledError:
            raise
        except Exception:
            # Never let a status failure reach the chat.
            pass
        finally:
            if session is not None:
                with contextlib.suppress(Exception):
                    await session.close()

    async def _emit_auth_problem(
        self,
        emitter: Callable[[dict[str, Any]], Awaitable[Any] | Any] | None,
    ) -> None:
        await self._emit(
            emitter,
            "Ollama queue status: the proxy rejected the configured key",
            True,
        )

    # -- Open WebUI hooks ------------------------------------------------

    async def inlet(
        self,
        body: dict,
        __event_emitter__=None,
        __model__=None,
        __metadata__=None,
        __chat_id__=None,
        __message_id__=None,
        **kwargs,
    ) -> dict:
        # No emitter means an API caller with no visible chat; nothing to show.
        if not __event_emitter__ or not self._base_url():
            return body

        metadata = __metadata__ if isinstance(__metadata__, dict) else {}
        chat_id = __chat_id__ or metadata.get("chat_id")
        message_id = __message_id__ or metadata.get("message_id")
        model = self._model_name(body, __model__)

        key = self._key(str(chat_id) if chat_id else None, body)
        previous = self._tasks.get(key)
        if previous is not None and not previous.done():
            previous.cancel()

        ctx = {
            "emitter": __event_emitter__,
            "model": model,
            "ids": self._correlation_ids(
                str(chat_id) if chat_id else None,
                str(message_id) if message_id else None,
            ),
            "started_wall": time.time(),
        }
        task = asyncio.create_task(self._watch(ctx))
        self._tasks[key] = task
        task.add_done_callback(lambda finished, k=key: self._forget(k, finished))
        return body

    async def outlet(self, body: dict, **kwargs) -> dict:
        # The reply is never altered: queue state belongs in the status line.
        if isinstance(body, dict):
            key = self._key(None, body)
            task = self._tasks.pop(key, None)
            if task is not None and not task.done():
                task.cancel()
        return body

    # -- internals -------------------------------------------------------

    @staticmethod
    def _model_name(body: Any, model_info: Any) -> str:
        """The provider model id, resolving workspace model aliases."""
        if isinstance(model_info, dict):
            info = model_info.get("info")
            if isinstance(info, dict) and info.get("base_model_id"):
                return str(info["base_model_id"])
            if model_info.get("base_model_id"):
                return str(model_info["base_model_id"])
        if isinstance(body, dict):
            return str(body.get("model") or "")
        return ""

    def _forget(self, key: str, task: asyncio.Task[None]) -> None:
        if self._tasks.get(key) is task:
            self._tasks.pop(key, None)
