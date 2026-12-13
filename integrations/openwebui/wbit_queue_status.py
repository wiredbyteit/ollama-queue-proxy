"""
title: WBIT Ollama Queue Status
author: Wired Byte IT Solutions
version: 1.0.0
required_open_webui_version: 0.5.0
description: Show this Ollama request's place in the WBIT queue proxy.
"""

# WHAT THIS IS
#
# An Open WebUI Filter Function that shows queue state through Open WebUI's own
# status line. It does not replace Open WebUI, does not change its spinner, and
# does not touch the request: `inlet` returns the body unchanged and `outlet`
# returns the response unchanged, so tool calling, streaming, automations and
# native Ollama requests behave exactly as before.
#
# WHAT IT CAN AND CANNOT KNOW — read this before filing a bug
#
# Open WebUI's Ollama connection sends `Authorization: Bearer <key>` and offers
# no way for a filter to add headers. So the proxy mints its own request id and
# this filter cannot learn it. Instead it asks `GET /queue/requests`, which
# returns only THIS key's pending requests, and takes the oldest queued request
# for the same model. That is exact while one user is generating. With several
# concurrent users on the same key it is a best effort and may report another
# user's place in line. Positions are therefore shown as approximate ("~2") and
# are never presented as this request's exact rank.
#
# The proxy's own WBIT Web Builder client sends its own X-Request-ID and gets an
# exact position; that is the recommended integration when the client can set
# headers (see docs/queue-status-api.md).

import threading
import time
from typing import Any

import requests
from pydantic import BaseModel, Field


class Valve(BaseModel):
    OLLAMA_QUEUE_BASE_URL: str = Field(
        default="http://192.168.20.43:11435",
        description="Base URL of the WBIT Ollama queue proxy (port 11435, not 11434).",
    )
    OLLAMA_QUEUE_API_KEY: str = Field(
        default="",
        description="Key for this Open WebUI connection. Must be the same key Open WebUI uses, "
        "or /queue/requests returns nothing for it.",
    )
    POLL_SECONDS: float = Field(default=2.0, description="Seconds between queue checks.")
    MAX_WAIT_SECONDS: int = Field(
        default=900,
        description="Stop reporting after this long. The request itself is never aborted.",
    )


class Filter:
    class Valves(BaseModel):
        pass

    def __init__(self):
        self.valves = Valve()
        self._threads: dict[str, threading.Thread] = {}

    # -- helpers ---------------------------------------------------------

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.valves.OLLAMA_QUEUE_API_KEY:
            headers["Authorization"] = f"Bearer {self.valves.OLLAMA_QUEUE_API_KEY}"
        return headers

    def _pending(self, model: str) -> dict[str, Any] | None:
        url = f"{self.valves.OLLAMA_QUEUE_BASE_URL.rstrip('/')}/queue/requests"
        try:
            response = requests.get(url, headers=self._headers(), timeout=3)
            if response.status_code != 200:
                return None
            payload = response.json()
        except (requests.RequestException, ValueError):
            return None

        waiting = [
            item
            for item in payload.get("requests", [])
            if item.get("state") == "queued" and (not model or item.get("model") == model)
        ]
        if not waiting:
            return None
        waiting.sort(key=lambda item: item.get("elapsed_ms") or 0, reverse=True)
        return waiting[0]

    def _emit(self, emitter, description: str, done: bool = False) -> None:
        if not emitter:
            return
        try:
            emitter({"type": "status", "data": {"description": description, "done": done}})
        except Exception:
            # A status line must never fail the chat.
            pass

    def _watch(self, model: str, emitter) -> None:
        started = time.monotonic()
        last = None
        while time.monotonic() - started < self.valves.MAX_WAIT_SECONDS:
            pending = self._pending(model)
            if pending is None:
                # Either dispatched (state moved on) or nothing matched. Stop;
                # Open WebUI's own generation indicator takes over from here.
                self._emit(emitter, "Ollama is generating", done=False)
                return

            position = pending.get("position")
            wait_ms = pending.get("wait_ms") or 0
            minutes, seconds = divmod(int(wait_ms / 1000), 60)
            waited = f"{minutes}m {seconds}s" if minutes else f"{seconds}s"
            approximate = "" if pending.get("position_exact") else "~"
            if position is None:
                text = f"Waiting for Ollama ({waited})"
            else:
                text = f"Queued {approximate}{position} · waiting {waited}"

            if text != last:
                self._emit(emitter, text, done=False)
                last = text

            time.sleep(max(0.5, self.valves.POLL_SECONDS))

        self._emit(emitter, "Ollama queue wait timed out", done=True)

    # -- Open WebUI hooks ------------------------------------------------

    async def inlet(self, body: dict, __event_emitter__=None, __user__=None, **kwargs):
        model = body.get("model", "") if isinstance(body, dict) else ""
        key = f"{model}:{id(body)}"
        # One watcher per request, never per user or per page: a second call for
        # the same body would double the polling against the proxy.
        if key in self._threads and self._threads[key].is_alive():
            return body
        thread = threading.Thread(
            target=self._watch, args=(model, __event_emitter__), daemon=True
        )
        self._threads = {k: v for k, v in self._threads.items() if v.is_alive()}
        self._threads[key] = thread
        thread.start()
        return body

    async def outlet(self, body: dict, **kwargs):
        # Never alter the response: queue state belongs in the status line, not
        # in the model's content.
        return body
