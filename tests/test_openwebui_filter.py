"""Tests for the Open WebUI queue-status filter.

The filter normally runs inside Open WebUI, which is not available here. These
tests load the real file the way Open WebUI does (by path, then
`Filter.Valves(**saved)`) and drive its hooks with the same dunder arguments
Open WebUI passes (`__event_emitter__`, `__model__`, `__chat_id__`,
`__metadata__`). The proxy is replaced by a routing fake, so these tests treat
the proxy API in `docs/queue-status-api.md` as fixed and check what the filter
does with it.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pytest

FILTER_PATH = (
    Path(__file__).resolve().parents[1] / "integrations" / "openwebui" / "wbit_queue_status.py"
)


def load_filter_module() -> Any:
    spec = importlib.util.spec_from_file_location("wbit_queue_status_under_test", FILTER_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def mod() -> Any:
    return load_filter_module()


def make_filter(mod: Any, **valves: Any) -> Any:
    """Build a filter the way Open WebUI does, including persisted valves."""
    instance = mod.Filter()
    instance.valves = mod.Filter.Valves(
        OLLAMA_QUEUE_BASE_URL="http://proxy.test:11435",
        OLLAMA_QUEUE_API_KEY="restricted-key",
        **valves,
    )
    # Keep the tests fast; the real limits stay in the file and are checked below.
    instance.valves.POLL_SECONDS = 0.01
    instance.valves.DISCOVERY_SECONDS = 0.05
    instance.valves.MAX_WAIT_SECONDS = 2
    return instance


class Recorder:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    async def __call__(self, event: dict[str, Any]) -> None:
        self.events.append(event)

    @property
    def texts(self) -> list[str]:
        return [event["data"]["description"] for event in self.events]


def record(**overrides: Any) -> dict[str, Any]:
    base = {
        "request_id": "req-1",
        "state": "queued",
        "model": "qwen4:35b-a3b",
        "position": 2,
        "position_exact": False,
        "wait_ms": 4000,
        "created_at": time.time(),
    }
    base.update(overrides)
    return base


class QueueAPI:
    """The two read endpoints, routed by path.

    `/queue/requests` replays `responses` and repeats the last entry;
    `/queue/request/{id}` answers from `exact` and 404s otherwise, which is what
    a proxy without an `X-Request-ID` header does.
    """

    def __init__(
        self,
        responses: list[tuple[str, Any]] | None = None,
        exact: dict[str, Any] | None = None,
        every: tuple[str, Any] | None = None,
    ) -> None:
        self.responses = responses or [("ok", {"requests": []})]
        self.exact = exact or {}
        self.every = every
        self.calls: list[str] = []
        # A record seen once can be read by id afterwards, as on the proxy.
        self.records: dict[str, dict[str, Any]] = {}
        for _, payload in self.responses:
            self._remember(payload)

    def _remember(self, payload: Any) -> None:
        if not isinstance(payload, dict):
            return
        if "request_id" in payload:
            self.records[str(payload["request_id"])] = payload
        for item in payload.get("requests") or []:
            if isinstance(item, dict) and item.get("request_id"):
                self.records[str(item["request_id"])] = item

    def _replay(self, target: Any) -> tuple[str, Any]:
        if isinstance(target, list):
            return target.pop(0) if len(target) > 1 else target[0]
        return target

    async def __call__(self, path: str, session: Any = None) -> tuple[str, Any]:
        self.calls.append(path)
        if self.every is not None:
            return self.every
        if path.startswith("/queue/request/"):
            request_id = unquote(path.split("/queue/request/", 1)[1])
            if request_id in self.exact:
                status, payload = self._replay(self.exact[request_id])
                self._remember(payload)
                return status, payload
            if request_id in self.records:
                return "ok", self.records[request_id]
            return "not_found", None
        count = sum(1 for call in self.calls if call == "/queue/requests")
        status, payload = self.responses[min(count - 1, len(self.responses) - 1)]
        self._remember(payload)
        return status, payload

    @property
    def list_calls(self) -> list[str]:
        return [call for call in self.calls if call == "/queue/requests"]


async def start(instance: Any, **kwargs: Any) -> tuple[dict, asyncio.Task | None]:
    emitter = kwargs.pop("__event_emitter__", None) or Recorder()
    body = {"model": kwargs.pop("model", "qwen4:35b-a3b"), "messages": [], "stream": True}
    call_kwargs = {"__event_emitter__": emitter}
    call_kwargs.update(kwargs)
    returned = await instance.inlet(body, **call_kwargs)
    return returned, next(iter(instance._tasks.values()), None)


async def settle(task: asyncio.Task | None, timeout: float = 3.0) -> None:
    if task is None:
        return
    with contextlib.suppress(TimeoutError, asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(task), timeout)
    await asyncio.sleep(0.01)


async def stop(task: asyncio.Task | None) -> None:
    if task is not None and not task.done():
        task.cancel()
    await settle(task)


# -- valves -------------------------------------------------------------


def test_valves_fields_are_exposed_and_persisted(mod: Any) -> None:
    fields = set(mod.Filter.Valves.model_fields)
    assert {
        "OLLAMA_QUEUE_BASE_URL",
        "OLLAMA_QUEUE_API_KEY",
        "POLL_SECONDS",
        "DISCOVERY_SECONDS",
        "MAX_WAIT_SECONDS",
    } <= fields
    # Open WebUI does `function_module.valves = function_module.Valves(**saved)`.
    saved = {
        "OLLAMA_QUEUE_BASE_URL": "http://10.0.0.5:11435",
        "OLLAMA_QUEUE_API_KEY": "abc123",
        "POLL_SECONDS": 3.0,
        "MAX_WAIT_SECONDS": 600,
    }
    instance = mod.Filter()
    instance.valves = mod.Filter.Valves(**saved)
    assert instance.valves.OLLAMA_QUEUE_BASE_URL == "http://10.0.0.5:11435"
    assert instance.valves.OLLAMA_QUEUE_API_KEY == "abc123"
    assert instance.valves.POLL_SECONDS == 3.0
    assert instance.valves.MAX_WAIT_SECONDS == 600


def test_valves_are_on_filter_not_a_separate_class(mod: Any) -> None:
    assert hasattr(mod.Filter, "Valves")
    assert not hasattr(mod, "Valve")


def test_api_key_is_sent_as_a_bearer_token_only(mod: Any) -> None:
    instance = make_filter(mod)
    headers = instance._headers()
    assert headers["Authorization"] == "Bearer restricted-key"
    assert all(
        "restricted-key" not in value.lower() or value.startswith("Bearer ")
        for value in headers.values()
    )


# -- emitter ------------------------------------------------------------


@pytest.mark.asyncio
async def test_emitter_is_awaited_and_status_appears(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": [record(state="generating")]})])
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert emitter.events, "no status event reached the chat"
    assert emitter.events[0]["type"] == "status"
    assert emitter.events[0]["data"]["description"]


@pytest.mark.asyncio
async def test_sync_emitter_is_supported(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": [record(state="generating")]})])
    events: list[dict[str, Any]] = []
    _, task = await start(instance, __event_emitter__=events.append, __chat_id__="chat-1")
    await settle(task)
    assert events


@pytest.mark.asyncio
async def test_emitter_failure_does_not_break_watcher(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": [record(state="generating")]})])
    calls: list[int] = []

    def boom(event: dict[str, Any]) -> None:
        calls.append(1)
        raise RuntimeError("ui gone")

    _, task = await start(instance, __event_emitter__=boom, __chat_id__="chat-1")
    await settle(task)
    assert calls, "watcher stopped on the first emitter error"


# -- discovery and states ----------------------------------------------


@pytest.mark.asyncio
async def test_immediate_generation_without_queueing(mod: Any) -> None:
    instance = make_filter(mod)
    api = QueueAPI([("ok", {"requests": [record(state="generating", position=None)]})])
    instance._get = api
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert emitter.texts == ["Ollama is generating"]
    assert len(api.list_calls) == 1
    assert not instance._tasks


@pytest.mark.asyncio
async def test_request_entering_the_queue_after_inlet(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI(
        [
            ("ok", {"requests": []}),
            ("ok", {"requests": []}),
            ("ok", {"requests": [record(position=2)]}),
        ],
        exact={"req-1": [("ok", record(state="generating", position=None))]},
    )
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert emitter.texts[0] == "Waiting for the Ollama queue"
    assert emitter.texts[-1] == "Ollama is generating"
    assert any(text.startswith("Queued ~2") for text in emitter.texts)
    assert emitter.texts.index("Ollama is generating") > 0


@pytest.mark.asyncio
async def test_not_admitted_is_reported_without_claiming_generation(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": []})])
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert emitter.texts[-1] == "This request is not in the Ollama queue"
    assert emitter.events[-1]["data"]["done"] is True
    assert not any("generating" in text for text in emitter.texts)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["cancelled", "failed", "expired", "rejected"])
async def test_terminal_states_stop_the_watcher(mod: Any, state: str) -> None:
    instance = make_filter(mod)
    api = QueueAPI([("ok", {"requests": [record(state=state, position=None)]})])
    instance._get = api
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert emitter.texts == [f"Ollama request {state}"]
    assert len(api.list_calls) == 1
    assert not instance._tasks


@pytest.mark.asyncio
async def test_proxy_unavailable_after_discovery(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI(every=("error", None))
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert emitter.texts[-1] == "Ollama queue status is unavailable; generation is unaffected"
    assert not instance._tasks


@pytest.mark.asyncio
async def test_proxy_without_queue_api(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI(every=("not_found", None))
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert emitter.texts[-1] == "Ollama queue status is not available on this server"
    assert not instance._tasks


@pytest.mark.asyncio
async def test_auth_failure_is_reported_once_and_never_leaks_the_key(mod: Any) -> None:
    instance = make_filter(mod)
    instance.valves.OLLAMA_QUEUE_API_KEY = "super-secret-key"
    instance._get = QueueAPI(every=("auth", None))
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert len(emitter.texts) == 1
    assert "rejected" in emitter.texts[0]
    assert "super-secret-key" not in " ".join(emitter.texts)
    assert not instance._tasks


# -- model aliases ------------------------------------------------------


def test_workspace_model_alias_resolves_to_base_model(mod: Any) -> None:
    model_info = {
        "id": "qwen4-Importer",
        "info": {"id": "qwen4-Importer", "base_model_id": "qwen4:35b-a3b"},
    }
    assert mod.Filter._model_name({"model": "qwen4-Importer"}, model_info) == "qwen4:35b-a3b"


def test_missing_metadata_falls_back_to_body_model(mod: Any) -> None:
    assert mod.Filter._model_name({"model": "llama3:8b"}, None) == "llama3:8b"
    assert mod.Filter._model_name({"model": "llama3:8b"}, {"info": {}}) == "llama3:8b"


@pytest.mark.asyncio
async def test_alias_chat_matches_base_model_record(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": [record(model="qwen4:35b-a3b")]})])
    emitter = Recorder()
    _, task = await start(
        instance,
        __event_emitter__=emitter,
        __chat_id__="chat-1",
        model="qwen4-Importer",
        __model__={"info": {"base_model_id": "qwen4:35b-a3b"}},
    )
    await asyncio.sleep(0.06)
    await stop(task)
    assert any(text.startswith("Queued ~2") for text in emitter.texts)


# -- attribution --------------------------------------------------------


@pytest.mark.asyncio
async def test_approximate_marker_stays_even_when_position_is_exact(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": [record(position=1, position_exact=True)]})])
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await asyncio.sleep(0.06)
    await stop(task)
    assert emitter.texts[0] == "Queued ~1 · waiting 4s · approximate"


@pytest.mark.asyncio
async def test_older_queued_request_is_never_adopted(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI(
        [("ok", {"requests": [record(created_at=time.time() - 600, position=3)]})]
    )
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert not any("3" in text for text in emitter.texts)
    assert emitter.texts[-1] == "This request is not in the Ollama queue"


@pytest.mark.asyncio
async def test_generating_request_that_predates_the_turn_is_not_adopted(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI(
        [
            (
                "ok",
                {
                    "requests": [
                        # Someone else's turn, already running when ours started.
                        record(
                            request_id="other",
                            state="generating",
                            position=None,
                            created_at=time.time() - 1.0,
                        ),
                        record(request_id="mine", state="queued", position=2),
                    ]
                },
            )
        ]
    )
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await asyncio.sleep(0.06)
    await stop(task)
    assert emitter.texts[0] == "Queued ~2 · waiting 4s · approximate"
    assert "Ollama is generating" not in emitter.texts


@pytest.mark.asyncio
async def test_other_model_in_queue_is_ignored(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": [record(model="llama3:70b", position=1)]})])
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    assert emitter.texts[-1] == "This request is not in the Ollama queue"


@pytest.mark.asyncio
async def test_exact_lookup_uses_the_chat_id_from_the_connection_header(mod: Any) -> None:
    instance = make_filter(mod)
    api = QueueAPI(exact={"chat-1": ("ok", record(position=3, position_exact=True))})
    instance._get = api
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await asyncio.sleep(0.06)
    await stop(task)
    assert api.calls[0] == "/queue/request/chat-1"
    assert emitter.texts == ["Queued #3 · waiting 4s"]
    assert api.list_calls == []


@pytest.mark.asyncio
async def test_exact_lookup_tries_chat_and_message_id_first(mod: Any) -> None:
    instance = make_filter(mod)
    api = QueueAPI(exact={"chat-1:msg-1": ("ok", record(position=1, position_exact=True))})
    instance._get = api
    _, task = await start(
        instance, __chat_id__="chat-1", __message_id__="msg-1", __event_emitter__=Recorder()
    )
    await asyncio.sleep(0.03)
    await stop(task)
    assert api.calls[0] == "/queue/request/chat-1%3Amsg-1"


@pytest.mark.asyncio
async def test_exact_lookup_falls_back_when_no_header_is_configured(mod: Any) -> None:
    instance = make_filter(mod)
    api = QueueAPI([("ok", {"requests": [record(position=2)]})])
    instance._get = api
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await asyncio.sleep(0.06)
    await stop(task)
    assert emitter.texts[0] == "Queued ~2 · waiting 4s · approximate"
    assert api.calls[0] == "/queue/request/chat-1"
    assert "/queue/requests" in api.calls


@pytest.mark.asyncio
async def test_locked_record_is_polled_by_id_after_an_approximate_match(mod: Any) -> None:
    instance = make_filter(mod)
    api = QueueAPI([("ok", {"requests": [record(position=2)]})])
    instance._get = api
    _, task = await start(instance, __chat_id__="chat-1", __event_emitter__=Recorder())
    await asyncio.sleep(0.06)
    await stop(task)
    # One id probe plus one list call to find it, then that record alone.
    assert api.calls[:2] == ["/queue/request/chat-1", "/queue/requests"]
    assert api.list_calls == ["/queue/requests"]
    assert api.calls.count("/queue/request/req-1") >= 2


# -- lifecycle ----------------------------------------------------------


@pytest.mark.asyncio
async def test_one_watcher_per_chat(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": []})])
    _, first = await start(instance, __chat_id__="chat-1")
    await asyncio.sleep(0.01)
    _, second = await start(instance, __chat_id__="chat-1")
    await asyncio.sleep(0)
    assert first is not None and first.done()
    assert len(instance._tasks) == 1
    await stop(second)


@pytest.mark.asyncio
async def test_watcher_is_cleaned_up_after_completion(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": [record(state="generating")]})])
    _, task = await start(instance, __chat_id__="chat-1")
    await settle(task)
    assert instance._tasks == {}
    assert task is not None and task.done()


@pytest.mark.asyncio
async def test_outlet_returns_body_unchanged_and_cancels(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": []})])
    body = {"model": "m", "messages": [{"role": "user", "content": "hi"}], "chat_id": "chat-1"}
    await instance.inlet(body, __event_emitter__=Recorder(), __chat_id__="chat-1")
    task = instance._tasks["chat:chat-1"]
    returned = await instance.outlet(dict(body))
    await asyncio.sleep(0)
    assert returned == body
    assert task.done()
    assert instance._tasks == {}


@pytest.mark.asyncio
async def test_inlet_returns_body_unchanged(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI([("ok", {"requests": []})])
    body = {"model": "m", "messages": [{"role": "user", "content": "hi"}], "stream": True}
    returned = await instance.inlet(body, __event_emitter__=Recorder(), __chat_id__="chat-1")
    task = instance._tasks["chat:chat-1"]
    assert returned == body
    assert "queue" not in str(returned).lower()
    await stop(task)


@pytest.mark.asyncio
async def test_no_emitter_means_no_polling(mod: Any) -> None:
    instance = make_filter(mod)
    api = QueueAPI()
    instance._get = api
    body = {"model": "m", "messages": []}
    assert await instance.inlet(body, __event_emitter__=None) == body
    await asyncio.sleep(0.02)
    assert api.calls == []
    assert instance._tasks == {}


@pytest.mark.asyncio
async def test_no_base_url_means_no_polling(mod: Any) -> None:
    instance = make_filter(mod)
    instance.valves.OLLAMA_QUEUE_BASE_URL = ""
    api = QueueAPI()
    instance._get = api
    body = {"model": "m", "messages": []}
    assert await instance.inlet(body, __event_emitter__=Recorder()) == body
    await asyncio.sleep(0.02)
    assert api.calls == []


@pytest.mark.asyncio
async def test_timeout_stops_monitoring_only(mod: Any) -> None:
    instance = make_filter(mod)
    instance.valves.MAX_WAIT_SECONDS = 1
    instance.valves.POLL_SECONDS = 0.02
    instance._get = QueueAPI([("ok", {"requests": [record(position=5)]})])
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task, timeout=4.0)
    assert emitter.texts[-1] == "Ollama queue status timed out · generation is unaffected"
    assert emitter.events[-1]["data"]["done"] is True
    assert not instance._tasks


@pytest.mark.asyncio
async def test_position_changes_are_reported_and_repeats_refresh_the_wait(mod: Any) -> None:
    instance = make_filter(mod)
    instance._get = QueueAPI(
        [("ok", {"requests": [record(position=3, wait_ms=1000)]})],
        exact={
            "req-1": [
                ("ok", record(position=3, wait_ms=2000)),
                ("ok", record(position=1, wait_ms=3000)),
                ("ok", record(state="generating")),
            ]
        },
    )
    emitter = Recorder()
    _, task = await start(instance, __event_emitter__=emitter, __chat_id__="chat-1")
    await settle(task)
    texts = emitter.texts
    assert texts[0] == "Queued ~3 · waiting 1s · approximate"
    assert any(text.startswith("Queued ~1") for text in texts)
    assert texts[-1] == "Ollama is generating"
    assert not any(
        text.startswith("Queued ~3")
        for text in texts[texts.index(next(t for t in texts if t.startswith("Queued ~1"))) :]
    )


def test_backoff_after_long_waits(mod: Any) -> None:
    instance = make_filter(mod)
    instance.valves.POLL_SECONDS = 2.0
    assert instance._interval(0) == 2.0
    assert instance._interval(90) == 4.0
    assert instance._interval(400) == 8.0
