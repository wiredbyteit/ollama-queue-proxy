# Integrations

Optional client-side glue for applications that can show queue state but cannot
set request headers. None of this is required for the proxy to work.

The contract they use is [`docs/queue-status-api.md`](../docs/queue-status-api.md).

## Open WebUI

`openwebui/wbit_queue_status.py` is a native Filter Function that mirrors queue
state into Open WebUI's status line. It does not fork Open WebUI, add a
container, or rebuild the proxy.

### Install

1. Admin Panel → Functions → **+** → paste the file (or upload it).
2. Save, then open the function's Valves:

   | Valve | Default | Meaning |
   | --- | --- | --- |
   | `OLLAMA_QUEUE_BASE_URL` | `http://192.168.20.43:11435` | Proxy base URL. Port 11435, not 11434. Leave empty to disable the filter. |
   | `OLLAMA_QUEUE_API_KEY` | empty | **The same restricted key the Open WebUI Ollama connection uses.** `/queue/requests` only returns that key's own requests, so no management key is needed. The key is never shown in a status message or written to a log. |
   | `POLL_SECONDS` | `2.0` | Seconds between checks while waiting (0.5–30). Doubles after a minute of waiting, quadruples after five. |
   | `DISCOVERY_SECONDS` | `20.0` | How long to wait for the request to appear in the queue before reporting that it is not there (2–120). |
   | `MAX_WAIT_SECONDS` | `900` | Stop reporting after this long (30–7200). Inference is not affected. |

3. Enable the function for the models you chat with.

Valves live in `Filter.Valves`, which is what Open WebUI instantiates when it
loads the function. A valve class declared outside `Filter` leaves the settings
panel showing "No valves" and silently ignores saved values.

### Optional: exact correlation

Open WebUI filters cannot set outbound HTTP headers, but each connection can.
Add a header to the Ollama connection:

- Admin Panel → Settings → Connections → the Ollama connection → **Headers**:

  ```json
  { "X-Request-ID": "{{CHAT_ID}}" }
  ```

`{{CHAT_ID}}` is filled in per request by Open WebUI. The proxy records that id
(it accepts 1–128 characters of `[A-Za-z0-9._:-]`) and the filter then reads
`GET /queue/request/{{chat id}}`, whose ownership check already limits the answer
to that key.

With this header the filter shows the scheduler's own rank, without a `~`:

```
Queued #2 · waiting 14s
```

Without it, the filter lists the key's own requests and adopts the oldest one
created after this turn started. Attribution is then unproven, so the rank keeps
its `~` and the word `approximate` **even when the proxy reports
`position_exact: true`**. Those are two different facts: the proxy knows the
rank is right, the filter cannot prove the rank belongs to this chat.

To make the pairing per turn rather than per chat, use
`"{{CHAT_ID}}:{{MESSAGE_ID}}"` instead; the filter tries that id first.

### What it shows

| Situation | Status line |
| --- | --- |
| Request has not reached the proxy yet | `Waiting for the Ollama queue` |
| Waiting, approximate | `Queued ~2 · waiting 14s · approximate` |
| Waiting, exact | `Queued #2 · waiting 14s` |
| Dispatched | `Ollama is generating`, then the watcher stops |
| Cancelled, failed, expired, rejected | `Ollama request cancelled` (etc.), then it stops |
| No queue entry after the discovery window | `This request is not in the Ollama queue` |
| Proxy down | `Ollama queue status is unavailable; generation is unaffected` |
| Proxy without the queue API (plain Ollama) | `Ollama queue status is not available on this server` |
| Key rejected | `Ollama queue status: the proxy rejected the configured key` |
| Monitoring timeout | `Ollama queue status timed out · generation is unaffected` |

Generation is never assumed because nothing matched. A missing record during
discovery is reported as exactly that.

### Cost

One `asyncio` task per turn, no threads, no polling while idle. About one small
GET every two seconds while the request waits, backing off to every four, then
every eight seconds during a long wait; two GETs per cycle until the request's
id is known, because the exact lookup is tried before the list. The task is
cancelled by `outlet`, by a terminal state, by dispatch and by the timeout, and
is removed from the filter's table when it finishes.

Measured on the v0.6.0 proxy with one mock upstream and `max_concurrent: 1`:
a queued turn used 4 GETs, an immediately dispatched turn 1, a rejected key 1,
an unreachable proxy 2.

### Limitations (real, not incidental)

- **Approximate attribution without the header.** The filter can only narrow
  candidates by key, model, state and creation time. Two requests from the same
  key and model that start within the same couple of seconds can be confused;
  the `~` and `approximate` text say so.
- **Clock agreement matters.** Creation times are compared across hosts. If the
  Open WebUI host and the proxy host differ by more than about two seconds, the
  approximate path can miss its own request (it then reports "not in the
  queue"), and the header path is preferable.
- **The `{{CHAT_ID}}` header applies to the whole connection**, so every request
  from that connection carries it. Nothing else needs it; the proxy only uses it
  as an id.
- **No cancel control.** Cancelling stays Open WebUI's Stop button; the proxy
  removes the waiting item when the connection closes. The filter never calls
  `/cancel`, so it cannot cancel anything by accident.
- **Nothing is injected into the conversation.** `inlet` and `outlet` return the
  body unchanged, so streaming, tool calling, custom models, memory imports and
  automations keep their behaviour, and no queue text reaches a prompt, a reply
  or memory.
- **The watcher is not an error reporter.** Every failure is swallowed after at
  most one status line, so a proxy that is down or slow cannot affect a chat.

For a non-filter client that can set its own headers, the same effect is
available directly: WBIT Web Builder sends `X-Request-ID` itself (see
`src/ipc/services/local_ai_queue.ts` in the Web Builder repository).
