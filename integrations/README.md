# Integrations

Optional client-side glue for applications that can show queue state but cannot
set request headers. None of this is required for the proxy to work.

The contract they use is [`docs/queue-status-api.md`](../docs/queue-status-api.md).

## Open WebUI

`openwebui/wbit_queue_status.py` is a Filter Function that mirrors queue state
into Open WebUI's existing status line.

Install:

1. Admin Panel → Functions → **+** → paste the file, or upload it.
2. Save, then open the function's Valves and set:
   - `OLLAMA_QUEUE_BASE_URL` — the proxy, e.g. `http://192.168.20.43:11435`
   - `OLLAMA_QUEUE_API_KEY` — **the same key Open WebUI's Ollama connection
     uses**. `/queue/requests` only returns that key's own requests.
3. Enable the function for the models you chat with.

### What it shows

`Queued ~2 · waiting 14s`, updated about every two seconds while the request is
waiting, then `Ollama is generating` as Open WebUI's own spinner takes over.

### Limitations (real, not incidental)

- **The position is approximate and marked `~`.** Open WebUI's Ollama connection
  cannot set request headers, so a filter cannot tell the proxy which id this
  request has. The filter lists its key's pending requests and picks the oldest
  matching model. Exact with one user; best effort with several sharing the key.
- **Waiting time is per matched request**, so it carries the same caveat.
- **No cancel control.** Cancelling is Open WebUI's own Stop button; the proxy
  notices the disconnect and removes the waiting item. A filter cannot call
  cancel meaningfully because it does not hold the request id.
- **No forking or replacement of Open WebUI is needed or wanted.** Nothing here
  changes the request or the response, so native Ollama requests, tool calling,
  automations and streaming keep their behaviour.
- If the proxy is an ordinary Ollama server, `/queue/requests` answers `404` and
  the filter simply reports nothing. No error is shown to the user.

For an exact position, the client must set `X-Request-ID` itself. WBIT Web
Builder does this; see `src/ipc/services/local_ai_queue.ts` in the Web Builder
repository.
