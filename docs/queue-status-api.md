# Queue status API (v1)

A small, versioned contract for applications that want to show what the queue is
doing for ONE request: WBIT Web Builder, Open WebUI through a filter, a status
widget, or anything else written later.

Nothing here is required to use the proxy. An unmodified Ollama or
OpenAI-compatible client keeps working and never sees a queue message injected
into its response.

## Detect support

```
GET /health
```

No authentication. The response is a liveness probe and a capability list:

```json
{
  "status": "ok",
  "api_version": 1,
  "capabilities": ["queue.request.status/v1"]
}
```

A plain Ollama server answers `200 Ollama is running` as text and no JSON, so the
absence of the capability id — or any error — means "fall back to an ordinary
spinner". Probe once per endpoint and cache the answer; do not poll `/health`.

## Ask for an id before inference

Send your own correlation id:

```
POST /api/chat
X-Request-ID: 7b0c2f14-9f3e-4f3b-8f0a-2a1e0e6c9f21
X-Queue-Priority: high
Authorization: Bearer <key>
```

Rules:

- `X-Request-ID` must match `[A-Za-z0-9._:-]{1,128}`. Anything else is replaced
  with a generated id, so check the response header if you are unsure.
- The id appears in the response headers and every error body.
- `X-Queue-Priority` is a request, not a grant: the proxy caps it to the key's
  `max_priority`.

If you cannot set headers (Open WebUI's Ollama provider, for example), read the
next section's caveat.

## Read one request

```
GET /queue/request/{request_id}
Authorization: Bearer <key>
```

`read` scope is enough. A key sees only requests it admitted; a `management` key
sees any. Another client's id answers exactly like a missing id.

```json
{
  "api_version": 1,
  "request_id": "7b0c2f14-9f3e-4f3b-8f0a-2a1e0e6c9f21",
  "state": "queued",
  "priority": "high",
  "position": 2,
  "position_exact": true,
  "requests_ahead": 1,
  "wait_ms": 4312,
  "final_wait_ms": null,
  "elapsed_ms": 4312,
  "model": "qwen3.6:35b",
  "endpoint": "/api/chat",
  "created_at": 1797043200.51,
  "finished_at": null,
  "cancellable": true,
  "detail": null
}
```

| Field | Meaning |
|-------|---------|
| `state` | `queued`, `generating`, `completed`, `cancelled`, `expired`, `rejected`, `failed` |
| `priority` | Effective tier after the key's ceiling |
| `position` | Place in the scheduler's real order (tier first, then arrival, all tiers counted). `null` unless queued |
| `position_exact` | `false` when the rank cannot be proven — the item was just dequeued, the tier is paused, or tracking lost the entry. Never treat `false` as a place in line |
| `requests_ahead` | `position - 1`, or `null` |
| `wait_ms` | Time in queue so far, or the final wait once dispatched |
| `final_wait_ms` | Frozen at dispatch. Does not grow during generation |
| `elapsed_ms` | Time since the request reached the proxy |
| `cancellable` | True only while the request is still `queued` |
| `detail` | Short internal reason for a failure state. No prompt or response text |

Positions move: a higher-priority arrival takes a place ahead of you. Poll about
every 2 seconds **only while `state` is `queued`**. Stop on `generating`, on any
terminal state, or when the client cancels.

Status codes:

- `404` — unknown id, tracking disabled, or not yours.
- `401` / `403` — authentication and scope, as everywhere else.
- `200` — otherwise. `Cache-Control: no-store` is set.

## Cancel a waiting request

```
POST /queue/request/{request_id}/cancel
Authorization: Bearer <key>
```

Same ownership rules. `200 {"status":"cancelled"}` when the item was still
waiting; `409` with the current `state` once a worker has taken it. Cancelling
is best-effort: always keep your own abort control, and never resubmit a request
that may have started.

## List pending requests

```
GET /queue/requests
```

Own requests for `read`/`inference` keys; every client's for `management`, which
also gets a `client_id` per row. Bounded to requests that are queued or
generating.

## Identity

```
GET /queue/whoami
```

```json
{
  "api_version": 1,
  "capabilities": ["queue.request.status/v1"],
  "auth_enabled": true,
  "client_id": "wbit",
  "scope": "inference",
  "management": false,
  "max_priority": "high"
}
```

Use this to decide whether to draw an administrative control. With
`auth.enabled: false` the proxy is single-tenant by definition and the caller is
treated as trusted.

## Compatibility rules for this contract

- `api_version` is bumped only for a breaking change. New fields are additive.
- `capabilities` ids are stable. A new feature appends one; nothing is renamed.
- No prompt, response, credential, header value or request body is ever part of
  a status payload.
