# Production upgrade and rollback

This is the procedure for replacing a running container with the WBIT image
without losing settings, keys, mounts or port 11435, and without interrupting
work that is already generating.

The development rule that produced it: **never test against the production
proxy while it is serving**. Build and test the image somewhere else first
(CI does it on both published architectures, and a local Python run with a mock
Ollama is enough for behaviour).

## Before you start

- Image: `ghcr.io/wiredbyteit/ollama-queue-proxy:0.6.0` (also `:0.6`, `:latest`
  once the release workflow publishes it).
- Keep the existing container's settings. The example below assumes the current
  deployment: container `Ollama-Queue-Proxy`, config at
  `/mnt/cache/appdata/ollama-queue-proxy/config.yml`, keys under
  `/mnt/cache/appdata/ollama-queue-proxy/keys/`, port `11435`, upstream
  `192.168.20.43:11434`, `max_concurrent: 1`, tiers `25 / 50 / 100`.
- No config edit is required. `tracking:` has defaults (`enabled: true`,
  `max_records: 2048`, `retention_seconds: 300`). Add the block only if you want
  different values; see `config.example.yml`.
- The old image tag keeps working, so rollback is a tag change plus a restart.

## 1. Record the current container

```bash
docker inspect Ollama-Queue-Proxy \
  --format '{{.Config.Image}} {{json .HostConfig.PortBindings}} {{json .Mounts}}' \
  > /mnt/cache/appdata/ollama-queue-proxy/rollback-$(date +%F).json
docker inspect Ollama-Queue-Proxy --format '{{.Config.Image}}'   # the tag to return to
```

Do this even if you upgrade from a Compose file: the running container is the
thing you must be able to reproduce.

## 2. Pull, but do not replace yet

```bash
docker pull ghcr.io/wiredbyteit/ollama-queue-proxy:0.6.0
```

## 3. Check the image answers before anything else changes

```bash
docker run --rm -d --name oqp-verify \
  -p 127.0.0.1:21435:11435 \
  -v /mnt/cache/appdata/ollama-queue-proxy/config.yml:/app/config.yml:ro \
  -v /mnt/cache/appdata/ollama-queue-proxy/keys:/app/keys:ro \
  -e OQP_CONFIG=/app/config.yml \
  ghcr.io/wiredbyteit/ollama-queue-proxy:0.6.0

curl -s http://127.0.0.1:21435/health
# {"status":"ok","api_version":1,"capabilities":["queue.request.status/v1"]}

docker rm -f oqp-verify
```

A `401` on `/health` means you are not running this build. A `connection
refused` means the config was not found. Fix that before touching the live
container.

## 4. Replace

Keep the same mounts, the same `OQP_CONFIG`, the same `--network` mode and the
same ports. Only the image tag changes.

Compose:

```bash
docker compose pull
docker compose up -d
```

Plain `docker run` (adjust only the image tag):

```bash
docker rm -f Ollama-Queue-Proxy && docker run -d --name Ollama-Queue-Proxy \
  --restart unless-stopped \
  -p 11435:11435 \
  -v /mnt/cache/appdata/ollama-queue-proxy/config.yml:/app/config.yml:ro \
  -v /mnt/cache/appdata/ollama-queue-proxy/keys:/app/keys:ro \
  -e OQP_CONFIG=/app/config.yml \
  ghcr.io/wiredbyteit/ollama-queue-proxy:0.6.0
```

**Timing:** requests in flight are drained for `proxy.drain_timeout` seconds
(default 30) after SIGTERM. A long generation will outlast that. Do the swap
when the GPU is idle if a generation must not be lost. The tracker keeps nothing
across a restart, so a request that spanned the swap has no history afterwards —
that is by design, not a bug.

## 5. Verify

```bash
curl -s http://192.168.20.43:11435/health
curl -s -H "Authorization: Bearer $ADMIN_KEY" http://192.168.20.43:11435/queue/summary
curl -s -H "Authorization: Bearer $ADMIN_KEY" http://192.168.20.43:11435/queue/requests
curl -s -H "Authorization: Bearer $ADMIN_KEY" http://192.168.20.43:11435/queue/whoami
```

- `/queue/summary` must show the same `max_concurrent: 1` and the same
  `hosts_healthy`.
- `/queue/requests` must answer 200 with an empty list when nothing runs.
- `/queue/status` must still list the same five keys under `clients` and
  `active_keys: 5`.
- `/dashboard` must render with the new **Live requests** table (enable
  `dashboard.enabled: true` if it was off).

Then send one small native request and one OpenAI-compatible request through
`11435` and confirm both answer. Send them queued rather than immediately if you
want to see the new table move.

## Rollback

```bash
docker rm -f Ollama-Queue-Proxy && docker run -d --name Ollama-Queue-Proxy \
  --restart unless-stopped \
  -p 11435:11435 \
  -v /mnt/cache/appdata/ollama-queue-proxy/config.yml:/app/config.yml:ro \
  -v /mnt/cache/appdata/ollama-queue-proxy/keys:/app/keys:ro \
  -e OQP_CONFIG=/app/config.yml \
  ghcr.io/tadmstr/ollama-queue-proxy:latest
```

or set `image:` back in Compose and run `docker compose up -d`.

Rollback needs no config change: the `tracking:` block is ignored by 0.5.x,
which validates known keys against `Config` and drops unknown sections. If you
would rather not rely on that, comment the block out. Existing clients that
poll the status API receive 404 from the older build and must fall back — WBIT
Web Builder already does.

## Notes

- Never commit `config.yml` or the `keys/` directory. The image reads them from
  the mount; the repository only ever contains `config.example.yml`.
- The `memory`, `freebuff`, `openwebui`, `dashboard` and `admin` keys are
  unchanged by this release. No new key is required for the status API: any
  `inference` key can read its own requests; `management` can read all.
