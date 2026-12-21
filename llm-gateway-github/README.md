# llm-gateway — Ultra-Lightweight LLM API Gateway & Smart Free-Tier Router

A self-hosted, single-binary API gateway that fronts unlimited
OpenAI-compatible providers and their API keys, rotates keys with cooldown
failover, automatically discovers **free** models across providers, and
routes `model: "auto"` to the strongest currently-available free model.

Designed for a 4 GB Linux VPS with a **hard RAM ceiling under 35 MB**.

## Why Go

- **Single static binary, zero runtime dependencies** — no Python venv, no
  container, no Postgres/Redis. Deploy via `systemd` and forget it.
- **Tiny footprint** — an idle instance sits at ~6 MB `sys` / <1 MB
  allocated; with `GOMEMLIMIT=32MiB` + `GOGC=50` it is mathematically
  capped well under 35 MB.
- **First-class concurrency** — the key pool, registry, and HTTP handlers
  are all goroutine-safe with no global locks on the hot path.
- **Fast streaming** — SSE responses are flushed chunk-by-chunk to the
  client with zero buffering, so latency equals the upstream's.

## Quick start

One line on a fresh Linux server (replace `YOUR_USERNAME` with your GitHub
username — `bash` is used so the script runs even before the executable
bit is set):

```bash
git clone https://github.com/YOUR_USERNAME/llm-gateway.git && cd llm-gateway && sudo bash setup.sh
```

`setup.sh` installs Go if it is missing, builds the static binary,
installs and enables the `llm-gateway` systemd service, and — **on first
install only** — copies `config.example.json` to
`/opt/llm-gateway/config.json`. An existing `config.json` (with your API
keys) is **never overwritten**, so you can re-run the script to upgrade
any time. Then:

```bash
sudo nano /opt/llm-gateway/config.json   # add your provider API keys
sudo systemctl restart llm-gateway
```

By default the gateway binds to **`127.0.0.1:8080`** (localhost only) and
requires **no authentication** — the UI and all API endpoints work directly
with no password or `Authorization` header.

Manual build (static, stripped, ~6.4 MB):

```bash
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o llm-gateway .
```

## Endpoints (no authentication required)

| Method | Path | Purpose |
|--------|------|---------|
| GET  | `/healthz`      | Liveness probe. |
| POST | `/v1/chat/completions` | OpenAI-compatible chat; `stream:true` → SSE. |
| GET  | `/v1/models`    | List `auto` + every discovered free model. |
| GET  | `/v1/status`   | Health summary banner, per-key status/quota, ranked free models. |
| GET  | `/ui`          | Embedded single-file Web UI. |
| GET  | `/v1/config`   | Read the active config. |
| POST | `/v1/config`   | Validate, atomically write to disk, hot-reload in memory. |
| POST | `/v1/discover` | Trigger discovery; body `{"provider":"x","wait":true}` optional. |

**Security model**: there is no auth layer. Keep `listen_addr` bound to
`127.0.0.1:8080` (the default) so the gateway is reachable only from the
host itself; if you need remote access, expose it through an
authenticated reverse proxy (nginx/Caddy with basic auth or mTLS) or a
VPN/tunnel — never bind it to `0.0.0.0` on a public machine.

Example:

```bash
curl -N -H "Content-Type: application/json" \
  -d '{"model":"auto","stream":true,"messages":[{"role":"user","content":"hi"}]}' \
  http://127.0.0.1:8080/v1/chat/completions
```

Any `Authorization`/`x-api-key` value is accepted and ignored (client
credentials are never forwarded upstream — provider keys come from
`config.json`). Apps that insist on a key can use the universal dummy
**`sk-gateway-local`**, shown in the UI's connection bar.

## Model routing

- `models: ["auto"]` → the gateway tries every discovered free model, **strongest
  first**, falling down the chain on 429/401/403/5xx.
- `provider/auto` → auto-routing **restricted to one provider** (e.g.
  `openrouter/auto`).
- `provider/model` → specific provider + model (e.g. `openrouter/google/gemini-2.5-pro`).
- `model` → every provider discovered to carry that model, best first.

## Free-tier filtering (`free_only: true`)

| Provider | Rule |
|----------|------|
| **OpenRouter** | `pricing_filter:true` keeps models where `pricing.prompt=="0"` **and** `pricing.completion=="0"` (or `:free` suffix). |
| **Google AI Studio** | `free_allow_patterns` (default `gemini-2.5/2.0-flash`, `gemini-2.5-pro`, `gemma`) **minus** `free_deny_patterns` (legacy `gemini-1.5`, embeddings, images, TTS, Veo…). |
| **Groq / others** | `free_only:true` + explicit `free_allow_patterns` / `free_deny_patterns` regexes. |

If `free_only:false`, **all** models are allowed (use for paid providers).
`config.example.json` ships DeepSeek with `free_only:false` because it has
no free tier — set it to `true` or delete that provider if you only want
free models.

## Hybrid model ranking

1. **Heuristic** (`ranker.go`): scores each model by capability family
   (`pro/reasoning/70b+` > `flash/medium` > base > `mini/lite/tiny`),
   parameter size, and generation number.
2. **Manual override**: models listed in `priority_models` (top of
   `config.json`) are forced to the top **in listed order** without code
   changes. The `/ui` ranking list edits exactly this: reorder with
   ↑/↓ or drag-and-drop and the order is saved immediately.

## Key rotation & failover

Per provider, keys rotate round-robin. A key that returns `429`, `401`,
`403`, or `5xx` (or errors on the network) is put in cooldown
(`cooldown_sec`, default 60 s — an upstream `Retry-After` header is
honoured instead when present) and the request retries with the next
healthy key — **without dropping the client connection**. Key cooldown
state, counters, and observed quotas survive config reloads.

Failures are recorded with human-readable reasons
(`429 Rate Limit: rate limit reached`, `401 Invalid Key`,
`Network error: …`) that surface in `/v1/status` and the UI banner.

## Quota & usage tracking

Every response's rate-limit headers (`x-ratelimit-remaining-requests`,
`x-ratelimit-limit-requests`, `…-tokens`, plus the generic
`x-ratelimit-remaining`) are captured per key. `/v1/status` reports:

- **per key** — lifetime requests, **requests today** (resets at local
  midnight), successes, errors, and the last observed quota;
- **per provider** and **globally** — the same counters aggregated, with
  `remaining_requests` summed across every key that reports it.

## Manual model fallback

Providers without a `/models` endpoint (or with failing discovery) can
carry hand-written model IDs:

```json
{"name": "local", "base_url": "http://127.0.0.1:11434/v1",
 "manual_models": ["llama3.1:8b"]}
```

Manual models bypass the free-tier filters, join the active pool and
ranking immediately, and are routable like any discovered model. In the
UI they are chips under each provider card ("Manual models"); discovery
falls back to them automatically (`manual only (fetch: …)` in status).

## Web UI (`/ui`)

A single-file, dependency-free control panel is embedded in the binary via
`//go:embed` (pure HTML/CSS/Vanilla JS — no framework, no Node build
step). Open `http://127.0.0.1:8080/ui` — no login, no password, no
`Authorization` header — and you get exactly this, with **no RAM/uptime
or other low-level metrics anywhere**:

- **Quick-copy connection bar** — three one-click copy fields any OpenAI
  client can use as-is:
  - **Unified Base URL** — `http://127.0.0.1:8080/v1` (built from the
    origin the page is served from),
  - **Unified API Key** — `sk-gateway-local` (a universal dummy key; the
    gateway accepts any client credential, so paste this wherever an app
    insists on one),
  - **Auto Model ID** — `auto` (routes to the strongest healthy free
    model across all providers).
- **Status banner** — green *“All Systems Operational”* or a
  human-readable alert (e.g. `full key ***: 429 Rate Limit: rate limit
  reached (10s)`), plus a one-line global usage strip (today / succeeded
  / errors / rate-limit left / free models).
- **Add Provider modal** — name, base URL with one-click presets
  (**Google AI Studio, OpenRouter, Groq, DeepSeek**), a textarea for one
  or many API keys (one per line), an optional textarea for **manual
  model IDs**, and collapsed Advanced free-tier filters. Saving
  immediately fetches the provider's free models.
- **Providers & keys health** — per provider: status badge
  (Operational/Degraded/Error/Manual models), discovery note, aggregated
  usage (`Today · OK · Errors · All keys · Left`), **Fetch Free Models**
  button, Edit/Delete. Per key: healthy/cooldown badge with **live
  countdown**, exact error reason, requests today/total, and **partial
  quota** (`99/100 req left · 75k/80k tok left`).
- **Model ranking** — every active free model (discovered *and* manual)
  in one list, strongest → weakest, reorderable with **↑/↓ arrows or
  drag-and-drop**; each change saves `priority_models` to `config.json`
  immediately (atomic write + hot-reload), so `model: "auto"` always
  follows your exact order.

All `/ui` calls are plain same-origin `fetch()` requests — no auth
anywhere.

## Production hardening

- **systemd unit** (`llm-gateway.service`): `Restart=always`, `MemoryMax=80M`,
  `NoNewPrivileges`, `ProtectSystem=strict`, `ProtectHome`, restricted
  address families, dedicated unprivileged user (`llmgw`).
- **Hot reload**: `systemctl reload llm-gateway` (SIGHUP) **or** automatic
  file-watcher — edit `config.json`, changes apply with no downtime.
- **Memory**: `GOMEMLIMIT=32MiB` + `GOGC=50` keep RSS far under 35 MB even
  under load; `MemoryMax=80M` is the kernel-level backstop.

## Files

| File | Role |
|------|------|
| `main.go` | Entrypoint, signals (SIGHUP/INT/TERM), memory ceiling. |
| `config.go` | Config schema, validation, provider rule compilation. |
| `keypool.go` | Thread-safe round-robin key pool with cooldown. |
| `ranker.go` | Two-layer hybrid model strength ranking. |
| `registry.go` | Atomically-rebuilt ranked free-model registry. |
| `discovery.go` | Periodic (6 h) free-model discovery per provider. |
| `gateway.go` | Routing, failover, SSE, `/v1/*` handlers. |
| `ui.go`      | Embedded Web UI handler + `GET/POST /v1/config` + `POST /v1/discover`. |
| `ui.html`    | Single-file Web UI (HTML/CSS/JS) embedded via `//go:embed`. |
| `config.example.json` | Sample config: Google AI Studio, OpenRouter, Groq, DeepSeek (empty `api_keys` — add yours). Copied to `/opt/llm-gateway/config.json` on first install only. |
| `llm-gateway.service` | Hardened systemd unit. |
| `setup.sh` | One-command install/build script. |
