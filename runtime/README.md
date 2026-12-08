# Andromedus Edge Runtime (`durango-live`, Powered by Durango)

Standalone multi-tenant Cloudflare Worker + Hibernatable SQLite Durable Object (`DurangoLiveHub`) powering **Andromedus** (`andromedus.dev` / `api.andromedus.dev`): realtime push, presence, catch-up replay, hot SQLite KV/counters/rate limits/logs, scheduled jobs with HMAC-signed webhooks, sharded queues + DLQ, and durable workflows.

## Architecture

- **Tenant isolation**: Every Durable Object instance is keyed strictly as `proj:<projectId>:hub:<hub>`, guaranteeing two projects can never share a Durable Object or SQLite database.
- **Deterministic sharding**: Supports explicit `hub`, deterministic FNV-1a routing via `shardKey`, or automatic topic sharding (`shardConfig.strategy === "auto"`) capped at the project's `limits.maxShards`.
- **Zero runtime dependencies**: Built purely on Web Crypto (`RS256`, `ES256` JWKS, `HS256`, `SHA-256`, `HMAC-SHA256`) and the Cloudflare Workers runtime.
- **Hibernatable WebSockets**: Supports in-band `{ type: "auth", token }` JWT rotation/refresh without dropping the socket, automatically revoking any subscribed `user:*` / `private:*` topics the new identity can no longer access.

## Routes

Supports both path routing (`/v1/projects/:slug/...`) and subdomain routing (`<slug>.api.andromedus.dev/...` when `LIVE_DOMAIN` is configured):

- `GET  /healthz`
- `POST /v1/internal/cache/invalidate` (requires `DURANGO_LIVE_CONTROL_SECRET`)
- `GET  /v1/projects/:slug/ws` (WebSocket upgrade; accepts publishable key & JWT via query params, `Authorization: Bearer`, or `Sec-WebSocket-Protocol`: `durango-live.v1`, `durango-live.pk.<key>`, `durango-live.auth.<jwt>`)
- Server HTTP API (requires `server` or `admin` API key via `Authorization: Bearer <key>`):
  - `POST /v1/projects/:slug/publish`
  - `POST /v1/projects/:slug/invalidate`
  - `GET  /v1/projects/:slug/presence?topic=...`
  - `POST /v1/projects/:slug/state/{get,set,delete,increment,rate-limit,log/append,log/get,list}`
  - `POST /v1/projects/:slug/jobs/{schedule,cancel,get,list}`
  - `POST /v1/projects/:slug/queues/{send,send-batch,stats,dlq/list,dlq/replay,dlq/replay-all,dlq/purge}`
  - `POST /v1/projects/:slug/workflows/{create,get,event,pause,resume,terminate}`
  - `GET  /v1/projects/:slug/stats`

## Development & Verification

```bash
bun install
bun run typecheck
bun test
bun run dev
```
