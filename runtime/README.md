# Andromedus Edge Runtime (`durango-live`, Powered by Durango)

Standalone multi-tenant Cloudflare Worker + Hibernatable SQLite Durable Object (`DurangoLiveHub`) powering **Andromedus** (`andromedus.dev` / `api.andromedus.dev`): realtime push, presence, catch-up replay, hot SQLite KV/counters/rate limits/logs, scheduled jobs with HMAC-signed webhooks, sharded queues + DLQ, and durable workflows.

## Architecture

- **Tenant isolation**: Every Durable Object instance is keyed strictly as `proj:<projectId>:hub:<hub>`, guaranteeing two projects can never share a Durable Object or SQLite database.
- **Deterministic sharding**: Supports explicit `hub`, deterministic FNV-1a routing via `shardKey`, or automatic topic sharding (`shardConfig.strategy === "auto"`) capped at the project's `limits.maxShards`.
- **Zero runtime dependencies**: Built purely on Web Crypto (`RS256`, `ES256` JWKS, `HS256`, `SHA-256`, `HMAC-SHA256`) and the Cloudflare Workers runtime.
- **Hibernatable WebSockets**: Supports in-band `{ type: "auth", token }` JWT rotation/refresh without dropping the socket, automatically revoking any subscribed `user:*` / `private:*` topics the new identity can no longer access.

## Routes

Supports both path routing (`/v1/projects/:slug/...`) and subdomain routing (`<slug>.api.andromedus.dev/...` when `LIVE_DOMAIN` is configured):

- `GET  /healthz` (the Worker is running)
- `GET  /readyz` (the Worker can also look up projects at the control plane; 503 when it cannot, answers shared for 10 seconds per isolate)
- `POST /v1/internal/cache/invalidate` (requires `DURANGO_LIVE_CONTROL_SECRET`)
- `POST /v1/internal/projects/retire-preview` (control service only, see [preview authorization](#local-authorization-for-anonymous-previews))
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

## Hosted functions

Configure the `FUNCTION_LOADER` [Dynamic Workers binding](https://developers.cloudflare.com/dynamic-workers/usage/bindings/) in the parent Worker. Each project uses its global SQLite hub for hosted functions. The runtime rejects shard overrides. A missing loader or transaction support disables execution.

- The CLI posts a browser-compatible ESM bundle, manifest, environment and optional schema to `POST /v1/projects/:slug/fn/deploy` with a server key. The hub checks exported handlers in an isolated Worker, then commits code, schema, variables and a reload event together. Supply `expectedDeployment` with the active manifest version for optimistic concurrency, or `null` for the first publish. An unexpected version returns HTTP 409. The optional schema version check runs inside the same transaction.
- Call public functions via `POST /fn/query`, `/fn/mutation` or `/fn/action` under the same project prefix. The browser SDK supplies `X-Andromedus-Publishable-Key` and a bearer JWT when available. The Worker verifies identity against the project configuration. Function authors must check access to individual documents and files. Internal functions require a server key or a call from another deployed function.
- Keep credentials in the project's backend environment. The runtime stores variables in private project SQLite storage and supplies them to the deployed code through `ctx.env`. Omitting the environment from a deployment preserves existing variables. Supplying an empty object clears them. Only deploy trusted application code. A handler can return any value it reads. Worker globals can persist across requests for one release, so keep request-specific data in handler scope.
- Server keys can access `GET /fn/manifest` and `GET /fn/logs?traceId=...`. Traces report timing, table names, database calls and returned or written rows. The log filter searches the latest 500 function entries. Exceptions from handler code are redacted.

### Consistency and bounds

Handlers can perform indexed queries, filtered reads, full-text and vector search, document writes and nested action calls. Changes are staged while a handler runs. A successful commit atomically saves the database writes, optional mutation receipt, change log and table invalidations. Queries track all tables read and return replay positions for each one. A conflicting write can cause up to three retries. Keep database handlers deterministic.

Use a high-entropy `idempotencyKey` on a mutation for a 24-hour receipt scoped to the verified caller and project. Retrying with different arguments or a different path returns HTTP 409. A queued mutation can include `expectedSubject` to reject playback under another identity. Restoring a data snapshot clears receipts.

[Batched Direct Sessions](../sdk/examples/sessions/README.md#share-a-checkpoint-across-matches)
use their own immutable room receipts. Deploy a compatible runtime before
enabling `batch` in the SDK. A hub holds up to 256 pending first approvals
for 30 seconds each, separate from its live session rooms. Final approvals
release their execution slots while waiting. A group flushes at its earliest
deadline or when the hub reaches 256 waiting slots or 12 MiB of estimated
arguments and read dependencies. The hub checks each room's eligibility
again before one synchronous commit. Redeploying discards pending approvals.
Committed slots survive retries and restarts.

The runtime attributes a shared write to one trace and counts every call.
It tracks the projected slot independently so a sibling's save does not
force a replay. An explicit application read of the entire row still
conflicts with any update to that row. Internal table-version checkpoints
count toward physical infrastructure writes and stay out of customer row counts.
Elapsed time includes the collection window. The slow-success log threshold
excludes only the measured wait, capped at the configured window. Failed
calls and slow execution still persist. To compare receipt writes and
account overhead, build the sibling SDK and run
`node scripts/smoke-sessions.mjs --direct-batches 256 50` here.

[Locally signed approvals](../sdk/examples/sessions/README.md#sign-approvals-locally)
use the same receipt table and queue. Update the Worker before deploying
handlers built with the new SDK. No migration or key table is needed.
The authenticated join binds a public P-256 key to one player, project,
hub, auth policy and settlement handler for up to 15 minutes, capped by
the player's token expiry. Managed identities and JWKS-only projects need
the platform's managed signing secret. Other external identities use the
project signing secret. Keep these secrets on the server.
Socket admission and in-band token refresh save a policy fingerprint in the
attachment. A changed policy, rotated key or pre-upgrade socket requires
fresh authentication before registration or submission. Rooms accept
receipts only on the game-assigned hub, which defaults to `global`.

The hub checks grants and the deployed game verifies both signatures
and replays each match. One authenticated collector call carries up to 64
series in a single group. It counts as one function call, and only a new
checkpoint or a changed checkpoint counts as a receipt write. The queue
rechecks grant deadlines, signing policy and read dependencies before
commit. A stale roster read or a deployment change can abort the packet.
Individual invalid approvals and conflicting results leave other valid
slots eligible. Replies contain room IDs only. A retry never replaces an
existing slot. To exercise the full path, including a Worker restart, run
`node scripts/smoke-sessions.mjs --direct-signed 256 25 varied`.

The runtime caps bundles at 768 KiB, variables at 64 KiB and concurrent calls at 16 per hub. Each standard attempt gets 50 ms of isolate CPU time and a five-second response deadline. Database access is limited to 100 calls, four searches and 4 MiB of aggregate RPC data per attempt. Project payload, storage and event quotas also apply. Paginate long queries with non-null scalar sort keys. Search and post-filter expressions cannot be combined with pagination.

The guest receives no platform bindings and outbound networking is disabled. Use signed upload URLs for large files. Actions can also read, store or delete files directly up to 256 KiB per inline transfer. Storage writes occur separately from database commits, can survive a failed action, and disable automatic conflict retries. A call has at most eight shared storage, scheduling and integration operations. Raw SQL, multipart storage, hot state and custom realtime messages remain outside the hosted handler API.

The [source build guide](../sdk/HOSTED.md) covers HTTP routes, workflow steps, the signed queue bridge, release rollback and opt-in provider bindings. Reserve the `fn.` and `preview-fn.` queue and workflow namespaces and `hosted-job:` and `hosted-cron:` job ID prefixes. The hub adds a nullable `hosted` column to jobs, queue messages, dead letters and workflow instances on initialization. Unmarked work keeps legacy dispatch even if its name resembles a hosted handler. Resolve name conflicts before deploying. If testing a pre-release build that used names alone to select hosted handlers, drain that work before upgrading and rebuild workflow bundles. No operator SQL is required for legacy installs. A project webhook can still receive unmarked legacy queues named `preview-fn.*`. Marked preview work retains its access checks after claim.

Use matching Worker and SDK builds. Rebuild workflow bundles to checkpoint failed steps before application error handling. The server workflow API honors the same hub or shard key for creation, external dispatch and server-key completion. New callback tokens bind the dispatching hub. Outstanding tokens without a hub retain ID-based routing. Keep the selected shard available until its outstanding workflows finish.

The hub creates private `_live_fn_history` and `_live_fn_spend` tables on initialization. A separate object per payer uses the existing `LIVE_HUB` binding and internal Durable Object RPC. Allow storage for one previous bundle and daily reservations. Configure consistent payer caps before enabling shared grants. Start new budgets at a UTC day boundary or account for earlier spending separately.

### Daily budgets and incident controls

The hosting writer and the project's global function hub reserve usage before serving a file, compiling a deployment or running a handler. Counters persist across regions, restarts and release changes. Claiming a sandbox changes its limits and retains usage. Unknown tiers use free limits.

| Project | Site responses | Site bytes | Function attempts | Deployment attempts |
| --- | ---: | ---: | ---: | ---: |
| Anonymous | 25,000 | 512 MiB | 5,000 | 150 |
| Free | 100,000 | 2 GiB | 25,000 | 500 |
| Pro | 2,000,000 | 100 GiB | 1,000,000 | 2,000 |
| Scale | 20,000,000 | 1,000 GiB | 10,000,000 | 10,000 |

These limits reset at midnight UTC. Exhaustion returns HTTP 429. A guest frame and its parent share a site budget. HEAD requests consume one response and zero bytes. GET reserves the full uncompressed response body even if the client disconnects. Each response requires a round trip to the site's writer. Storage file downloads have separate counters with the same response and byte allowances **per hub**. Function retries and failed attempts count. Replaying a saved mutation receipt consumes no execution attempt.

Each project's hosting writes have a separate 24-hour window starting with the first write. Anonymous limits are 12,000 operations and 256 MiB of request bodies. Free, Pro and Scale limits are respectively 4, 32 and 256 times those values. Deletion and moderation remain available.

Set `LIVE_DISABLE_ANONYMOUS_PREVIEWS=true` to pause anonymous site access, publishing and hosted execution. Set `LIVE_DISABLE_HOSTED_FUNCTIONS=true` to stop new function deployments and invocations on all tiers. Set `LIVE_DISABLE_ANONYMOUS_PREVIEWS=true` separately on the control plane to stop issuing new sandboxes and challenges. Both Worker variables default to `false`. Existing calls can finish. Abuse report redirects remain available.

These ceilings bound individual project usage. Rejected traffic, site metadata lookups, reporting and activity across many projects can still incur costs. Use edge traffic controls and provider spend alerts alongside these limits.

## Managed app identities

A project can enable `authConfig.managed` with boolean `guest`, `email` and `google` fields.
Use HS256 or Mixed mode with no custom issuer or audience. The private project configuration
supplies a separate `managedSigningSecret` for this project. Keep it out of client configuration
and customer-issued JWTs. HTTP, WebSocket and in-band refresh all verify the managed issuer,
project UUID audience, provider and five-minute lifetime locally. Subjects of the form
`amu_<40 lowercase hex digits>` are reserved for managed accounts.

For hosted apps the front door calls `HostingService.authenticate` with a same-origin JSON POST
under `/__andromedus/auth/<slug>/`. The service validates the project's hostname, binds the
refresh cookie to that app and origin, and calls the fixed Andromedus sign-in endpoint.
The static asset service remains read-only. Anonymous projects and restricted frames can
only receive guest identities. See the [browser SDK guide](../sdk/README.md#andromedus-auth).

## Preview safety and ownership

Route both `amd-<hash>.durango.run` (public URL) and `amdp-<hash>.durango.run`
(untrusted frame) to the hosting service. Keep the parent domain free of sensitive
domain cookies. Never place control-plane credentials on hosted origins. Anonymous
releases keep their content restrictions on claim and rollback. The warning
appears only while the project is anonymous. For a friendly project hostname,
the front door supplies an internal `x-durango-hosted-project` id through the
service binding. The runtime requires an exact match to the project's hosted
label and shares storage and budgets with its original hash URL. Only a
new owner-authorized build can publish directly. Screening is a supplemental check.
Treat hosted JavaScript as untrusted.

Configure the same `DURANGO_LIVE_CONTROL_SECRET` on the Worker and account service.
The warning and `/__andromedus/report` link to a signed release report. Operators
should assign a moderator, protect the report endpoint at the edge and test both
shutdown and recovery. The suspension notification pauses hosting during the
configuration cache window. The account service must keep returning suspended
status until the hold is lifted.

When transferring ownership, revoke private API keys and rotate the signing secret
atomically. Keep the app suspended while calling the authenticated internal
disconnect with `claim: true`, the project ID, slug and sandbox shard count.
Verify the successful response, project ID and all hub acknowledgements before
resuming access. A retry must be restricted to the same authenticated owner.
Send a monotonically increasing ISO `updatedAt` on access changes. Hubs reject
requests authorized against an older configuration.

### Local authorization for anonymous previews

The control service can set `localPreview: true` for active, versioned,
fixed-lifetime anonymous projects with a single global hub and local signing
keys. The router still verifies credentials, origin and expiry on each call.
For authenticated queries, mutations, actions, Compute runs and ordinary
WebSocket opens, the hub independently fetches and compares the complete
normalized project configuration on first use. It persists the matching policy
in private hub storage. Later calls compare against that policy, including
after hibernation. Unauthenticated public preview queries continue using the
edge read cache. Deployment, Compute budget administration and document
sockets retain their own checks. Registered, protected, multi-shard and static
projects do not use `localPreview`.

For eligible `dev-` previews, the regional Cache API stores only the project
ID for up to three days so a cold isolate in the same region can recover the
verified policy from the hub without calling the control plane.

Deploy the runtime before enabling the flag. **Before committing** a claim,
deletion, suspension, key change or other access change, send an authenticated
`POST /v1/internal/projects/retire-preview` with `{ "projectId": "..." }`.
Require HTTP success, `retired: true` and the matching ID. On failure abort
the change and retry. The hub durably records retirement and fences pending
checks. A retired preview requires fresh lookups, even if the transaction
rolls back. Complete socket disconnect and storage cleanup as usual.
Expiry is enforced locally.

### Trace a preview request

Append `?timing=1` to an authenticated preview POST to `/fn/query`,
`/fn/mutation`, `/fn/action` or `/fn/compute`. Read the `Server-Timing` response header on success. Use
the same request credentials as usual. Never put tokens in the URL.

| Metric | Elapsed milliseconds |
| --- | --- |
| `config` | Resolve the project via router memory, a regional hint (`regional`), or the control plane (`control`) |
| `auth` | Check origin, credentials and rate limit |
| `route` | Read the body and select the hub |
| `rpc` | Wait for the hub and prepare the reply |
| `edge` | Total of the four phases above |
| `access` | Hub check within `rpc`, marked `local`, `coalesced` or `lookup` |
| `exec` | Work within `rpc` after the check, including admission and execution |

A direct control lookup or an older hub can omit the nested metrics.
Subtract `edge` from client elapsed time to estimate transport and client
overhead. The difference includes response transfer. Worker clocks can
report zero between I/O events. These values are elapsed times and cannot
measure billable CPU.

## Development & Verification

```bash
bun install
bun run typecheck
bun test
bun run dev
```

Run the integration smoke test in local workerd after installing dependencies in both packages. It exercises the generated starter, deployment, signed clients, database and storage on an ephemeral project.

```bash
(cd ../sdk && bun run build)
node scripts/smoke-functions.mjs
```

## Shared account usage

The optional `LIVE_USAGE` binding uses a SQLite Durable Object for each account. The v3 migration creates its namespace. The trusted project resolver supplies `ownerId`, `usageRevision` (monotonically increasing subscription update time in milliseconds) and `usageMode`. Anonymous sandboxes and static projects without a mode keep their existing quotas.

- `shadow` records a preview while continuing to apply event and project quotas. Observed storage and open sockets carry forward at activation. Credits and spending start fresh.
- `enforce` uses a shared budget aligned to subscription renewals or UTC calendar months and stops new billable operations when it runs out.
- `prepaid` also permits balance consumption, subject to the subscribed or pay-as-you-go owner's explicit monthly cap. Both the cap and initial balance default to zero.

Usage counts application SQL cursor rows, elapsed active hub time, function attempts, file operations, hosting and socket messages. Distinct release-days are tracked for operational reporting at zero cost. Compute measurements exclude hibernation. SQL storage tracks allocated bytes and files track retained bytes. A hub can complete an operation that crosses a threshold. The ledger clips charges at the budget and blocks subsequent work. Hub reports use durable sequence numbers. Hosted reads and authentication sends are charged on admission. The control plane can read usage and apply payment receipts through the authenticated `POST /v1/internal/usage` route. Never forward client-provided account identities, prices or counters to it.

Run `node scripts/smoke-usage.mjs` locally after installing runtime dependencies. It exercises the Worker, SQLite objects, WebSockets and file storage in workerd with no provider account.

When concurrent responses observe the same database growth within an
existing reservation, the first increase checkpoints the new size and
usage observed so far. The reservation remains held until the last
completion. This avoids reporting the same increase for every response.

Busy hubs aggregate for up to 180 seconds, 10,000 events or $0.001. With storage headroom, a WebSocket upgrade can share a grant with the first mutation. For interactive traffic the ledger can extend the time limit to 600 seconds if there is enough credit and time before the next UTC day and billing reset. The monetary and event limits stay fixed. Older ledgers use the shorter window. Active windows normally settle after 1.5 to 15 seconds without traffic. Cold requests settle immediately. Near exhaustion the ledger admits individual requests. An unreported tail can be lost on restart. Its reservation expires five seconds after the grant deadline. Unchanged reads settle once against the reservation and queue only on delivery failure. Other reports share one durable sequence and queue checkpoint. Failed deliveries share the existing hub alarm. File reservations and socket capacity checks remain synchronous.

Daily function attempt limits are separate from billing. An active hub reserves attempts in blocks of up to 512 or 1/64 of its daily allowance, whichever is smaller (minimum one). Clean idle settlement returns unused attempts. After an abrupt restart, unused attempts in the last block stay unavailable for the rest of that UTC day. This prevents a restart from replenishing the limit. Only actual activity contributes to customer charges.

For sustained socket traffic, a read-only window with at least 9,000 messages can request its next reservation at event 9,500. The new reservation holds credit without charging for any future messages. Until the next grant is available, the original deadline and limits apply. The hub releases unused holds and falls back to blocking admission if a grant is unavailable.

Active sockets can start refreshing project settings two seconds before the 60-second freshness deadline. A failed lookup cannot extend that deadline. A known suspension blocks access immediately. Idle hubs do not start a refresh timer.

Optional Worker settings apply outside shadow mode. Set `ANDROMEDUS_FREE_DAILY_CENTS` to an integer number of cents for a shared UTC daily Free operations budget. Zero pauses new Free admissions. A central object allocates slices to accounts, usually one cent at a time. Unused slices expire at midnight. This controls granted usage value. In-flight operations, storage, infrastructure and non-metered endpoints can still cost money. Set `ANDROMEDUS_IDLE_PAUSE=1` with alert delivery configured to warn after 60 idle days and pause Free accounts with stored data at 90 days. The control plane can restore access without data loss.

Run `node scripts/player-load.mjs` after building the SDK to exercise
100, 500 and 1,000 authenticated players over loopback WebSockets.
Each run uses ten players per room, 16-byte updates at 10 Hz for ten seconds,
and checks the final state for every peer. Compare the delivered and expected
counts alongside p95 latency. The development server shares a machine with
the clients, so this test excludes Internet transit and hosted metering.

Cold hosted function queries still wait for account admission. When the hub
queues a usage report durably, the response can leave while the account
acknowledges it. A pending report blocks the next admission until the FIFO
drains. This path adds no periodic wakeups.

Run `bun scripts/benchmark-usage.ts` for simulated timing and ledger write counts. Run `node scripts/stress-usage.mjs` for local SQLite connection accounting at 10,000 and 50,000 sessions.

The account object sends threshold notices and separately authorized top-up jobs through its alarm to the configured control plane. It uses the control secret, refuses redirects and retries with stable job identifiers for up to 20 hours. No payment credentials are needed by the runtime.

Delayed settlements keep their original receipt after a reservation expires. Function releases count once per project, release ID and UTC execution day across hubs. Free accounts check local capacity before borrowing from the daily pool and reuse allocation IDs on retries. Hubs with sockets reconcile open connections every 15 minutes, or sooner after a failed close report. A retried project purge can carry the original deletion timestamp to correct storage charges.

To refresh shadow storage estimates, inventory existing hubs through the control plane. Send an authenticated `POST /v1/internal/projects/<slug>/obs/refresh-shadow` with `{"hub":"global"}` or the known shard name for each retained hub. Avoid probing unused shards because opening them allocates storage. Send `{"hosting":true}` separately for projects with hosted releases. The hosting writer lists retained blobs without changing the release. Both operations report absolute byte counts with no request units. Repeat on a busy hub after a 409. Only owned projects in shadow mode are eligible. This establishes storage from observation time and does not reconstruct earlier byte-time.

## Managed scoped realtime

The standard Worker serves `/scoped/v1/projects/:slug/{tokens,scope,ws,publish,publish/batch,invalidate}`.
See the [SDK guide](../sdk/README.md#managed-realtime-with-immediate-revocation).
The additive v4 binding uses a separate SQLite namespace for grants and replay.
Keep the original LIVE_HUB binding. See [self-hosting](../docs/self-hosting.md) for static projects.

Test with Node 22 from a directory containing the published SDK by running
`node /path/to/runtime/scripts/smoke-managed-scopes.mjs`. It bundles the real
Worker with Miniflare and uses a local control-plane fixture.

## Dedicated scoped realtime Worker

For a single application using an external API and Postgres, use a separate Worker
entrypoint with its own SQLite Durable Object namespace.

```ts
import { createScopedRealtimeWorker, ScopedRealtimeHub } from "./src/scoped-realtime";
export { ScopedRealtimeHub };
export default createScopedRealtimeWorker({ project: "trial", tenantPrefix: "team", shards: 3 });
```

Bind LIVE_HUB to ScopedRealtimeHub, set LIVE_DISABLE_HOSTED_FUNCTIONS and
LIVE_DISABLE_ANONYMOUS_PREVIEWS to "true", and configure a single static project
in DURANGO_LIVE_STATIC_PROJECTS_JSON with its API key hash, allowed origins,
JWT verifier and scoped topic prefixes. Use a dedicated issuer or signing key.
The project option is the slug. Storage uses its immutable project ID.
See scripts/smoke-scoped.mjs for a local-only configuration.

Only WebSockets, publishing, invalidations, health and server-authorized /scope
are exposed. The hub requires a registered JWT ID and exact signed topics.
The first signed tenant root (e.g. team:blue) determines placement, falling
back to user:<subject>. Grant a single tenant root per connection and keep
tenant-specific subscriptions under that root. Shared resources use separate
topic prefixes broadcast across shards. Clients cannot choose shards.
Start with one shard. Changes to shard count or prefix require draining sockets,
fresh grants and a full application refresh because replay positions are per hub.
Keep this namespace separate from ordinary Workers.

With Node 22 and pg installed in the working directory, build the sibling SDK,
then run `TEST_PG_URL=postgres://...@127.0.0.1:port/db node scripts/smoke-scoped.mjs`
against a disposable database. The trial creates and removes a temporary schema.

On a sharded scoped Worker, the server-key HTTP endpoint `POST /invalidate`
accepts `includeHubSequences: true` to include `hubSequences[hub][topic]` for
each destination. Compare a WebSocket event with the receipt for its hello hub.
The default aggregate `seqs[topic]` acknowledges delivery to the Worker and is
the maximum across destination hubs. Only use the receiving socket's own cursor
to resume replay. A single global hub already returns its exact `seqs`.

## Compute operations

Deploy the runtime before apps using [Compute](../sdk/HOSTED.md#compute).
The existing Worker Loader binding runs a separate network-disabled isolate
per project and backend release. A dynamic entrypoint enforces the declared
CPU limit on each attempt. The global hub admits the call, records the
reservation and stores leased jobs in its SQLite database. A release mismatch
fails pending work. A claimed sandbox needs a fresh backend deployment.

Two direct calls can run at once per project. The global hub holds up to
eight more in memory for two seconds, in arrival order, with a combined
2 MiB argument limit. This includes direct calls from actions. The wait
creates no job, alarm or CPU reservation. Overflow and expired waits return
HTTP 429 (`limit_exceeded`). Background jobs keep their separate slots.

`POST /fn/compute` accepts `run` or `start` with a function path and JSON args,
and `get` or `cancel` with a job ID. Specify the operation as `op`. Responses
wrap the result in `value`. The server-only operations are `usage` and
`configure` (dailyCpuMs). Use the existing hosted execution switch to pause
execution. The Compute tail emits provider timing and outcome by project and
release without guest logs or inputs. Treat these observations as diagnostic.
Local workerd can report zero. Verify provider attribution, completeness and
duplicates under load before introducing any CPU charge.
