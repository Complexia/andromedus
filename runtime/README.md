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
- `POST /v1/internal/projects/retire-preview` and `POST /v1/internal/projects/retire-routes` (control service only, see [preview authorization](#local-authorization-for-anonymous-previews) and [registered project routes](#durable-routes-for-registered-projects))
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
For queries, mutations, actions, Compute runs and ordinary WebSocket opens,
the hub independently fetches and compares the complete normalized project
configuration on first use. It persists the matching policy in private hub
storage. Later calls compare against that policy, including after hibernation.
There is no refresh timer, cached user or shared query result on this path.
Deployment, Compute budget administration and document sockets retain their
own checks. Registered projects use a [separate protocol](#durable-routes-for-registered-projects).
Protected, multi-shard and static projects cannot use `localPreview`.

For eligible `dev-` previews, the regional Cache API stores only the project
ID for up to three days. See [cold routing](#cold-routing) for recovery
after eviction or a request from a new region.

Deploy the runtime before enabling the flag. **Before committing** a claim,
deletion, suspension, key change or other access change, send an authenticated
`POST /v1/internal/projects/retire-preview` with `{ "projectId": "..." }`.
Require HTTP success, `retired: true` and the matching ID. On failure abort
the change and retry. The hub durably records retirement and fences pending
checks. A retired preview requires fresh lookups, even if the transaction
rolls back. Complete socket disconnect and storage cleanup as usual.
Expiry is enforced locally. Keep retirement support when rolling back control
until every opted-in preview has expired or been retired.

Without this contract, signed queries and Compute calls on single-hub
anonymous previews can reuse a matching check for at most three seconds
from the start of the lookup. Repeated reads can schedule up to two advance
checks after activity stops. Regional hints last 60 seconds. Disconnect and
purge invalidate pending checks. A delayed notification can leave old
authority valid within that three-second window.

### Trace a preview request

Append `?timing=1` to an authenticated preview POST to `/fn/query`,
`/fn/mutation`, `/fn/action` or `/fn/compute`. Read the `Server-Timing` response header on success. Use
the same request credentials as usual. Never put tokens in the URL.

| Metric | Elapsed milliseconds |
| --- | --- |
| `config` | Resolve the project via router memory, a regional hit, a bucket hint (`directory`), a regional lookup requiring a fresh hub check (`regional-refresh`), or the control plane |
| `auth` | Check origin, credentials and rate limit |
| `route` | Read the body and select the hub |
| `rpc` | Wait for the hub and prepare the reply |
| `edge` | Total of the four phases above |
| `access` | Hub check within `rpc`, marked `local`, `confirmed`, `coalesced` or `lookup` |
| `exec` | Work within `rpc` after the check, including admission and execution |

A direct control lookup or an older hub can omit the nested metrics.
Subtract `edge` from client elapsed time to estimate transport and client
overhead. The difference includes response transfer. Worker clocks can
report zero between I/O events. These values are elapsed times and cannot
measure billable CPU.

## Cold routing

The router keeps project configuration in memory for up to 30 seconds.
After a miss it can use a regional hint to find the project's global hub.
With the optional `STORAGE_BUCKET` binding, the router can also recover
the project ID from a slug when that region has no hint. The directory
stores only the slug-to-ID mapping. Keep the bucket private.

The hub must return a valid policy for the same slug and project ID. The
router still checks each caller's credentials. A cold request can therefore
include a bucket read and a hub round trip. If the route or policy cannot
be recovered, the runtime needs the control service. A stale mapping
cannot grant access or renew a policy.

## Durable routes for registered projects

The control service can opt eligible managed projects into durable routing
with `ANDROMEDUS_DURABLE_ROUTES=enabled`. The global hub holds one verified
project policy for function calls and ordinary WebSocket connections across
all shards. The selected shard still owns its data. Account admission,
usage reporting, administration, deployment and Compute budget changes
keep their own checks.

Set `registeredRoute: true` only on active, versioned projects with a
metered account in `enforce` or `prepaid` mode. Exclude protected projects,
projects with an expiry, static configuration and projects that verify
tokens using inline or remote JWKS. Skip past-due projects. The router's
30-second cache remains in effect.

### Read and retire a registered policy

Only the global hub can obtain a fresh snapshot for durable use. Authenticate
`GET /api/live/internal/projects/<slug>?route=1` with the control secret.
Bypass caches. In the control service, lock the project row with
`SELECT ... FOR SHARE` and hold that lock until the transaction has read
the complete snapshot, including credentials and billing state. Return
`routeUntil` as a Unix timestamp in milliseconds, at most 24 hours ahead
and no later than the billing period end. The hub excludes deployment
grants from its saved policy.

For each change to access, keys or billing, follow this order.

1. In the database transaction, lock every affected project row for update.
   Use the canonical project IDs returned by the database. For an account
   change include every affected project.
2. While holding those locks, send `POST /v1/internal/projects/retire-routes`
   to the runtime with `Authorization: Bearer <DURANGO_LIVE_CONTROL_SECRET>`
   and a JSON body such as `{"projectIds":["<id>"]}`. Retirement must
   complete without a callback to the locked control service.
3. Require HTTP success and a response of the form
   `{"retired":true,"projectIds":["<id>"]}` covering exactly the requested
   IDs in order. Send at most 32 IDs per batch. Abort the transaction on a timeout, missing ID or failed
   acknowledgement. Retry the whole operation.
4. Commit only after all retirements succeed. A concurrent snapshot read
   waiting on those locks then sees the committed state. Keep the existing
   cache invalidation and socket disconnect steps where applicable.

### Rollout and rollback

Deploy the runtime first. Set `ANDROMEDUS_DURABLE_ROUTES=drain` on every
control service instance and every writer of project, credential and billing
state. Wait for all older processes to stop before switching to `enabled`. Verify that a failed retirement prevents the change from committing.

To roll back, set `ANDROMEDUS_DURABLE_ROUTES=drain` on the control service.
Keep all retirement paths active. Drain stops renewal of durable snapshots.
Wait **24 hours plus 30 seconds** after the last instance enters drain before
downgrading either side. Anonymous previews have a separate lifetime and
still require the [preview retirement protocol](#local-authorization-for-anonymous-previews).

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

Busy hubs aggregate for up to 180 seconds, 2,048 events or $0.001. A short idle check closes a window after 250 ms to three seconds without traffic. Cold requests settle immediately. Near exhaustion the ledger admits individual requests. An unreported tail can be lost on restart. Its reservation expires after 185 seconds. Unchanged reads settle once against the reservation and queue only on delivery failure. Other reports share one durable sequence and queue checkpoint. Failed deliveries share the existing hub alarm. File reservations and socket capacity checks remain synchronous.

Optional Worker settings apply outside shadow mode. Set `ANDROMEDUS_FREE_DAILY_CENTS` to an integer number of cents for a shared UTC daily Free operations budget. Zero pauses new Free admissions. A central object allocates slices to accounts, usually one cent at a time. Unused slices expire at midnight. This controls granted usage value. In-flight operations, storage, infrastructure and non-metered endpoints can still cost money. Set `ANDROMEDUS_IDLE_PAUSE=1` with alert delivery configured to warn after 60 idle days and pause Free accounts with stored data at 90 days. The control plane can restore access without data loss.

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

`POST /fn/compute` accepts `run` or `start` with a function path and JSON args,
and `get` or `cancel` with a job ID. Specify the operation as `op`. Responses
wrap the result in `value`. The server-only operations are `usage` and
`configure` (dailyCpuMs). Use the existing hosted execution switch to pause
execution. The Compute tail emits provider timing and outcome by project and
release without guest logs or inputs. Treat these observations as diagnostic.
Local workerd can report zero. Verify provider attribution, completeness and
duplicates under load before introducing any CPU charge.
