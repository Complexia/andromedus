# How a change reaches a subscriber

The [SDK](../sdk/src/client.ts) opens a WebSocket when a subscription needs it. A
project slug selects the configuration. The [Worker](../runtime/src/router.ts)
verifies credentials and routes the request to a Durable Object for that
project and shard. Each object has its own SQLite database. Use a consistent
shard key for related writes and reads. Transactions are local to one object.

For an eligible public preview, the global hub persists the verified project
policy alongside the data. When a client reconnects, the router checks the
credentials again and the hub compares the request's project configuration
with its saved policy. A claim, suspension or deletion must retire that
policy before the change can commit. See the
[preview authorization protocol](../runtime/README.md#local-authorization-for-anonymous-previews)
and [request timing guide](../sdk/HOSTED.md#diagnose-preview-latency).

For a [hosted function](../sdk/HOSTED.md), a successful mutation commits
writes and invalidations together. The client can subscribe from a query's
replay position. On reconnect, the SDK can resume from the last cursor.
A client outside the replay window should fetch a fresh snapshot.

For [external Postgres](../sdk/examples/scoped-postgres.mjs), a trigger
records a topic in an outbox within the application's transaction. A relay
publishes committed invalidations. The client then reads through your API,
which checks access to the data. Rolling back the transaction leaves no
notification. The topic-only relay sends no row bodies.

## What runs where

| Capability | Local or self-hosted | Managed |
|---|---|---|
| Development | CLI, local SQLite and hot reload | Optional cloud sandbox |
| Edge data and realtime | Your Worker, Durable Objects and R2 | Hosted runtime |
| Project configuration | Static JSON, your keys and allowed origins | Dashboard and project API |
| Identity | Your backend issues tokens or supplies a verifier | Optional managed guest, email and OAuth sign-in |
| Postgres | Your database and relay, including Neon | Hosted project endpoint or managed provisioning |

The [runtime reference](../runtime/README.md) covers quotas, storage, jobs,
auth verification and hosting. Billing, account management, hosted preview
provisioning and managed identity issuance are services outside this repository.

## Publishing and recovering an application

Upgrade the edge Worker, hosting writer and global hub together before enabling
deployment grants in the control plane. Then update the SDK. Keep grants in
`deployKeys`, separate from `apiKeys`. The CLI checks for paired release
support before publishing with a grant. Legacy clients, standalone function
deployments and anonymous previews can still use separate deployment calls.

A paired deployment uploads immutable assets and checks that every file is
present. The writer reserves an operation in the hub and marks the site as
updating. New page requests can briefly receive HTTP 503 with `Retry-After`.
The hub rechecks both the backend release and version, then commits code,
schema and the operation receipt in one SQLite transaction. The writer
publishes the matching frontend. Already open tabs and direct API clients
can span the change, so maintain compatibility across releases.

After a timeout, run `andromedus releases` on a linked project or
`andromedus release inspect --app` with a server key. The status check and
a recovery alarm both consult the receipt. They either finish publication
or cancel the pending operation and keep the original site. Check both IDs
before retrying. The paired rollback restores the previous frontend and
redeploys the previous backend under a fresh ID only when both releases
match and the schema and environment remain compatible. Rollback leaves
data, secrets, sessions, access policies and external side effects in place.
Take a backup before changing application data or making a breaking migration.

A deployment grant allows inspecting release and schema metadata and
publishing or reverting code for one project. It cannot directly replace
environment variables or authorize a breaking migration. Treat the grant
as sensitive because deployed code can access application data and secrets.
Static files, including the sign-in page, are public. Enforce access in
backend handlers and keep confidential data out of the build.
