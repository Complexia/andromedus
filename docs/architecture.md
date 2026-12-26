# How a change reaches a subscriber

The [SDK](../sdk/src/client.ts) opens a WebSocket when a subscription needs it. A
project slug selects the configuration. The [Worker](../runtime/src/router.ts)
verifies credentials and routes the request to a Durable Object for that
project and shard. Each object has its own SQLite database. Use a consistent
shard key for related writes and reads. Transactions are local to one object.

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
