# Use Andromedus from your engine

Use the [OpenAPI 3.1 contract](https://andromedus.dev/openapi.json) for the
subset covering player functions, server-issued tokens, document management
and private file transfers. The [runnable client examples](../sdk/examples/checkpoints)
use fetch and WebSocket. A deployment may have additional APIs. The SDK
also handles reconnect, offline queuing and subscription replay.

## HTTP

Use HTTPS and the base /v1/projects/{slug}. POST JSON to /fn/query,
/fn/mutation or /fn/action with X-Andromedus-Publishable-Key and, for an
authenticated function, Authorization Bearer followed by a player JWT.
Send `{"path":"checkpoints:load","args":{}}` and read value on success.
For 4xx check error and message. Refresh expired credentials before
reconnecting. Back off with jitter on rate limits and temporary failures.
A timed out write may have committed. Read the revision before retrying.

Keep server credentials off devices. A trusted service can POST /tokens
with its bearer secret and a verified user.id plus grants. Never forward
caller-selected identities or grants. Use authenticated project mode for
restricted shared state. The personal user/{id} document belongs to that
subject. A docs grant can explicitly delegate it. docsRead grants read
access. docs grants allow writing the entire named document.

## Live document socket

Open wss://api.andromedus.dev/v1/projects/{slug}/docs/ws with URL-encoded
query parameter doc=space/name. Include clients as a comma-separated list
of up to 16 active writer IDs on reconnect. Offer WebSocket subprotocols
`durango-live.v1`, `durango-live.pk.<publishableKey>` and
`durango-live.auth.<playerJWT>`. Never put credentials into logs.
Use text frames. A text ping gets a text pong.

1. Wait for state. Replace the base with data. v is the current version,
   ro marks read-only access, and seen and saved map requested writer IDs
   to their applied and durable high-water marks respectively.
2. Send e.g. `{"t":"change","c":"writer7","n":1,"ops":[{"p":["level"],"v":3}]}`.
   Use unique random writer IDs (1–40 ASCII letters, digits, underscore or
   hyphen). Increase n per writer, starting at one. Keep each writer ordered.
   Use add for numeric increments. A path without v or add deletes that field.
   Create parents first. An empty path can set the root to an object.
3. Apply changes.b triples [writer, sequence, ops] in order, including your
   own changes exactly once. An empty writer denotes a server edit. A lone
   writer may get no echo. ok.b pairs [writer, sequence] establish ordering
   without replaying your own operations. Only saved.b pairs or state.saved
   confirm durability. A reject carries c, n, error and message. Reconcile
   rejected operations before submitting new edits.
4. After disconnect, fetch a fresh token and reconnect with the same client
   IDs. Replay only unseen batches with identical IDs, numbers and operations.
   Keep seen but unsaved batches until durable. Discard pending writes from a
   different identity. Deleting a document clears its receipts. Use a new
   document ID for a new run to avoid stale retries across deletion.
5. Stop on 4400 (invalid) and 4403 (denied), refresh on 4401 (authentication)
   and back off on 1013 (busy). The one-batch native.mjs example handles a
   durable write. Use the universal client for full replica management.

### Binary position streams (SDK 0.18.0 and later)

Use the existing authenticated socket. Subscribe to `auth:stream:<room>`
or `auth:stream:locked:<room>`. The second form requires the exact topic
in the signed `topics` array. Project topic restrictions also apply. Wait
for `subscribed` with `streamVersion: 1` before sending. Recheck this on
reconnection. Room names match `[A-Za-z0-9_-]{1,64}`.

* Client frames start with byte `0xa1`, a one-byte topic length, the
  ASCII topic and 1–512 bytes of absolute state.
* Server frames start with byte `0xa2`, a one-byte topic length and the
  ASCII topic. Each following record contains a one-byte user ID length,
  a server-assigned UTF-8 user ID, a two-byte big-endian sample length
  and the sample. Lengths count bytes. Read up to 32 records to end of
  frame. A shared batch may include your own sample.

The relay allows 32 sockets per room and 30 samples/s per socket across
rooms with a burst of eight. Unsent samples may be replaced or dropped.
No sequence cursor, replay or persistence applies. Standard message and
connection metering still applies. Run `bun scripts/stream-benchmark.ts`
in the runtime directory for a ten-second simulation with aligned and staggered senders.
Counts exclude framing and transport overhead. Staggered senders can
produce more batches.
