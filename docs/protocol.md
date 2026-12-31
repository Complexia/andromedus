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
rooms. Connections start with eight tokens and refill at 30 per second up
to 16. This lets the relay absorb a short network stall. Older relays cap
the bucket at eight. Pace sends evenly and skip missed ticks. Unsent
samples may be replaced or dropped.
No sequence cursor, replay or persistence applies. Standard message and
connection metering still applies.

Full batches leave immediately. Partial batches use shared timers of 6 ms
for 2–4 sockets, 12 ms for 5–8 and 16 ms for 9–32. The adaptive relay
measures room traffic over intervals of at least half a second. Above
24 samples/s per member on average, the two larger groups target 10 ms
and 14 ms respectively. The timers revert when traffic slows.

At this higher rate, if a burst arrives before a batch leaves, the relay
keeps the two newest samples per socket. It sends the older one first and
the newest in a separate batch. If the older sample has already waited
more than 20 ms at the relay, it sends only the newest. Slower rooms keep
only the latest sample. The relay rechecks access before each delivery.
Recovering more samples can increase payload bytes even with fewer frames.

These are scheduling targets. Timer delays, congestion and network transit
can increase end-to-end latency. Receivers should interpolate absolute
positions and tolerate gaps. The frame format is unchanged from 0.18.0.

### Measure stream performance

See [hosted tests](hosted-benchmarks.md) for the measured trade-off between
delivery, traffic and latency in an eight-player room.

From the runtime directory, run `bun scripts/stream-benchmark.ts` for a
ten-second simulation with aligned and staggered senders. For a live
loopback test, build the SDK and use Node 22.13 or later.

```sh
(cd ../sdk && bun install --frozen-lockfile && bun run build)
node scripts/stream-loopback.mjs
node scripts/stream-loopback.mjs --stress
```

To compare a prior release, pass its installed `andromedus/dist` directory
as the first argument. Each run uses the same SDK version on both ends.
The jitter cases inject ordered upstream delays on local WebSockets.
The `--stress` case runs 32 peers at 30 Hz for 45 seconds with 0–38 ms
of injected delay and a 9% chance of up to 55 ms of additional delay.
The tests check that each sender appears at most once per batch.
They do not measure hosted performance.

- `pct` counts received peer samples divided by scheduled peer samples,
  excluding self echoes. Check `writes` to distinguish client coalescing
  from updates replaced at the relay.
- `p95` measures milliseconds from an application send to a peer callback.
  `relayP95` starts at the WebSocket write after the simulated delay.
  `gapP95` measures time between updates from a given peer.
- `bytesSec` and `framesSec` count average incoming stream payload bytes
  and frames per second per receiver. These include echoes and exclude
  WebSocket framing and transport overhead. Shorter waits can increase both.

### Profile a hosted stream

For a reproducible two-machine test, see [Stream latency measurements](stream-latency.md).
It covers clock uncertainty, browser drawing, simulated stalls and optional
operator timing on an isolated Worker.
