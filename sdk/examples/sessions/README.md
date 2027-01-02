# Andromedus Sessions (prototype)

For [direct play](#direct-play-and-optional-settlement), two players run
the rules themselves and choose whether to save the result.

An authoritative room has a fixed roster and a rules version. Players send
commands. The backend orders them and returns the resulting shared state.
A sprint accepts throttle changes and awards the winner in SQLite. A shared
pixel board resolves conflicting edits in server order and seals the board
when both artists sign it.

This prototype requires a matching SDK, CLI and runtime build. Try it from the
source tree with Bun and Node 22.13 or later. Run from the public repository root
with dependencies installed in both packages.

```sh
(cd sdk && bun run build)
(cd runtime && node scripts/smoke-sessions.mjs --bench)
```

The script starts a disposable local Worker, deploys both examples, authenticates
two players, tests concurrent commands, restarts the Worker twice with SQLite
preserved, and checks the final result. The optional benchmark drives two writers
at 30 commands per second each for three seconds. It measures local request
latency, including validation and persistence. It excludes internet latency.

## Direct play and optional settlement

For two-player practice, a cooperative puzzle or shared art, both peers can
apply the same untimed rules locally. No account or backend is required to
run the rules. Each player sees their own edits immediately. Both peers
order crossed edits by logical clock, then seat, and replay the affected
suffix. A prediction can change when an earlier edit arrives.

| What should survive? | API | Andromedus traffic |
| --- | --- | --- |
| A practice session while both players are present | `createDirectSession` with `ephemeral: true` | None |
| A portable replay kept by the players | `createDirectSession`, `proposal`, `replayDirectSession` | None |
| A shared cloud result | Both players approve the same series with `defineDirectSettlement` | Typically two authenticated mutations per series, plus any retries or app reads |
| Many small results that finish together | `directBatchRoom` and `defineDirectSettlement` with `batch` | Same approvals, one receipt write per group per flush |
| Many independent matches with an existing join and collector | `createDirectSigner` and `defineSignedDirectSettlement` | One authenticated mutation per packet of up to 64 series, plus joins and any retries |
| Repeated games with the same partner and a collector | [`createDirectPlayer`](#reuse-a-join-for-rematches) | One registration per player for up to 256 assigned rooms during the grant, plus collector submissions |
| Progress after a disconnect, server time or server-controlled ordering | `defineSession` with `openSession` or `openOptimisticSession` | Commands and checkpoints during play |

### Send inputs between two players

Both peers must agree on the rules version, a fresh room ID and the same
ordered player IDs. Bind each endpoint to the expected peer through your
own authenticated pairing flow. Use a dedicated reliable, ordered channel.
The example takes an already open WebRTC data channel. It does not supply
matchmaking, signaling or a TURN relay. Include those services in your cost
and privacy assessment. Direct connections can reveal network addresses to
the other player. Use a relay when players need that protection.

```js
import { connectBoard } from "./direct-browser.mjs";

const board = connectBoard(channel, {
  room: matchId, players: [firstId, secondId], actor: myId,
}, render, showDisconnect);

board.draw(5);     // red cell 5
board.draw(64+6);  // blue cell 6
board.draw(128);   // approve the board locally
```

The [browser adapter](direct-browser.mjs) passes `render(state, sealed)` a
board with 64 cells and the players who have signed. Retry a rejected busy
draw (`false`) when the channel is writable and the round is open. An edit
clears the signatures. When both players have signed, wait for `sealed`
before keeping a result. To include rematches in one save, coordinate
`board.nextRound()` with the other player before sending the next input.
Call `board.stop()` to remove the listeners. The caller owns the channel.

With another transport, send every string returned by `push(input)` or
`seal()` exactly once. Pass each peer packet to `receive(packet)`. After
each local or remote input, send `seal()` whenever `needsSeal` is true.
Pause input while `paused` is true. A crossed input can invalidate a
predicted finish, in which case both peers resume after confirmation.
Discard the active round after a dropped connection, invalid packet or
reducer failure. There is no server copy of an unfinished direct game.

Set `ephemeral: true` on both peers for long practice. The SDK drops confirmed
history in blocks of 64 inputs. When only one player is active, an ordered
confirmation bounds the retained history after 512 outstanding inputs.
Ephemeral play cannot produce a replay or a cloud save.

### Keep a replay or submit one result

In the default mode, each player can keep a sealed series locally.

```js
import { replayDirectSession } from "andromedus/sessions";
import { paint } from "./andromedus/direct-rules.mjs";

const proposal = board.proposal();
const json = JSON.stringify(proposal);  // keep locally if desired
const boards = replayDirectSession(paint, JSON.parse(json));
```

A local replay contains player IDs and inputs. Treat it as private,
untrusted data. To save a result in the cloud, add
`sessionReceipts: directReceiptTable()` to the schema and export a mutation
like [saveArt](andromedus/play.mjs). Both helpers come from
`andromedus/sessions`. Keep existing session tables unchanged. The example
uses fixed test identities. In production the backend must assign each
series a unique room ID, verify the room is eligible, and look up the
ordered roster on **each** approval. Pin the hub and rules version for the
whole series. Keep receipts for as long as the room can be submitted.

```js
// Run on each player's own authenticated client, using their local proposal.
const reply = await client.mutation(api.play.saveArt, board.proposal());
if (reply.status === "committed") showSaved(reply.results);
```

The first vote is held in memory for 30 seconds. A pending reply has an
`until` timestamp in milliseconds. Only a matching vote from the other
identity can finish. The server validates and replays all inputs, verifies
each round ends at the first terminal input, and stores one receipt keyed
by room. Use `result(state, round)` to retain just the score or artwork.
The default stores the terminal states. Optional `commit(db, results, match)`
writes run atomically with the receipt. Keep this callback limited to
database effects. A retry with the same proposal returns the saved results.
If the pending vote expires or the hub restarts, both players can resubmit
their own copies. Wait for a committed response before treating a result
as saved. Use an authenticated query if another player needs to read it.

Use deterministic JSON rules without timestamps, randomness, hidden state
or side effects. Increment `version` when rules or result formats change.
The two approvals establish agreement on a legal replay. They cannot prove
elapsed time, human play or fair play between colluding players. Choose
server authority for competitive timing, prizes or private information.

A replayable series allows up to 32 rounds and 8,192 input events, including
crossed edits. The encoded proposal must fit in 48 KiB. Keep each input
within 2 KiB, state within 15 KiB and the **combined** receipt, including
its fingerprint, within 15 KiB. The byte limits can bind before the count
limits. Prefer small commands and short, inexpensive reducers. Starting a
new series requires a new room ID. The host's execution limits still apply.

### Share a checkpoint across matches

Use this for a tournament or a gallery where many independent pairs finish
around the same time. The server still authenticates both players and
replays each series. It can save up to 256 verified results in one database
row. A lone match still needs a write and waits for the collection window.
Keep ordinary settlement for sparse traffic, large results, or a `commit`
callback that updates other tables.

1. Assign a permanent room with `directBatchRoom("cup_47", 3)` on the
   backend. Use 1–92 letters, digits, underscores or hyphens for the group
   and a slot from 0 through 255. Keep the group on one hub. Allocate each
   slot once across all handlers and releases. Give both clients the same
   room and ordered roster before they call `createDirectSession`.
2. Use the same `directReceiptTable()` schema. Export a separate handler
   like [saveGallery](andromedus/play.mjs). Resolve the assigned players
   from the specific room on every call. The example's fixed players are
   for local testing.
3. Each player calls `client.mutation(api.play.saveGallery, board.proposal())`
   using their own authenticated client. Send the original proposal on
   retry. The receipt already identifies the series. Omit `idempotencyKey`.

```js
import { defineDirectSettlement } from "andromedus/sessions";
import { packBoard, paint } from "./andromedus/direct-rules.mjs";

export const saveGallery = defineDirectSettlement({
  ...paint,
  players: lookupAssignedPlayers, // (ctx, room) => ordered pair from your roster
  batch: { maxWaitMs: 50 },
  result: ({ cells }) => packBoard(cells),
});
```

Keep results small. The complete slot, including its fingerprint and the
results of all rounds, must fit 240 UTF-8 bytes after JSON string escaping
inside the checkpoint. A score or three packed boards fit. To read a saved
result, authorize that exact room in a backend query, then call
`directBatchResult(ctx.db, room)` from `andromedus/sessions`. It returns
the room's results or `null`. Never expose the underlying row to a player.
The [artwork query](andromedus/play.mjs) unpacks the example boards.

On a compatible Worker, `batch: {}` collects final approvals for up to
25 ms by default. Set `maxWaitMs` from 1 to 2,000. A full queue can flush
early. Later arrivals merge into the same row without replacing earlier
results. A longer window can reduce writes for staggered finishes, at the
cost of a later confirmation. Only `committed` means the save succeeded.
After a restart or a 30-second approval expiry, both players may need to
resubmit. Local development merges each result immediately so you can
test the data format and retries. Use workerd to measure coalescing.

### Sign approvals locally

If your game already has an authenticated join and an easy way to collect
replays, each device can approve its own finished series locally. One
collector can then submit many independent pairs together. No player sends
their login token or private key to the collector. **The collector sees the
replay and player IDs**, can delay a submission or withhold it, and needs
its own authenticated account. Choose a collector the players agree to use.
The SDK leaves the transport to you.

Keep the two-call flow for a pair that needs no join or collector. Two
standalone key registrations and one submission would take three calls.
A grant can cover multiple eligible series while it remains valid. Budget
for registration, renewals, collector traffic and any reads as well as saves.

1. Deploy matching Worker and SDK builds. Keep `sessionReceipts` and
   the shared checkpoint limits above. Give each match a permanent,
   server-assigned slot on one hub. Reserve different groups for different
   handlers. The [backend example](andromedus/signed.mjs) gives Alice and
   Bob `signed:0` and `signed:2`, Carol and Dave `signed:1` and `signed:3`,
   and authorizes `curator` to submit.
   The default hub is `global`. On sharded projects set `hub(room)` in
   `defineSignedDirectSettlement` and create each player and collector client
   with that `hub`. The SDK's `client.mutation(ref, args)` uses the client's
   hub. A third argument cannot select a different hub.
2. In your authenticated join mutation, check membership and call
   `grantDirectKey(ctx, publicKey, "signed:submit")`. Choose the destination
   on the server. Add this to the normal join to avoid an extra round trip.
3. For repeated games, [reuse the join](#reuse-a-join-for-rematches).
   For a single game, create a signer in a secure browser context (HTTPS or
   localhost). For Node without global Web Crypto, pass `webcrypto.subtle`
   from `node:crypto` to `createDirectSigner`. Keep the signer on that device.

```js
import { createDirectSigner, createDirectSession } from "andromedus/sessions";
import { paint } from "./andromedus/direct-rules.mjs";

const signer = await createDirectSigner();
const { players, grant } = await client.mutation(api.signed.join, {
  room, publicKey: signer.publicKey,
});
const board = createDirectSession(paint, { room, players, actor: grant.actor });
// Play and exchange inputs and seals as above. Once the series is sealed,
// sign only the local copy. Never sign a replay supplied by the collector.
const proposal = board.proposal();
const approval = await signer.approve(grant, proposal);
```

Send the collector both approvals and one matching proposal per series.
The [client example](signed-gallery.mjs) includes `joinBoard` and
`saveBoards`. On the collector, group finished games without waiting past
their approval deadlines.

```js
import { packDirectApprovals } from "andromedus/sessions";

const packets = await packDirectApprovals([
  { proposal: firstBoard, approvals: [alice, bob] },
  { proposal: secondBoard, approvals: [carol, dave] },
]);
for (let i = 0; i < packets.length; i += 8) {
  const replies = await Promise.all(packets.slice(i, i + 8)
    .map(packet => collector.mutation(api.signed.submit, packet)));
  for (const { committed, rejected } of replies) {
    // These are room IDs. Confirm only committed rooms and retry eligible failures.
  }
}
```

Packets that reach the same group inside the collection window can share
a write. The gallery limits each wave to eight packets. Start with small
waves for long replays and measure confirmation time under load. Send
completed games promptly. Waiting for a full group can let approvals expire.
If a request fails, siblings can still commit. Retrying the same games is safe.

The backend's `rosters(ctx, rooms)` must authorize the collector and return
the current ordered pair for every requested room, in order. Return `null`
to deny one room. Check eligibility and bans here. Never trust a roster from
the collector. Keep the lookup read-only. The server checks the grants and
both signatures against the room, ordered players, rules version and exact
transcript. It replays each accepted series and saves only the projection
from `result`. The same 240-byte slot limit applies. Use an authorized query
like `signed:saved` to read a board. No `commit` callback, reward writes or
`idempotencyKey` are supported in this flow.

- A grant is tied to one player, device key, project, hub, auth policy and
  handler. It expires at `grant.expiresAt`, the earlier of 15 minutes or
  the login token's expiry. Refresh through the authenticated join before
  signing a long game. An existing grant can outlive sign-out until it expires.
  Reauthenticate a socket after a signing key or authentication policy change,
  then get new grants. Sockets opened on an older runtime also need to
  reauthenticate before using this feature.
- A local approval lasts up to 60 seconds, capped by the grant. Keep device
  clocks synchronized. The server rejects expired approvals and deadlines
  more than 90 seconds ahead. Re-sign the same sealed replay after expiry.
- A malformed packet, duplicate slot, stale roster read or failed transaction
  can fail the request. An invalid signature, illegal replay, expired approval
  or conflicting saved result rejects only its room. Retry the original
  packet on a lost response while valid. Identical committed results need
  no new receipt write, even with fresh signatures. Never reuse a slot for
  another match.
- Pass up to 256 distinct series to the packer. It splits by group, up to
  64 matches and 36,864 total inputs per packet, 63 KiB of encoded arguments
  and 256 KiB of expanded rows. The per-series limits above still apply.
  Gzip is automatic when available and useful. Set `compress: false` for
  plain JSON or lower `maxMatches` and `maxInputs` for expensive rules.
  A single oversized series must be made smaller. The usual Worker CPU
  and database limits still apply.
- Hosted `maxWaitMs` defaults to 25 ms (1–2,000). Longer waits can combine
  more packets in a single write. Local development saves each packet
  immediately. These signatures prove agreement on a legal replay and
  cannot establish timing or prevent collusion.

Keep the collector's existing authenticated socket open if it already has
one. The default client can use an open RPC-capable connection, or set
`transport: "ws"` on the collector. You still pay for the function calls
and any writes. Include connection setup, connection time and any idle
periods when comparing this with HTTP.

### Reuse a join for rematches

If several rounds can share one save, use `board.nextRound()` between
them. This avoids a separate receipt and collector request for each
round. If every series needs its own save, the server can assign rooms
in advance. Return the other room IDs in `rematches` on the authenticated
join. Use up to 255 distinct additional slots with **the same ordered pair, hub
and settlement handler**. Each room needs its own permanent slot. Keep the
join safe to repeat for renewals. For example, the gallery gives Alice
and Bob `signed:0` and `signed:2` in one call per player.

```js
// In the join mutation, after looking up this player's assignment on the server.
const { players, rooms } = requireMember(ctx, room);
const grant = await grantDirectKey(ctx, publicKey, "signed:submit");
return { players, grant, rematches: rooms.filter(id => id !== room) };
```

Make one player per client and join handler, outside the game loop. Each
device calls the same code. For Node without global Web Crypto, pass
`{ subtle: webcrypto.subtle }` as the third argument to `createDirectPlayer`.

```js
import { createDirectPlayer, createDirectSession } from "andromedus/sessions";
import { paint } from "./andromedus/direct-rules.mjs";

const player = createDirectPlayer(client, api.signed.join);
async function start(room) {
  const seat = await player.join(room);
  const board = createDirectSession(paint, seat);
  return {
    board, rooms: seat.rooms,
    async approve() {
      const proposal = board.proposal(); // after both players have sealed
      return { proposal, approval: await seat.approve(proposal) };
    },
  };
}

const first = await start("signed:0");
// Play, seal and submit this board. When both peers choose a rematch,
// confirm the new room is in first.rooms and has never been played.
const next = await start("signed:2");
```

While the grant is valid, joining an assigned rematch and approving its
sealed replay need no server call. Each player signs again for that room.
The collector still submits the result. The server checks both approvals
and the **current** roster before saving. A removed player can finish
playing locally and still be denied a save. Keep ordinary authenticated
joins for games that need a fresh eligibility decision before play.

- `seat.rooms` includes the requested room and any other rooms supplied at
  registration. It can include completed games. Never infer assignments
  from a slot number. Omitting `rematches` allows reuse only for that room.
- The player keeps up to 256 room assignments in memory. An unlisted,
  evicted or expired room needs a new join. Concurrent requests share a
  pending registration when it covers their rooms. After expiry, even
  `seat.approve()` can renew through the join. It refuses to approve a
  different actor or ordered pair. `seat.expiresAt` is the deadline at join.
  Use the returned approval's `until` when sending it to a collector.
- Call `player.clear()` on exit or external account changes. The gallery's
  `leaveGallery(client)` does this. Clearing invalidates issued seats and
  pending work. A normal reconnect or token refresh for the same login
  keeps the original deadline. Sign-out, changing the client's token
  provider, discarding the session or disposing the client invalidates
  local seats. Cached joins skip `getToken`, so tell the client about
  account changes promptly. Clearing local state cannot revoke approvals
  already sent. Enforce revocations at settlement.

Use the same client as the lobby if it already has an authenticated
connection to the right hub. Opening a new player socket solely for a
join adds an upgrade and connection accounting. HTTP works for games
that otherwise play over a peer connection.

### Measure direct play

Run from the public repository root after building the SDK.

```sh
(cd sdk && node --max-old-space-size=96 examples/sessions/benchmark-direct.mjs 1)
(cd runtime && node scripts/smoke-sessions.mjs --direct)
(cd runtime && node scripts/smoke-sessions.mjs --direct-batches 256 0)
(cd runtime && node scripts/smoke-sessions.mjs --direct-batches 256 25)
(cd runtime && node scripts/smoke-sessions.mjs --direct-batches 256 50)
(cd runtime && node scripts/smoke-sessions.mjs --direct-batches 256 1500)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 25 full)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 1500 full)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 25 varied)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 25 plain)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 64 25 short 64)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 1500 full 32 warm)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 1500 full 32 cold)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 2048 1500 full 32 warm)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 2048 1500 long 32 warm)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 1500 full 32 warm 4 fresh)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 1500 full 32 warm 4 reuse)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 1500 full 32 warm 4 fresh --player-sockets)
(cd runtime && node scripts/smoke-sessions.mjs --direct-signed 256 1500 full 32 warm 4 reuse --player-sockets)
```

The first argument is simulated player-hours at 10 edits per second per
player. The process sends strings directly between two SDK instances.
The second command tests three 70-second-equivalent boards at full speed,
two authenticated HTTP approvals in a disposable Worker, retries, conflicting
votes, restarts and a burst of 32 series. It counts SQL row writes, hub KV
operations, account writes and alarm schedules separately.

`--direct-batches` takes the number of independent pairs (1–256) and the
collection window in milliseconds. Zero selects the ordinary per-room
control for this benchmark only. Up to 32 pairs start submitting every
100 ms. Each series contains three boards. The harness times both approvals
together, restarts the Worker, checks every result, rejects unauthorized
reads and verifies that retries write no new receipts. The `receipts` count
is a subset of `writes` (hub SQL rows). The local account ledger must report
one execution per approval and one billed row per receipt write for this
workload. KV writes, account writes and alarm schedules are separate.

`--direct-signed` takes 1–2,048 independent pairs and a 1–2,000 ms window.
It measures joins with and without registering a key, then times signing,
packing and saving independently of registration. The collector receives
approvals in memory. One packet counts as one execution. Above 256 total
series, the local fixture uses Pro limits for the accelerated workload.
The optional fourth argument sets the number of pairs finishing every
100 ms (default 32, maximum 64). Use at most 256 cohorts so retries fit
the approval lifetime. `full` uses the same 4,200 edits
and six finish inputs as the two-call comparison. `varied` changes earlier
edits while keeping the final board reproducible. `plain` disables gzip.
`short` uses 384 edits. `long` uses 8,184 varied edits plus six finish
inputs, close to the 8,192-input limit. At 10 edits per second per player,
divide the edit count by 36,000 to get equivalent player-hours per pair.
`requestBytes` measures HTTP request bodies only. The optional fifth
argument picks HTTP (default), a new collector socket (`cold`), or a socket
connected before timing (`warm`). The latter reports setup separately.
Compare `calls`, HTTP `requests`, socket `upgrades`, inbound `messages` and
`socketBytes` separately. The harness also exercises the four-player
gallery, read isolation and fresh approvals submitted on the wrong hub.

To compare repeated games, set the sixth argument to the number of series
per pair. Use up to 256 pairs and 2,048 series total. Each wave uses a
different group. The final argument selects a new registration per series
(`fresh`) or one registration for the assigned rooms (`reuse`, the default).
Both cases keep the same player clients and skip the keyless control.
Sum all `Device registration` and `Direct settlements` rows, including
the first join. `tokenReads` counts player credential lookups during joins.
`pairP95Ms` times both players joining a room concurrently, with up to
16 pairs at a time.
The harness checks every room again after restart. Replays run at full
speed. The edit time at 10 Hz must fit within 15 minutes, excluding any
breaks. Shorter logins and idle time can require earlier renewal.

Add `--player-sockets` for up to 256 pairs to measure joins on lobby
sockets that are already open. The fixture uses Pro limits above 24 pairs
in this mode. Each `Socket setup` row reports the corresponding group
of player or collector upgrades separately. Add those rows once when
modeling newly opened sockets. Include the cost of keeping connections
alive and closing them separately. The `cold` collector already counts
its upgrade in the first settlement.

These tests use local processes and loopback
networking. They do not measure a hosted bill.

## Use with your own backend

1. Add `sessions: sessionTable()` to your schema. Import it from
   `andromedus/sessions`. Copy the example handlers you need, including the
   results table if you use the sprint. Run codegen as usual.
2. Replace the sample's fixed Alice and Bob IDs with your trusted roster lookup.
   Read membership and check permissions on every call, including result queries.
   Use a fresh room ID for each match. Keep the same version, hub assignment and
   roster throughout a match. Reject unknown rooms before allocating state.
3. Connect a signed-in client with generated references. Use one issuing client
   per player. All members can see the entire state. Keep secrets and hidden
   information out of it.

```ts
import { openSession } from "andromedus/sessions";
import { api } from "./andromedus/_generated/api";

const game = await openSession(client, api.play.sprint, {
  room: matchId, version: "sprint-1",
});
await game.send(true);            // throttle down
const frame = await game.sync();  // advance to server time and read state
render(frame.state);
```

Use the board with `api.play.board`, version `board-1`, and commands like
`{ cell: 5, ink: "#00aa88" }` or `"sign"`. Each command returns a snapshot
to the caller. To observe peers, call `sync()` when needed, or use Streams
for replaceable positions and cursors. A live query on the results table can
notify observers of a durable finish. There is no background polling.

## Predict and batch disposable edits

Use this source build of the SDK and redeploy the rules before enabling batching.
The original board checkpoints every eight edits. The separate `sketch`
handler uses the same drawing rules with a longer recovery window. It accepts
groups of up to 32 edits. A single client sends its inputs in order. Two
artists can draw at once, and the server decides which group arrives first.

```ts
import { createAndromedusClient } from "andromedus";
import { openOptimisticSession } from "andromedus/sessions";
import { api } from "./andromedus/_generated/api";

const client = createAndromedusClient({
  url, project, publishableKey, getToken, transport: "ws",
});
const sketch = await openOptimisticSession(client, api.play.sketch, {
  room: boardId, version: "sketch-1",
  replaceKey: edit => edit === "sign" ? undefined : String(edit.cell),
  predict(state, edit) {
    if (edit !== "sign") {
      state.cells[edit.cell] = edit.ink;
      state.signed = [];
    }
    return state;
  },
});

for (const edit of stroke) render(sketch.push(edit));
const receipt = await sketch.flush();
render(sketch.predicted);
console.log(receipt.revision, receipt.checkpoint);
```

- `push` only predicts on this device. The server never accepts a client
  snapshot. Keep the predictor pure apart from its private state copy.
  Only grant rewards from the server's terminal transaction.
- Flush at a stroke boundary, before the buffer fills, and before leaving.
  An empty flush sends nothing. At ten edits per second, flushing every five
  edits adds up to 400 ms before submission. Stream the live cursor separately.
  A persistent WebSocket avoids an HTTP request per batch, including in workers.
- While one flush is in flight you can push the next group. The SDK reapplies
  those edits on top of the server reply. Await one network operation at a time.
  On error the SDK discards predictions. Call `resume()`, inspect `lastSeq`
  and reconcile any edits you kept locally. Never replay blindly. Reopen after
  switching identities. A terminal response drops any remaining predictions.
- Use `maxBatch` (2–32) only for untimed reducers. A batch is limited to
  8 KiB of JSON and each input to 2 KiB. Each input consumes a rate credit,
  including repeats. Validation failure rolls back the batch. If the game
  ends mid-batch, the server stops at the winning input. A batch commits at
  most one checkpoint. Use individual commands for timing-sensitive decisions.
- The sketch saves on the first active request after 30 seconds of changes
  or 1,024 edits, whichever threshold it reaches first. A crash can lose up
  to 1,023 accepted edits. Both signatures seal the board immediately.
  `checkpointEvery: "finish"` skips all intermediate saves and can lose
  the entire active round. Opening, recovery and finishing still write
  durable state. Never enable this mode for valuable intermediate progress.

The optional `replaceKey` keeps the last of consecutive unsent assignments
to the same key. Painting cell 5 red and then blue before flushing sends
only blue. A different key, an undefined key or a flush ends the run.
Prediction rolls back the replaced edit. Only the transmitted inputs consume
sequence numbers and rate credits. Use this only when dropping intermediate
values is valid. Keep every relative movement, score increment and purchase.
The server must validate every received edit even if clients compact them.

### Play another round

Use this source build on the client and redeploy the rules. Keep one client
per signed-in player on the same hub. Once both players sign the board,
each client needs a terminal snapshot. The first signer can call `sync()`
after the second signature. Give both players the same fresh room ID.

```ts
if (sketch.snapshot.status === "finished") {
  sketch.nextRound(nextBoardId, { cells: Array(64).fill(""), signed: [] });
  render(sketch.push({ cell: 5, ink: "#00aa88" }));
  await sketch.flush();
  render(sketch.predicted);
}
```

`nextRound` updates the current handle. The starting state is local and
never sent. The first flush joins and submits the batch in one request.
The server checks membership and creates the real state from the rules,
or joins a peer who already started the room. This first batch becomes
durable when it creates the room. Local edits made during the request
are replayed on the returned state. While `starting` is true, use
`predicted`. Reading `snapshot` requires a successful flush, sync or resume.
An empty first flush or a sync opens the room without submitting edits.
After a lost reply, call `resume()` and compare `lastSeq` before resending.
Open a new handle when switching player, rules version or hub.

### Measuring the trade-off

After building the SDK, run `node scripts/smoke-sessions.mjs --batches`
in the runtime directory. Choose one flag per run. The two writers use
authenticated WebSockets and edit at the specified rate per player.

| Flag | Duration | Edits per second | Edits per submission |
| --- | ---: | ---: | ---: |
| `--rounds` | 4 × 8 s each | 10 | Sketch 5, reconnect vs reuse |
| `--batches` | 35 s each | 10 | Board 1, sketch 5 |
| `--slow` | 120 s | 2 | Sketch 1 |
| `--steady` | 120 s | 10 | Sketch 5 |
| `--coarse` | 120 s | 10 | Sketch 10 |
| `--settlement` | 210 s | 10 | Sketch 5, sustained usage |
| `--rematches` | 3 × 70 s | 10 | Sketch 5, reusing sockets |
| `--rematches --adaptive` | 3 × 70 s | 10 | Same workload with adaptive saves |

The rounds test counts handshakes, messages, reads and writes across four
completed games per variant. It verifies both final boards in each game.
The rematch tests settle outstanding usage before reading the counters,
check that the ledger received every message and count account writes
separately. The `--adaptive` variant uses the recovery limits below.
The other tests estimate request and row cost during play.
The board and sketch comparison changes both batching and checkpoint
policy. The p95 includes time spent waiting for the group to fill. At ten
edits per second the first edit in a group of ten waits 900 ms. Use a
time limit as well as a count limit in applications with irregular inputs.

The single-round tests estimate marginal USD per 1,000 player-hours using
[Durable Objects paid rates](https://developers.cloudflare.com/durable-objects/platform/pricing/).
The estimate counts one request per 20 incoming WebSocket messages and one per alarm
at $0.15 per million, reads at $0.001 per million and writes at $1 per
million. Hub counters include deferred SQL bookkeeping, KV get, put and
delete calls, and one write for every `setAlarm()`. The test forces a
flush of deferred SQL counters at both ends of the measurement window.
The subtotal excludes connection setup, teardown, duration, storage rent,
other objects, Workers and included allowances. Verify billed usage on the
host before setting a budget.

## Writing rules

Use `defineSession({ version, players, initial, input, apply, finished })` as an
exported backend mutation. See [the handlers](andromedus/play.mjs).
Supply a validator for input and enforce semantic limits in the reducer.
Treat `players`, `initial`, `apply`, `step` and `finished` as deterministic.
Invocations can retry on conflicts. Only use the supplied database writer
in `commit` for final effects. Its writes and the terminal checkpoint commit
together. A repeated finish returns the stored result.

The default hub is global. A deterministic `hub(room)` rule can pin a match to a
configured regional hub. Route all clients and result queries to the same hub.
Never change that mapping mid-session. Moving an existing match between hubs
is unsupported. Local development uses the global hub.

## Timing, failure and cost

- The optional `step` runs on demand before inputs and reads, using elapsed
  server time at `hz` (default and maximum 30). A request advances at most
  120 ticks and discards excess idle time. An inactive room schedules no work.
  A race reaches its finish on the next request that observes the crossing.
  Use a dedicated simulation service for uninterrupted, frame-critical physics.
- `revision` counts accepted inputs. `checkpoint` is the durable revision.
  By default save after 128 inputs or on the first active command after five
  seconds of changes. Set `checkpointEvery` (1–1024) and `checkpointMs`
  (100–60000). With an interval of eight inputs, a crash can lose up to seven
  accepted edits. Use one for edits that must survive acknowledgement. There
  is no timer flushing the final idle tail.
- For disposable, untimed edits, opt into `adaptiveCheckpoint` to postpone
  intermediate saves while inputs arrive less than one second apart. For
  example, combine `checkpointEvery: 1024` and `checkpointMs: 30000` with
  `adaptiveCheckpoint: { maxEdits: 2048, maxMs: 90000 }`. A burst can now
  lose up to 2,047 accepted edits in a crash. The first command at either
  extended threshold saves immediately. A pause of at least a second, sync,
  duplicate or open uses the ordinary thresholds on that command. No timer
  runs while idle. Both limits must be at least their ordinary thresholds,
  up to 8,192 edits and 300,000 ms. Timed games and finish-only sessions
  reject this option. Recovery and final results always commit immediately.
- After a lost response, reconnect or conflict, await `resume()` and reconcile
  its snapshot before issuing another command. Recovery increments the epoch
  and restores only the trusted checkpoint. Compare `lastSeq` with the sequence
  you sent. Never blindly replay a new command for an already accepted input.
  Each participant has a contiguous sequence starting at one. Repeated numbers
  are ignored. Gaps and old epochs are rejected. Await one operation at a time.
- `lifetimeMs` defaults to ten minutes (one second to one hour). An expired
  room returns its last checkpoint without granting a reward. Finished rooms
  release memory on commit. Expired slots are reclaimed lazily. Durable rows
  remain for reconciliation. Archive them under your own retention policy.
  Never delete a live row or recycle a room ID.
- Limits per hub are 128 resident rooms, 32 participants per room, 2 KiB of
  JSON per input, and 15 KiB for the encoded frame including counters. Each
  participant has 60 initial command credits, replenished at 30 per second.
  Existing function CPU, request, attempt and storage limits also apply.
- Each command is an authenticated mutation. Ordinary invocation and database
  usage applies, including reads of the checkpoint and your membership lookup.
  There is no separate Sessions pricing in this prototype. Prefer input changes
  over frame-by-frame traffic. A 30 Hz simulation can advance with far fewer
  requests. Keep high-frequency visual updates on Streams.
