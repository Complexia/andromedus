# Andromedus Sessions (prototype)

A room has one server authority, a fixed roster and a rules version. Players send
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
