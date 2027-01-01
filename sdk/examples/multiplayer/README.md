# Andromedus Playroom

Three small multiplayer apps share a local launcher and use the public
Andromedus SDK. Each has a browser entry point and its own backend module.
You can copy this directory out of the repository. No account or cloud
credentials are needed.

## Run with two players

Use Node 22.13+ and Bun. From this directory run the following.

```sh
bun install
bun run start
```

Open [Playroom](http://127.0.0.1:3401) and choose **Second player**.
The new tab gets a separate identity. Keep both windows visible to see
live movement. Reload either page to resume that player's saved data.
The room button joins or creates another room across all three apps.
To change the port, run `PORT=3402 bun run start` and open the printed URL.

To run the automated checks, use `bun run test` or `bun verify.mjs`.
They use generated identities, a temporary database and ephemeral ports.
They exercise two connected users, authorization, stale and duplicate
requests, rival updates, board convergence, a full rescue and a disk restart.

### Switchback · [browser](race.mjs) · [backend](andromedus/race.mjs)

Start a lap in both windows. The car accelerates automatically. Steer with
A/D or left/right and brake with S or down. Touch controls work too.
Hit the yellow pads and dodge oil. The leaderboard ranks verified times.

- The driver runs [fixed 60 Hz steps](circuit.mjs) immediately. Six-byte
  absolute samples travel on a restricted stream at up to 20 Hz. Other
  clients advance from the last displayed position and predict up to
  50 ms of travel. The high 15 bits of the progress word identify the lap.
  Delayed packets cannot rewind a driver. Keep both players on the same
  example version. Parked cars send a heartbeat. Motion makes no database calls.
- Start and finish are the only writes per completed lap. The server checks
  the driver and course, replays at most 5,400 commands, requires the last
  command to be the first crossing, then closes the run and records a best
  in the same mutation. No client-supplied time is accepted.
- Disconnect mid-lap, finish locally and retry after reconnecting. A
  pending finish lives in the tab until accepted or the page closes.
  This is a ghost time trial. There are no collisions. The result measures
  simulated time. A valid replay can be scripted and does not prove human
  input or wall-clock speed.

### Pinboard · [browser](board.mjs) · [backend](andromedus/board.mjs)

Draw in both tabs. Choose Note and tap to add text. Use Move to drag
a saved note, including one made by the other player. Undo removes your
most recent surviving mark. Click Connected to disconnect, draw and
reconnect. Try moving the same note on both screens during the gap.

- The cursor stream sends four bytes at up to 15 Hz. A stroke is rendered
  locally as you draw. Lifting the pointer commits a single mark of up
  to 36 simplified points. Notes support 80 characters.
- Up to three independent edits can be in flight. Edits to one mark
  stay ordered. Creates retry with the same permanent mark key. The unique
  index and revision check make an extra mutation receipt unnecessary.
  Moves and deletes retain stable mutation IDs. The first accepted move wins a
  same-revision race. The other editor sees a conflict notice. Only the
  creator can remove a mark. A deletion leaves a tombstone to prevent
  accidental revival by a delayed create.
- The query exposes each mark key as `_id`. A supporting hosted runtime
  sends small changes as row operations. Clients also accept full snapshots
  on initial load, reconnect, reordering or cache eviction.
- Each room allows 100 marks including tombstones to bound snapshot size.
  Start another room for a fresh board. Queue persistence requires browser
  storage. Use separate seats for concurrent editing.

### Ember Isle · [browser](camp.mjs) · [backend](andromedus/camp.mjs)

Gather supplies by tapping trees, rocks and berries. Feed the shared fire
and raise three signals before it goes out. Every sixth move burns three
flames. One wood and one rock craft an axe that doubles wood yields.
Work together by having one player feed the fire while the other builds.

- The island advances only on successful moves. No background timer runs.
  The [rules](island.mjs) run inside a mutation with an expected world
  revision. A race for the same harvest has one winner. If another action
  wins, review the new state and choose again.
- Each player watches a projection of the island plus their private pack.
  Gathering, crafting and spending update both records atomically.
  A new expedition resets the island and keeps supplies, tools and level.

## Local trust and limits

[The launcher](serve.mjs) binds to loopback, bundles the web client in
memory and starts local SQLite. Your browser stores a random seed per seat.
The launcher derives an identity for that room, signs a short-lived token
and grants only the room's two stream topics. The backend also checks the
room claim on each query and mutation. The signing secret stays server-side.
Anyone on this computer can join any named demo room.

Use the same browser origin and seat to recover saves. Clearing site data
loses that identity. Restart the launcher and reload after changing code.
Keep `.andromedus/` private. To host an adaptation, replace the local
launcher with trusted sign-in, issue room grants after checking membership
and deploy the backend functions and shared modules together. Local room
names and browser seeds are unsuitable for production authentication.

With a runtime and SDK that support room claims, the trusted server can
issue the same grants after verifying the user and room membership.

```js
const { token } = await server.tokens.create({
  user: { id },
  claims: { room },
  topics: ["race", "board"].map((app) => "auth:stream:locked:" + app + "-" + room),
  expiresInSeconds: 900,
});
```

The pinned 0.24.1 local demo signs directly. Upgrade both the token issuer
and edge runtime before using the hosted call. Older versions omit the claim
and the example refuses access.
