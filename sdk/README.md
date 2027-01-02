# `andromedus`

Universal, zero-lock-in realtime edge backend SDK and CLI for **Andromedus** ([andromedus.dev](https://andromedus.dev), powered by Durango): typed backend-as-code functions (`schema.ts`, queries, transactional mutations, actions, HTTP routes, crons, queues, workflows), hibernatable WebSockets, automatic table-reactive queries on TanStack Query, live presence, and atomic hot SQLite state.

Works across **browsers, Next.js, TanStack Start, Expo / React Native, Node.js, Bun, Deno, and Edge runtimes** with no external dependencies in the core client. The deployment CLI uses esbuild.

## Try multiplayer in two tabs

Open [Andromedus Playroom](https://github.com/Complexia/andromedus/tree/main/sdk/examples/multiplayer) for a time trial with
server-verified laps, a collaborative whiteboard with offline edits and a
cooperative survival game with persistent inventories. All three run
locally with the public SDK and no account.

### Realtime behavior

After a successful connection the client makes a short series of jittered
retries starting at 200 ms, then returns to exponential backoff. An explicit
`baseBackoffMs` keeps the configured exponential schedule. A browser online
event can resume the connection immediately.

For small reactive arrays, return a unique, stable string `_id` on every
row. The hosted runtime can send changed rows after evaluating the query
with the subscriber’s permissions. It falls back to a snapshot when the
order cannot be preserved or a patch would cost more. The callback still
receives the complete result. Treat query results as immutable.

## Add persistence to an existing game

Run `andromedus inspect storage --json` from a source checkout with this
CLI build. Check help first on older installations. This command does not
load project code. It scans up to 32 MiB of source (1 MiB per file), skips
symlinks, hidden paths and common build outputs, and reports possible
storage keys, source locations and merge logic. It cannot measure browser
records. Treat filenames and keys as private. Confirm dynamic keys manually.

See [game recipes](https://andromedus.dev/games), [publishing options](https://andromedus.dev/games/publishing),
[HTTP and WebSocket contracts](https://github.com/Complexia/andromedus/blob/main/docs/protocol.md)
and the [checkpoint example](https://github.com/Complexia/andromedus/tree/main/sdk/examples/checkpoints).
The client examples work without a game SDK.

### Authoritative Sessions (prototype)

[Sessions](examples/sessions/README.md) let server rules order player inputs,
advance a simulation on demand and commit one durable outcome. Try the sprint
and shared pixel board with the matching development SDK and runtime. Use
Streams for replaceable movement between snapshots. For untimed edits,
[optimistic sessions](examples/sessions/README.md#predict-and-batch-disposable-edits)
predict locally and send a group of inputs for server validation with one call.
Use [nextRound](examples/sessions/README.md#play-another-round) to keep the
connection open and send the first edits with the next round's join.

For casual two-player games, [direct play](examples/sessions/README.md#direct-play-and-optional-settlement)
runs untimed rules on both devices over your own ordered channel. Practice
uses no Andromedus requests or writes. For a cloud save, both players approve
one replay and the server verifies the series before committing a receipt.
When many matches finish together, [batched settlement](examples/sessions/README.md#share-a-checkpoint-across-matches)
lets up to 256 independent series share a checkpoint. Each series still
requires both players' approval. If players already join a match and can
send their approvals to a collector, [sign locally](examples/sessions/README.md#sign-approvals-locally)
and submit up to 64 short series in one authenticated request. The server
checks both keys, the current roster and each replay before saving.
For [rematches](examples/sessions/README.md#reuse-a-join-for-rematches),
`createDirectPlayer` lets each device join once and approve new games
locally while its grant and server-assigned rooms last.
This opt-in path requires matching SDK and Worker builds.
Use authoritative Sessions for timing, hidden state and competitive play.

### Stream positions and save replays

Use Andromedus 0.18.0 or newer. The client waits for the server to
acknowledge stream support before sending binary frames.

For regional matchmaking, see [choosing a stream hub](https://github.com/Complexia/andromedus/blob/main/docs/stream-placement.md).
A compatible Worker can issue ping-only probes and short-lived restricted
room sessions. Keep one hub for the entire match.

Hosted sockets allow 60 ordinary frames per 10 seconds, shared by presence,
subscriptions and other control messages. At eight presence updates per second
you can exhaust this allowance before the window resets. Listen to
`client.onError` for `limit_exceeded`. Send movement through `client.stream()`
and chat through an acknowledged mutation with a live query or replayable events.
RPCs and binary streams have separate budgets.

Use presence for a lobby roster and a stream for changing positions. For a
private race, admit the player on your server before minting a short-lived
token with the exact topic. Derive the player ID from your verified session.

```ts
// Server, after checking membership
const { token } = await server.tokens.create({
  user: { id: playerId }, topics: ["auth:stream:locked:race1"],
});

// Client authenticated with that token
const race = client.stream("race1", {
  restricted: true, hz: 10,
  onBatch(samples) {
    for (const { userId, data } of samples) {
      if (userId !== playerId) drawRemotePlayer(userId, data);
    }
  },
});
race.send(Uint8Array.of(10, 42)); // absolute position in a small grid
// Call race.close() when leaving the race.
```

By default any signed-in player allowed by project policy can join the
unlocked room. Restricted rooms are separate. Room names accept 1–64 ASCII
letters, digits, underscores or dashes. Each room holds up to 32 sockets in
one hub. Use distinct rooms for separate matches. Encode 1–512 bytes per
sample. The client defaults to 10 Hz, with a shared ceiling of 30 updates
per second per connection. A false return means the client skipped the
update. A true return only means it accepted a sample for best-effort delivery.
While the WebSocket reports buffered bytes the client keeps only the newest
unsent position per stream. A position more than 250 ms past its scheduled
send is discarded. The client cannot recall writes already in transit.
Changing accounts closes existing streams. Rejoin after authentication.

At capacity a compatible relay can immediately transfer your stream to
its replacement socket. The SDK uses Web Crypto to generate a separate
random key for each stream. The relay verifies the signed-in user and
room access again. Other tabs keep their own seats. Keep the same stream
open across reconnects. Reloading the page creates a new stream.

If the relay still counts a lost socket when its replacement joins a full
room, the SDK retries that stream subscription up to three times on the
replacement socket with exponential backoff. Each rejection still reaches
`onError`. Retries keep the original handshake deadline and stop when the
stream closes. First joins and clients using `strictFrames` do not retry
a full room this way.

For fast streams on a path that hides queued bytes, try `streamPings: true`
on the client. This adds up to one text ping per seven position writes
across rooms. A delayed pong makes the client replace unsent positions
even if the socket reports an empty buffer. It can also reduce delivery
on slow return paths. The option defaults to false. A pong does not confirm
that a position was accepted or delivered.

The relay usually keeps only the latest sample per socket. Above 16 Hz per
member, a room of compatible readers can receive the two newest samples
in one compact frame. Callbacks run in order, with at most one sample per
socket in each batch. Above 24 Hz, mixed rooms can use separate frames.
If the older sample has waited over 20 ms at the relay, only
the newest goes out. After a 150 ms gap between relay checks, the next
34 ms also use latest-only batching. There is no replay.
The relay sends complete batches immediately and shortens the wait for
partial batches in busy rooms. For a steady 30 Hz target, schedule ticks
against a monotonic clock. Sleeping for 33 ms after each send adds the
time spent processing each frame to the interval. Skip missed ticks after
a stall and send the current position. See the [stream protocol](https://github.com/Complexia/andromedus/blob/main/docs/protocol.md#binary-position-streams-sdk-0180-and-later).
Start at 10 Hz and interpolate between updates. Higher rates and shorter
windows can increase downstream traffic. Validate peer data. Keep physics
local and validate important outcomes on a trusted server.

The current client negotiates compact sender slots with supporting servers.
Your callback still gets the full user ID. Pass `compactStreams: false` to
the client constructor to compare against the original wire format.

For visual motion, use two validated samples on the same clock. Interpolate
at a slightly delayed render time or allow a short prediction window.
When an authoritative update arrives, store the difference between the old
drawn position and the corrected position. Decay that error while drawing.

```ts
import { sampleStreamValue, decayStreamCorrection } from "andromedus";

const a = { timeMs: 100, value: 10 };
const b = { timeMs: 140, value: 14 };
sampleStreamValue(a, b, 120);     // 12
sampleStreamValue(a, b, 200);     // 14, prediction is off by default
sampleStreamValue(a, b, 200, 20); // 16, predict at most 20 ms
const drawnX = b.value + decayStreamCorrection(2, 50, 50); // 15
```

Apply this per axis. Keep corrections out of authoritative physics. Record
purchases and pickups through reliable mutations with idempotency keys.

[Rivals](https://github.com/Complexia/andromedus/blob/main/sdk/examples/stream-rivals.mjs)
and [replays](https://github.com/Complexia/andromedus/blob/main/sdk/examples/stream-replays.mjs)
show 16-byte positions, interpolation, idle throttling and a 96 KB replay.
Save each run to IndexedDB before calling `syncReplay` with the files
starter's workspace functions. Retry with the last checkpoint under the same
account. Keep one uploader per run. The starter accepts private files up to
1 MiB. If the upload succeeds but the storage ID was never saved, a retry
can leave an unreferenced upload. Once checkpointed, a retry reuses the
storage ID and the same mutation ID. Run `node examples/stream-verify.mjs`
from the SDK directory for an offline test.

### Verify a lap on the server

[Run the replay example](examples/lap-replay/README.md) to share a fixed-step
simulation between a browser and a backend function. Each standard hosted attempt gets
[50 ms of CPU and a 5 second response deadline](HOSTED.md#how-long-can-a-hosted-function-run).
Precompute course geometry and bound the number of ticks.

For heavier workloads, [Compute](HOSTED.md#compute) runs pure TypeScript or
WebAssembly with a separate CPU budget. Use `client.compute` for a direct
call, or `client.jobs.start` and `useJob` for a durable calculation.

## Start a local app without an account

With Bun and Node 22.13+ installed, run this in a trusted parent directory.

```sh
bunx andromedus@0.27.0 create taskboard --start
```

Open the printed URL twice. Add a task in one tab, check it off in the other
and reload. Ctrl+C stops Vite and the backend. To restart, run
`cd taskboard && bun run dev`. No login or cloud project is required.

For [coding agents](https://andromedus.dev/docs/agents), append `--json` and
keep the process running. Wait for `ready: true`, then use the returned
`frontend` and `backend` URLs. Read the generated AGENTS.md. The project
includes app.jsx, typed functions and a schema. The starter makes tasks private per user.
Older apps keep their existing access rules after an SDK upgrade. Simulated
users need no sign-in. Anyone who can reach the local server can switch users,
so keep it on loopback and use synthetic data.

Try `bunx andromedus templates` for ten starters. Inside a generated
project, run `bunx andromedus verify` for application tests and a frontend build.
For existing projects, `bunx andromedus init --detect` reports the framework,
database and auth setup. Inspect proposed files with `bunx andromedus add realtime --dry-run`.
See the [agent workflow](https://github.com/Complexia/andromedus/blob/main/docs/agent-workflow.md)
and [access guide](https://github.com/Complexia/andromedus/blob/main/docs/access.md).

Install the optional [skill](https://github.com/Complexia/andromedus/blob/main/skills/andromedus/SKILL.md)
for your chosen client or enable the [MCP tools](https://github.com/Complexia/andromedus/blob/main/sdk/MCP.md) with
`bunx andromedus@0.27.0 mcp --allow-local` in a trusted folder.

```sh
bunx skills add Complexia/andromedus --skill andromedus -a codex claude-code cursor
```

## Launch a private app

From an installed private starter, use `bunx andromedus launch --plan` to
inspect access. When the owner requests publication, run `bunx andromedus launch`.
A compatible signed-in Durango Code CLI can authorize a new project directly.
Otherwise the owner reviews access and enters the CLI code in a browser.
Set `ANDROMEDUS_NO_DURANGO=1` to use browser approval.
The CLI publishes a paired frontend and backend. Local data and secrets stay
local. Run `bunx andromedus verify --production`, then test real login and
isolation with two accounts. For an expiring private test deployment, use
`bunx andromedus preview --private`. See the [launch guide](https://github.com/Complexia/andromedus/blob/main/docs/launch.md)
for managed email and Google, CI grants, recovery and importing selected rows.

To test the standard private tasks starter on an isolated one-hour replica,
request owner approval with `bunx andromedus verify --production --deep`.
Review outstanding checks separately, including actual mail delivery and
custom permissions. The replica uses hosted capacity. For recent execution
summaries and cost estimates run `bunx andromedus diagnostics --production`.
Read [production operations](https://andromedus.dev/docs/operations) before
changing a schema or restoring a retained checkpoint.

## Share a working app

Static previews support up to 512 files, 24 MiB each and 128 MiB total.
For larger public media or server routes, [deploy a Worker with public media](#deploy-a-worker-with-public-media).

```sh
bunx andromedus create taskboard --auth guest
cd taskboard
bun install
bunx andromedus preview --branch demo
```

The demo is a shared, editable board. [Guest sessions](#andromedus-auth) start automatically. In an existing Vite, Next.js static export or prerendered
TanStack Start project, run just the last command. The CLI reserves a URL before building,
stages changed assets, deploys the schema and hosted functions, publishes the static release
and checks the public release ID. Public previews expire after 72 hours unless claimed. Keep the private
`.andromedus/` directory out of source control and backups shared with other users.

### Manage a preview link

For a game export, run `andromedus preview --out dist --branch playtest`.
A requested public playtest needs no further approval or login. Repeat the
same command in the original checkout and branch to update the link without
extending its expiry.

| Public preview allowance | New links per hour | New links per day | Active links |
| --- | ---: | ---: | ---: |
| Signed in, per account | 12 | 36 | 12 |
| Signed out, per network | 3 | 6 | 3 |

The CLI uses a saved Andromedus login first, then checks for a signed-in Durango
Code CLI. Set `ANDROMEDUS_NO_DURANGO=1` to disable Code detection or pass
`--no-dashboard` when publishing to skip both. If your network reaches its
limit, run `andromedus login` once and retry. At the account limit, update an
existing link. Stopping a preview frees an active slot. It still counts toward
the hourly and daily creation limits.

Open [Console → Previews](https://andromedus.dev/console/previews) to see signed-in
previews, check status and expiry or copy a live link. To add an existing public
link after signing in, run `andromedus preview attach playtest` from the original
checkout. Substitute your branch name for `playtest`. Attachment preserves guest
access and expiry and leaves the app unclaimed. Manage Metaloot CLI previews in
the [Metaloot creator dashboard](https://metaloot.app/create?tab=previews).

Eligible public previews keep their access policy on the database hub. After
the first check, the hub can authorize calls locally even after a long pause.
Every request still needs valid credentials. See
[Diagnose preview latency](HOSTED.md#diagnose-preview-latency) to distinguish
a routing lookup from time spent running your function.

**Kill preview** permanently removes the preview and its data. After the service
confirms a public preview was killed or expired, running the same preview command
creates a fresh link. Share the new URL.

Use `--private` for a test with a protected backend. It requires a separate
owner grant. Anyone with the URL can still download the static frontend.
Never put confidential data in a browser export.

To permanently remove the private preview and its data, run
`andromedus preview delete --private` in the checkout that created it.
This uses the permission granted during preview approval and clears the local
preview link after confirmation. It accepts neither a branch nor a deploy token.
For older approvals or missing credentials, use **Kill preview** in
[Console → Previews](https://andromedus.dev/console/previews).
`logout --private` only revokes CLI access.

Unclaimed releases run inside a warning page. Use synthetic data and avoid collecting
sensitive information. The preview permits local scripts and connections to its own
Andromedus API. Native form submissions, third-party requests, popups and service
workers are restricted. Use **Report abuse** or open `/__andromedus/report` on the app
to report the current release. Each report identifies the app, release and category.

The first preview requests your project directory name as its subdomain. Use
`andromedus preview --name mossbell` to choose a name on first creation. If the
name is unavailable, the service tries a short word suffix such as `mossbell-fern`.
Claiming keeps the URL and data and removes the warning. Existing code stays
in its isolated frame. A fresh owner deployment can serve directly.
Restoring an unclaimed release restores its restrictions. If the claim pauses while
closing old sessions, return to the private claim link with the same Durango account
and retry. Active clients must reconnect and obtain fresh signed credentials.

| Goal | Command |
| --- | --- |
| Rebuild and refresh a shared link on save | `andromedus dev --share --branch demo` |
| Inspect a preview or its trace | `andromedus preview status demo` or `andromedus trace <id> --preview demo` |
| Copy table data from an unclaimed preview | `andromedus preview --branch experiment --from demo` |
| Call a public mutation with empty arguments on a fresh project | `andromedus preview --branch sample --seed tasks:seed` |
| Switch to the previous frontend | `andromedus preview rollback demo` |
| Get a private link to keep the app in your account | `andromedus claim --preview demo` |
| Update a claimed app using an owner-issued Server key | `andromedus deploy --app --claimed demo` |
| Delete an unclaimed sandbox and local state | `andromedus preview delete demo` |

Use `--json` for automation. Only share the public app URL. The claim command prints an ownership
capability. Preview credentials are local to this checkout. The CLI refuses preview writes once
claimed. Use `--local-only` on delete to forget local credentials without deleting the remote app.

- Claiming keeps the publishable key and rotates signing and server credentials. Create a
  Server key in the claimed project's API Keys panel and set `ANDROMEDUS_CLAIMED_KEY` in
  your shell or CI secret store. Keep it out of project files and frontend builds. For a
  self-hosted deployment, also set `ANDROMEDUS_CONTROL_URL` and `ANDROMEDUS_CLAIMED_EDGE_URL`
  in the shell to the trusted hosts for this preview.
- Use `andromedus env set KEY VALUE --preview demo` for preview function variables, then redeploy.
  Preview deployment never inherits the primary function env file. A claimed deployment keeps
  the branch env file. An absent env file preserves hosted values. An explicit empty object
  clears them. Do not embed secrets in client source or build artifacts.
- A fork copies up to 100 rows in a single 32 KiB write, preserving IDs. It excludes files, KV,
  secrets and jobs. Forks and seeds require a fresh branch. If initialization fails, inspect
  the branch before deleting and recreating it. Use synthetic data for public previews.
- Backend code, schema and environment activate together. Frontend publication is a separate
  step. Use backward-compatible schema changes and check status after failures. Rolling the
  frontend back preserves backend changes and user data.
- [Andromedus 0.8.0](./HOSTED.md) adds global-hub HTTP handlers, cron, queue consumers,
  workflow steps, grouped query snapshots and provider grants. These require matching
  SDK and runtime builds. The guest has no general network access.
- New starters set `deployApp: true` so `andromedus deploy` includes the frontend.
  Choose `--backend` to skip it or `--app` to include it on older projects. Build only
  trusted projects. The CLI loads backend modules locally.

## Deploy a Worker with public media

For server rendering, webhooks or a large public video on `.durango.run`, use a
Durango Cloud Worker with an Andromedus backend. Keep customer uploads in
private Andromedus storage. Anything under `public/` should be safe to share.

1. Commit `orion.runtime.json` at the app root with `{"runtime":"artifact","type":"worker"}`.
2. Have `bun run build` produce a Worker module at `dist/worker/index.js` and
   static files under `dist/client/`. Use the Cloudflare Vite plugin or emit
   `dist/worker/wrangler.json` alongside the module with this configuration.

   ```json
   {
     "name": "movie-demo",
     "main": "index.js",
     "compatibility_date": "2026-03-01",
     "assets": { "directory": "../client", "binding": "ASSETS" }
   }
   ```

3. Commit `public/demo.mp4` and copy it unchanged to `dist/client/demo.mp4`.
   Use `<video controls preload="metadata" src="/demo.mp4"></video>`.
   Durango moves large public assets to R2 automatically and serves byte ranges
   at the original URL. No upload script, video route or bucket credentials are needed.
4. Store the Andromedus server key in the Durango Cloud vault. Keep it out of
   client code. Deploy the committed app with `durango-code deploy --no-env-sync --json`.
   Check that a GET with `Range: bytes=0-1023` on the returned URL plus
   `/demo.mp4` returns HTTP 206 and the correct `Content-Range`.

The sandbox accepts 2,000 source files and 10 MiB after large public files
are replaced with markers. Prepare large media locally. Keep the emitted path
and bytes unchanged. Automatic delivery supports up to 64 offloaded files and
256 MiB per release within the plan allowance. It requires assets-first routing
without `_headers` or `_redirects`. Use an app's `FILES` binding for custom
access checks. A Dockerfile alone selects a different runtime.

## Zero-Account Quick Start

Build and test a full reactive backend immediately without creating an account:

```bash
# 1. Scaffold andromedus.json + starter backend (andromedus/schema.ts, tasks.ts, _generated/*)
bunx andromedus init --backend

# 2. Start local SQLite dev server with auto codegen, hot reload, and auto .env.local
bunx andromedus dev

# 3. Or provision a free temporary edge sandbox on api.andromedus.dev + claim URL
bunx andromedus dev --cloud
bunx andromedus claim
```

`andromedus dev` automatically detects Next.js (`NEXT_PUBLIC_*`), Vite (`VITE_*`), and Expo (`EXPO_PUBLIC_*`) in `package.json` and updates a managed `# andromedus:start` ... `# andromedus:end` block in `.env.local` without clobbering your existing variables.

## Installation

```bash
bun add andromedus
# or
pnpm add andromedus
```

Optional peer dependencies (only install what your runtime uses):
- React / Web: `react`, `@tanstack/react-query`
- React Native / Expo: `react`, `react-native`, `@react-native-community/netinfo` (optional)

## Entrypoints

| Import | Target |
|---|---|
| `andromedus` | Isomorphic core `AndromedusClient`, `createAndromedusClient`, `createLiveClient`, `applyRowChange`, wire & domain types |
| `andromedus/react` | `AndromedusProvider`, `SignIn`, `UserButton`, `useUser`, `useLiveQuery`, `useLivePaginatedQuery`, `useLiveMutation` (with `OptimisticLocalStore`), `useLiveAction`, `usePresence`, `useLiveEvent`, `useLiveStatus`, `useLiveAuth`, `anyApi` |
| `andromedus/react-native` | `createReactNativeLiveClient`, `createReactNativeAndromedusClient`, `createReactNativeLifecycle` (`AppState` + `NetInfo`) |
| `andromedus/server` | `AndromedusServer`, `createLiveServer` (`fn`, `schema`, `db`, `storage`, `snapshots`, `cdc`, `reactivity`, `workflows`, `queues`, `scheduler`, `state`), `createClientToken` (HS256 JWT), `verifyWebhookSignature`, plus function builders (`query`, `mutation`, `action`, `httpRouter`, `cronJobs`, `defineQueue`, `defineWorkflow`) |
| `andromedus/schema` | `defineSchema`, `defineTable`, SQLite/Postgres SQL compiler, forward migration differ (`diffSchemas`), `validateSchemaCompatibility` |
| `andromedus/values` | Zero-dep runtime validators (`v.string()`, `v.id()`, `v.object()`, etc.) + Standard Schema v1 (Zod, Valibot, ArkType) interoperability |
| `andromedus/functions` | Typed function builders, `anyApi`, `makeFunctionReference`, and `ApiFromModules` types |
| `andromedus/reactivity` | Fine-grained SQL reactivity engine (`ReactivityEngine`), row-diff cache patching (`applyRowDiffToCache`, `isRowDiffPayload`), and subscription topic helpers |
| `andromedus/postgres` | Postgres hosted anywhere (`createPostgresLive`: route committed changes to authorized topics), zero-dep Transactional Outbox (`createPostgresOutboxRelay`, `generatePostgresOutboxSql`) & Logical Replication WAL CDC (`createPostgresWalCdcProcessor`, `decodePgOutputMessage`, `decodeWal2JsonMessage`, `generatePostgresPublicationSql`) |
| `andromedus/dev` | Programmatic local dev server (`startLocalDevServer`, `writeAndromedusEnvFile`) for tests and custom scripts |

## Backend-as-Code

### 1. Define Your Schema (`andromedus/schema.ts`)

```ts
import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  tasks: defineTable({
    title: v.string(),
    done: v.boolean(),
    createdBy: v.optional(v.string()),
    roomId: v.string(),
  }).index("by_room", ["roomId"]),
});
```

### 2. Write Typed Queries, Mutations & Actions (`andromedus/tasks.ts`)

Args accept built-in `v.*` shapes or any **Standard Schema v1** validator (Zod, Valibot, ArkType). Mutations execute transactionally and automatically broadcast `__fn:table:<table>` invalidations on commit:

```ts
import { v } from "andromedus/values";
import { action, mutation, query } from "./_generated/server";
import { api } from "./_generated/api";

export const list = query({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) =>
    ctx.db
      .query("tasks")
      .withIndex("by_room", (q) => q.eq("roomId", roomId))
      .order("desc", "_creationTime")
      .collect(),
});

export const create = mutation({
  args: { title: v.string(), roomId: v.string() },
  handler: async (ctx, { title, roomId }) => {
    const user = ctx.auth.getUser();
    return ctx.db.insert("tasks", {
      title,
      done: false,
      roomId,
      ...(user ? { createdBy: user.id } : {}),
    });
  },
});

export const notifyRoom = action({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) => {
    const tasks = await ctx.runQuery(api.tasks.list, { roomId });
    await ctx.live.publish(`room:${roomId}`, { event: "summary", payload: { count: tasks.length } });
    return { count: tasks.length };
  },
});
```

### 3. React + TanStack Query (Auto-Reactive, Zero Manual Topics)

```tsx
import {
  AndromedusProvider,
  useLiveAction,
  useLiveMutation,
  useLiveQuery,
  usePresence,
} from "andromedus/react";
import { api } from "../andromedus/_generated/api";

export function Providers({ children, getToken }: { children: React.ReactNode; getToken?: () => Promise<string> }) {
  return (
    <AndromedusProvider
      url={process.env.NEXT_PUBLIC_ANDROMEDUS_URL!}
      project={process.env.NEXT_PUBLIC_ANDROMEDUS_PROJECT!}
      publishableKey={process.env.NEXT_PUBLIC_ANDROMEDUS_PUBLISHABLE_KEY}
      getToken={getToken}
    >
      {children}
    </AndromedusProvider>
  );
}

export function TaskBoard({ roomId }: { roomId: string }) {
  // Automatically tracks read tables (`tasks`) and updates live on any mutation
  const { data: tasks = [], liveStatus } = useLiveQuery(api.tasks.list, { roomId });
  const createTask = useLiveMutation(api.tasks.create);
  const notifyRoom = useLiveAction(api.tasks.notifyRoom);
  const { peers } = usePresence(`room:${roomId}`, { viewing: true });

  return (
    <div>
      <button onClick={() => createTask({ roomId, title: "Ship Phase 2" })}>Add Task</button>
      <button onClick={() => notifyRoom({ roomId })}>Notify ({peers.length} online · {liveStatus})</button>
      <ul>{tasks.map((t) => <li key={t._id}>{t.title}</li>)}</ul>
    </div>
  );
}
```

Manual topic mode (`useLiveQuery({ queryKey, queryFn, topic, onEvent })`) remains 100% supported for bring-your-own-database apps with zero-DB-read direct delta patching.

## Use Andromedus with any Postgres, hosted anywhere

Your app can run on Vercel, Railway, Fly, a container or a laptop, and keep its
data in its own Postgres. Your backend keeps running SQL through its own pool
and driver (Drizzle, Prisma, `pg`, `postgres.js`, Bun SQL). Andromedus delivers
committed changes to the clients allowed to see them. The Andromedus host never
connects to your database, so a private database stays private.

For optional admin access, `createPostgresBrowser` in `andromedus/postgres`
serves an allowlisted schema and read-only records from your own application.
The console can receive data you explicitly expose. The credentials stay in
your backend. See the [Postgres browser guide](https://github.com/Complexia/andromedus/blob/main/docs/postgres-browser.md).

### 1. Choose a database

- **Bring your own Postgres.** Self-hosted, Neon, Supabase, RDS, Cloud SQL, or a
  database on your platform's private network. You keep ownership of backups,
  migrations, placement and cost.
- **Use managed Postgres.** Create a database for the project from the
  Andromedus console. You get ordinary Postgres connection strings: a pooled one
  for application queries and a direct one for migrations, `pg_dump` and the
  relay. Put them in your host's environment as `DATABASE_URL` (and
  `DATABASE_URL_UNPOOLED`). Export with standard Postgres tools at any time.

Either way the steps below are the same.

### 2. Capture changes

Install the transactional outbox for the tables that should be live. Triggers
record each change inside the writing transaction, so rolled-back writes never
appear and writes from any SQL client (migrations, workers, other services) are
captured. Rerunning setup is safe.

```bash
andromedus postgres setup --tables todos,lists            # print the SQL to review
andromedus postgres setup --tables todos,lists --apply    # apply it in one transaction
```

Setup uses your project's `pg` package under Node, or Bun's SQL client under Bun.
The triggers copy whole rows into `_andromedus_outbox`. Strip private columns in
your routes (below) before anything leaves your backend.

### 3. Route changes to topics

```ts
// lib/live.ts
import { createLiveServer } from "andromedus/server";
import { createPostgresLive, type PostgresLiveRoutes } from "andromedus/postgres";

export const live = createLiveServer({
  url: process.env.ANDROMEDUS_URL!,
  project: process.env.ANDROMEDUS_PROJECT!,
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!,
});

export const routes = {
  todos: {
    // Updates carry before and after, so a todo moved between lists reaches both.
    topics: (c) => [c.before?.list_id, c.after?.list_id].filter(Boolean).map((id) => `todos:list:${id}`),
    // Applied to topic payloads and to hosted ingestion.
    row: ({ internal_notes, ...row }) => row,
  },
} satisfies PostgresLiveRoutes;

export const pg = createPostgresLive({ live, routes, db: pool /* optional, for relay() */ });
```

Subscribers receive `row.change` events shaped as
`{ table, op, id, row, commitSeq?, ts }`, where `row` is `null` for deletes. Pass
`includeBefore: true` to add `before`. Changes for tables without a route are
still forwarded to `live.cdc` unless you pass `ingest: false`.

### 4. Deliver after commit

Pick the delivery that fits your host. Events are delivered at least once, so
apply them idempotently (`applyRowChange` does).

**Durable relay (any SQL writer).** Run a small long-lived service next to your
app, for example on Railway or Fly, with a restart policy. It uses LISTEN/NOTIFY
when `pg` is installed and polls otherwise. Use the direct connection string:
poolers in transaction mode do not deliver notifications.

```bash
DATABASE_URL=$DATABASE_URL_UNPOOLED andromedus postgres relay --routes ./routes.mjs
```

The routes file exports `{ routes }` (or the routes object itself). Under Node use
`.mjs` or `.js`; Bun also loads `.ts`. Undelivered changes stay in the outbox
across restarts. The relay reconnects on connection loss with exponential backoff
from 250 ms to 30 seconds. It restores LISTEN with pg and polls with Bun SQL.
Published outbox rows are pruned after a day (`--prune-after <ms>`).
A connected relay keeps a serverless database awake.

**Serverless (Vercel and similar).** Push right after `COMMIT`. This is best effort:
a crash between the commit and the push loses that update, and other SQL writers
are not covered. Add `await pg.relay().flushOnce()` after the commit, or on a cron,
to drain the outbox from serverless functions instead.

```ts
// app/api/todos/route.ts (Next.js on Vercel)
import { Pool } from "pg";
import { pg } from "@/lib/live";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });

export async function POST(req: Request) {
  const user = await requireUser(req); // your auth
  const { listId, title } = await req.json();
  await assertCanEdit(user, listId);

  const client = await pool.connect();
  let row;
  try {
    await client.query("BEGIN");
    ({ rows: [row] } = await client.query(
      "INSERT INTO todos (list_id, title) VALUES ($1, $2) RETURNING *",
      [listId, title],
    ));
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }

  // After COMMIT, never inside the transaction.
  await pg.publish({ table: "todos", op: "insert", row }).catch(console.error);
  return Response.json(row);
}
```

### 5. Authorize clients

Topics are public unless the runtime restricts them:

- `user:<id>` and `user:<id>:*` reach only that signed-in user.
- Topics under a **scoped topic prefix** (for example `todos:`) reach only signed-in
  users whose token grants them through a `topics` (exact) or `topicPrefixes`
  (prefix) claim. Hosted projects set these under **Postgres → Private topics** in
  the console; self-hosted projects set `authConfig.scopedTopicPrefixes`.
- `private:*` reaches any signed-in user.

Add `todos:` as a scoped prefix, then mint short-lived tokens in your backend for
exactly the topics a user may read. `live.tokens.create` asks Andromedus to sign
the token, so your backend needs only its server key (the project's auth mode must
be HS256 or Mixed):

```ts
// app/api/live-token/route.ts
import { live } from "@/lib/live";

export async function GET(req: Request) {
  const user = await requireUser(req);
  const lists = await listIdsFor(user.id);
  const { token, expiresAt } = await live.tokens.create({
    user: { id: user.id },
    topics: lists.map((id) => `todos:list:${id}`),
    expiresInSeconds: 15 * 60,
  });
  return Response.json({ token, expiresAt });
}
```

For room membership verified by your server, pass `claims: { room, app: { team } }`
to `live.tokens.create`. Read the signed values from `ctx.auth.requireUser().claims`.
Room names can contain up to 128 characters. The optional `app` object is
limited to 1,024 JSON bytes. Keep sensitive data out of tokens. These values
do not grant topics or documents. Use the dedicated grant fields for those.
Scoped credentials cannot issue application claims. Upgrade the runtime
and SDK together and require the expected claims in your backend.

Self-hosted runtimes can also sign locally with `createClientToken({ secret, user,
claims: { topics } })` using the project's signing secret.

### 6. Subscribe from the client

```tsx
import { applyRowChange } from "andromedus";
import { AndromedusProvider, useLiveQuery } from "andromedus/react";

const getToken = () => fetch("/api/live-token").then((r) => r.json()).then((r) => r.token);

<AndromedusProvider
  url={process.env.NEXT_PUBLIC_ANDROMEDUS_URL!}
  project={process.env.NEXT_PUBLIC_ANDROMEDUS_PROJECT!}
  publishableKey={process.env.NEXT_PUBLIC_ANDROMEDUS_PUBLISHABLE_KEY}
  getToken={getToken}
>
  <TodoList listId="inbox" />
</AndromedusProvider>;

function TodoList({ listId }: { listId: string }) {
  const { data: todos = [] } = useLiveQuery({
    queryKey: ["todos", listId],
    queryFn: () => fetch(`/api/todos?list=${listId}`).then((r) => r.json()),
    topic: `todos:list:${listId}`,
    // Patch the cache in place; returning undefined refetches from your API instead.
    onEvent: (prev, event) =>
      applyRowChange(prev, event.payload, { table: "todos", belongs: (t) => t.list_id === listId }),
  });
  return <ul>{todos.map((t) => <li key={t.id}>{t.title}</li>)}</ul>;
}
```

Reads always come from your API and database. After a reconnect the client
resumes each topic where it left off; when the server reports a gap, the query
refetches from your API.

## Fine-Grained SQL Reactivity, Row-Diff Deltas & Postgres CDC

### Automatic Fine-Grained Read-Set Reactivity & Row-Diff Patching

- **Exact read-set subscriptions (`__fn:sub:<id>`):** Every `query` automatically records its read-set (`ctx.db.get` row IDs, `.withIndex(...)` ranges, `.where(...)`, `.filter(...)`) so writes to Room A never wake Room B.
- **Zero-DB-read `row.diff` deltas:** Indexed queries (`get`, `collect`, `take`, `paginate`) automatically stream compact `row.diff` deltas (`upsert` / `remove` / `set`) that `useLiveQuery` patches in-place into TanStack Query with **zero extra HTTP refetches and zero DB re-reads per viewer**. Joins, aggregations, raw SQL (`ctx.db.sql`), and `take(N)` window shrinks fall back transparently to targeted predicate-matched invalidation.
- **Atomic DO-SQLite change log:** Edge-native DO-SQLite writes row mutations and `_live_change_log` entries inside the same SQLite transaction (zero dual-write).
- Import `"andromedus/reactivity"` (`ReactivityEngine`, `applyRowDiffToCache`, `isRowDiffPayload`) directly when building custom engines or cache adapters.

### Postgres Mode — Transactional Outbox & Logical Replication WAL CDC (`andromedus/postgres`)

Connect any existing Postgres database (`pg`, `postgres.js`, Drizzle, `Bun.sql`, Neon, Hyperdrive) to Andromedus fine-grained reactivity and `row.diff` delta push:

```bash
# Generate Postgres SQL for outbox triggers, WAL logical replication publication, or full setup
bunx andromedus cdc sql --outbox
bunx andromedus cdc sql --wal
bunx andromedus cdc sql --full --out ./andromedus-cdc.sql

# Inspect live CDC cursors & reactivity engine stats
bunx andromedus cdc status
```

```ts
import { createLiveServer } from "andromedus/server";
import {
  createPostgresOutboxRelay,
  createPostgresWalCdcProcessor,
  decodePgOutputMessage,
  decodeWal2JsonMessage,
  generatePostgresPublicationSql,
} from "andromedus/postgres";

const live = createLiveServer({
  url: process.env.ANDROMEDUS_URL!,
  project: process.env.ANDROMEDUS_PROJECT!,
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!,
});

// Option 1: Transactional Outbox Relay (FOR UPDATE SKIP LOCKED + pg_notify + idempotent live.cdc.ingest)
const relay = createPostgresOutboxRelay({
  db, // any Postgres driver (pg, postgres.js, Drizzle, Bun.sql, Hyperdrive)
  target: live.cdc,
  useTransaction: true,
});
relay.start();

// Option 2: Pure TypeScript Logical Replication WAL CDC (external writers: Rust workers, DBOS, migrations)
const publicationSql = generatePostgresPublicationSql(["tasks"]);
const wal = createPostgresWalCdcProcessor({ target: live.cdc, tables: ["tasks"] });
// Feed binary pgoutput or wal2json frames: wal.processPgOutput(bytes) / wal.processWal2Json(payload)
// Or decode standalone via decodePgOutputMessage / decodeWal2JsonMessage

// Server SDK CDC & reactivity inspection
const cdcStatus = await live.cdc.status();
const reactivityStats = await live.reactivity.stats();
```

## Phase 4 Ecosystem Primitives

- **Optimistic Updates (`useLiveMutation` + `OptimisticLocalStore`):** Pass `{ optimisticUpdate: (localStore, args) => ... }` or chain `.withOptimisticUpdate(...)` on any mutation handle. `localStore` provides `getQuery`, `setQuery`, `getAllQueries`, and `updatePaginatedQuery` with automatic rollback on error and clean server reconciliation on success.
- **Reactive Cursor Pagination (`useLivePaginatedQuery`):** `useLivePaginatedQuery(api.messages.listPaginated, args | "skip", { initialNumItems })` returns `{ results, pages, status, loadMore, isLoading, error, liveStatus }` with stable cursor boundaries and zero-refetch in-place `row.diff` patching across loaded pages (no duplicates or scroll jumps).
- **Unified Full-Text & Vector Search:** Declare `.searchIndex(...)` (SQLite FTS5 + sync triggers / Postgres GIN `tsvector`) and `.vectorIndex(...)` (`cosine` / `dot` / `euclidean` + Postgres `pgvector` HNSW) in `schema.ts`. Query via `ctx.db.query("docs").withSearchIndex("by_body", (q) => q.search("body", "...").eq(...))` and `ctx.db.vectorSearch("docs", "by_embedding", { vector, limit, filter, metric, minScore })`, or directly via `live.db.search` & `live.db.vectorSearch`.
- **Built-In File Storage (`ctx.storage` & `live.storage`):** R2-first in production (with local `.andromedus/blobs/` and DO-SQLite fallback), HMAC-signed upload/download URLs, resumable multipart uploads (`createMultipartUpload`, `uploadPart`, `completeMultipartUpload`, `abortMultipartUpload`), SHA-256 metadata, per-file access modes (`"signed" | "public" | "private"`), and tier storage quotas (`maxStorageBytes`).
- **Heavy-Compute Durable Workflow Bridge:** Call `step.dispatchExternal(name, { url, payload, timeoutMs })` inside `defineWorkflow` (or `live.workflows.dispatchExternal` / `completeCallback` via Server SDK) to suspend durably on DO Alarms while external sandboxes/containers execute `ffmpeg`, Rust compute, or long AI jobs and resume on HMAC-signed callback.
- **Schema Compatibility Fencing & Point-in-Time Snapshots:** Classify migrations with `validateSchemaCompatibility` (`"safe" | "requires_backfill" | "breaking"`), fence upgrades with `expectedVersion` (`409 conflict`) and `allowBreaking` on `schema push` / `deploy`, inspect immutable `schema history`, and capture/restore state via `live.snapshots.{create,list,restore}`.

```tsx
// Optimistic update + reactive cursor pagination
const { results, status, loadMore } = useLivePaginatedQuery(
  api.messages.listPaginated,
  { roomId },
  { initialNumItems: 25 },
);
const sendMessage = useLiveMutation(api.messages.send, {
  optimisticUpdate: (localStore, args) => {
    localStore.updatePaginatedQuery(api.messages.listPaginated, { roomId: args.roomId }, (pages) =>
      pages.map((p, i) => (i === 0 ? { ...p, items: [{ _id: "tmp", ...args }, ...p.items] } : p)),
    );
  },
});
```

## CLI Reference

The `andromedus` CLI auto-loads `.env.local` (then `.env`) from the working directory (`CLI flags > process.env > .env.local > .env > andromedus.json`):

```bash
# Quickstart & dev server
bunx andromedus init [--backend] [--dir <dir>] [--project <slug>] [--force]
bunx andromedus dev [--port 8787] [--dir <dir>] [--once] [--no-watch] [--preview <branch>] [--reset] [--json]
bunx andromedus dev --cloud [--new] [--name "My App"] [--json]
bunx andromedus claim [token] [--json]

# Backend-as-code workflow
bunx andromedus codegen [--dir <dir>] [--check] [--json]
bunx andromedus fn list [--dir <dir>] [--json]
bunx andromedus fn run <path> [json-args] [--kind query|mutation|action] [--json]
bunx andromedus schema diff [--dir <dir>] [--dialect sqlite|postgres] [--json]
bunx andromedus schema check [--dir <dir>] [--json]
bunx andromedus schema push [--dir <dir>] [--expected-version <n>] [--allow-breaking] [--json]
bunx andromedus schema status [--json]
bunx andromedus schema history [--limit <n>] [--json]
bunx andromedus logs [--limit 50] [--kind mutation] [--path tasks:create] [--errors] [--json]
bunx andromedus env list [--preview <branch>] [--reveal] [--json]
bunx andromedus env get <KEY> [--preview <branch>] [--json]
bunx andromedus env set <KEY> <VALUE> | <KEY=VALUE> [--preview <branch>] [--json]
bunx andromedus env unset <KEY> [--preview <branch>] [--json]
bunx andromedus export [--out snapshot.json] [--preview <branch>] [--json]
bunx andromedus login [--device]
bunx andromedus preview [--public] [--branch <branch>] [--out <dir>] [--no-dashboard] [--json]
bunx andromedus preview status|attach|rollback [branch] [--json]
bunx andromedus preview --private [--ttl-hours 1..168] [--device] [--json]
bunx andromedus preview create [branch] [--cloud] [--json]
bunx andromedus preview list [--json]
bunx andromedus preview delete <branch> [--json]
bunx andromedus preview delete --private [--json]
bunx andromedus deploy [--dir <dir>] [--preview <branch>] [--dry-run] [--expected-version <n>] [--allow-breaking] [--json]

# Postgres hosted anywhere
bunx andromedus postgres setup [--tables <t1,t2>] [--schema <s>] [--id-column <col>] [--out <file>] [--apply] [--env DATABASE_URL] [--json]
bunx andromedus postgres relay [--routes <file>] [--interval <ms>] [--batch-size <n>] [--prune-after <ms>] [--no-ingest] [--env DATABASE_URL]

# Postgres CDC & fine-grained reactivity
bunx andromedus cdc sql [--outbox|--wal|--full] [--dir <dir>] [--tables <t1,t2>] [--out <file>]
bunx andromedus cdc status [--shard <key>] [--json]

# Snapshots & file storage
bunx andromedus snapshot create [label] [--json]
bunx andromedus snapshot list [--limit <n>] [--json]
bunx andromedus snapshot restore <snapshotId> [--json]
bunx andromedus storage list [--limit <n>] [--prefix <p>] [--json]
# Above 48 MiB the CLI automatically uploads equal-sized parts and a final remainder.
# Downloads use the local basename (metadata.filename), visible to anyone with file access.
bunx andromedus storage upload <filePath> [--content-type <ct>] [--access signed|public|private] [--json]
bunx andromedus storage url <storageId> [--expires <seconds>] [--json]
bunx andromedus storage delete <storageId> [--json]

# Runtime primitives & ops
bunx andromedus status
bunx andromedus health
bunx andromedus console
bunx andromedus token mint --user usr_123 --name "Ada"
bunx andromedus publish tasks:org_123 --event task.updated --payload '{"id":"tsk_1"}'
bunx andromedus state get counter:visits
bunx andromedus state set counter:visits 1 --ttl-ms 60000
bunx andromedus state incr counter:visits 5
bunx andromedus state delete counter:visits
bunx andromedus queues send emails --payload '{"to":"ada@example.com"}'
bunx andromedus queues dlq emails
```

## Expo / React Native & Server SDK

```ts
// Expo / React Native
import { AppState } from "react-native";
import NetInfo from "@react-native-community/netinfo";
import { createReactNativeLiveClient } from "andromedus/react-native";

export const liveClient = createReactNativeLiveClient({
  url: process.env.EXPO_PUBLIC_ANDROMEDUS_URL!,
  project: process.env.EXPO_PUBLIC_ANDROMEDUS_PROJECT!,
  publishableKey: process.env.EXPO_PUBLIC_ANDROMEDUS_PUBLISHABLE_KEY,
  appState: AppState,
  netInfo: NetInfo,
  getToken: () => authStore.getToken(),
});
```

```ts
// Server SDK (Node, Bun, Edge Workers, Next.js Route Handlers)
import { createClientToken, createLiveServer, verifyWebhookSignature } from "andromedus/server";

const live = createLiveServer({
  url: process.env.ANDROMEDUS_URL!,
  project: process.env.ANDROMEDUS_PROJECT!,
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!,
});

await live.fn.mutation("tasks:create", { roomId: "alpha", title: "Created from server" });
await live.publish("tasks:org_123", { event: "task.created", payload: { id: "t_1" } }, { shardKey: "org_123" });
await live.state.set("lock:job_1", { owner: "w1" }, { expectedVersion: 0, ttlMs: 30_000 });

const token = await createClientToken({
  secret: process.env.ANDROMEDUS_JWT_SECRET!,
  user: { id: "u_1", email: "ada@example.com", name: "Ada" },
});
const isValid = await verifyWebhookSignature({
  secret: process.env.ANDROMEDUS_JWT_SECRET!,
  headers: req.headers,
  rawBody,
});
```

## License

MIT

### Static frontend builds

From an app with installed dependencies, run `bunx andromedus preview`. The CLI invokes the
local framework executable and publishes only the static output. Run `andromedus preview --no-spa`
for sites where unknown page URLs should return 404.

| Framework | Configuration | Published directory |
| --- | --- | --- |
| Vite | A root `index.html` and a client build. Uses `--mode andromedus`. | `dist` |
| Next.js | Set `output: "export"` in `next.config.*`. Next 16+ uses `--webpack` for this build. | `out` |
| TanStack Start | Set `prerender: { enabled: true }` in `tanstackStart(...)` and prerender the root page. | `dist/client` or `.output/public` |

These builds require a generated `index.html`. SSR, dynamic API routes, server functions in the
frontend framework, and on-demand image optimization require a separate server. Use the hosted
Andromedus API for dynamic data. For custom build commands or monorepos with dependencies outside
the app, use `andromedus preview --out <built-directory>` after building with the correct public
backend settings. Prebuilt files are published as supplied.

The CLI builds trusted local project code in a temporary source copy with linked dependencies.
It excludes dotfiles (including local credentials and `.env*`), stale build directories, and local
deployment state. It passes public `ANDROMEDUS_URL`, `ANDROMEDUS_PROJECT`, and
`ANDROMEDUS_PUBLISHABLE_KEY` values with framework prefixes such as `VITE_` or `NEXT_PUBLIC_`.
Build scripts run with your user permissions. Review the output before sharing a project.

## Andromedus Auth

Andromedus Auth gives each app its own users. A developer signs in to the console with Durango.
People using the app can join as guests or sign in with an email address, social account or
passkey. They can use your app without a Durango account. The same email address in two
projects has two independent user IDs.

### Choose a starter

| Command | Visitor experience |
| --- | --- |
| `bunx andromedus create taskboard` | Private per user in 0.12+. Simulated users locally, account sign-in required when hosted. |
| `bunx andromedus create taskboard --auth guest` | Shared demo with automatic guest sessions. |
| `bunx andromedus create taskboard --auth managed` | Private by default in 0.12+. Claim and publish before testing account sign-in. |
| `bunx andromedus create taskboard --auth none` | Public board with no managed session or account UI. |

The --auth flag requires CLI 0.7+. Before 0.12, managed sign-in alone generates a shared board. The starter stores the selection in `andromedus.json`.
The CLI applies it when provisioning a new project. Configure existing projects in **Authentication**.
Changing the local file does not update a deployed app or its project settings.

An unclaimed public preview runs in an isolated frame with guest access only. Claiming rotates the project credentials.
Publish a fresh owner build with `andromedus deploy --app --claimed demo` to enable registered sign-in
on a hosted app. The local SQLite emulator runs the starter offline without managed auth.
Use `andromedus dev --cloud` with the Vite frontend at `http://localhost:5173` for a cloud guest sandbox.

### Set up a project

1. In **Authentication**, choose your sign-in methods. Select HS256 or Mixed and leave the
   custom issuer and audience blank. Enable email codes, email and password, or a social
   provider if new visitors should be able to create registered accounts.
2. To offer managed Durango, Google, GitHub, Apple or Microsoft sign-in, switch on an available provider
   and save. Visitors confirm the app and site address in an Andromedus Auth window before
   continuing. No developer credentials are needed. GitHub requires a verified primary email.
   Apple supports private relay addresses. Microsoft and Google accounts outside Gmail or
   Google Workspace require a first-use mailbox check, even when standalone email sign-in is off.
3. Hosted apps use their own origin. For an external frontend, add its exact HTTPS origin to
   **Allowed CORS Origins**. Local development can use an explicit loopback origin including its port.
   A wildcard for realtime traffic never enables sign-in. Allow connections without an identity
   only if the backend supports public access.
4. In **Users**, search by email, name or ID, inspect sessions and first and last activity, revoke
   sessions, disable access, re-enable a user or delete an account. The directory counts managed
   identities. The live activity section also includes connections authenticated by other providers.

For your own Google consent branding, or when the managed client is unavailable, choose
**Use your own Google client**. Create a web OAuth client in Google Cloud, register the exact
redirect URI shown in **Authentication** (`https://andromedus.dev/api/live/app-auth/<slug>/callback/google`),
then enter the client ID and secret in the console and save. Keep the secret out of frontend code
and build variables. Replacing the client or switching to Andromedus signs Google users out.
Their app accounts remain.

### Single sign-on for embedded apps

For example, a signed-in player can open a puzzle on a game portal without
entering credentials again. The portal and puzzle each use their own managed
Andromedus project. The puzzle gets a short-lived session for its own backend.

1. Add each site's exact HTTPS origin to its own project's allowed origins.
   Use a dedicated origin for each embedded app. Keep third-party code off
   the parent origin. Use `authOrigin: "https://andromedus.dev"` on both
   clients so the browser can send the partitioned session cookie.
2. In the embedded project's **Authentication → Trusted apps**, add the
   parent project slug, parent site origin and embedded app origin. Check
   the pinned project ID, then choose **Save auth & CORS**. Enable a
   registered sign-in method and use open signup or no membership policy.
3. In the signed-in parent, register the frame for the project and origin
   you approved. Mount it before assigning the app URL.

```ts
// auth is the parent's signed-in createAppAuth client.
const frame = document.createElement("iframe");
frame.title = "Puzzle";
document.body.append(frame);
const origin = "https://puzzle.example.com";
const disconnect = auth.connectFrame(frame, { project: "puzzle", origin });
frame.src = origin;

// Run when closing the app, disconnecting or switching players.
function closePuzzle() {
  disconnect();
  frame.remove();
}
```

The same `connectFrame` helper is available on React's `useUser()`. Always
check the player's permission to launch before mounting a frame. Bind the
project and origin from your trusted app catalog. Never copy them from an
incoming message. Remove the iframe on logout, even if the listener has
already stopped. The current session can last up to five minutes.

The embedded SDK automatically requests a single-use code from its immediate
parent on launch and refresh. No session token crosses the frame boundary.
An eligible personal account uses the same app user ID across hosts when
the same address is verified. The SSO session has `user.provider === "sso"`.
It contains no email, profile picture, display name or organization roles.
Keep the app's own sign-in screen available for standalone visits, blocked
cookies, unavailable parents and accounts requiring extra verification.
Use a current SDK in both builds.

Signing out of the embedded app pauses automatic sign-in in that browser
partition. Use **Continue with host account** or `auth.signInWithParent()`
to resume. To stop new exchanges and refreshes, revoke trust in the
embedded project's settings and save.

### Account access and email

- **Email codes** distinguish registration from login. Codes expire in five minutes and allow
  five attempts. A password requires 12–128 characters. Password signup and recovery both
  require an email code. Recovery ends the account’s other sessions.
- **Magic links** work only for an active, verified account. A link expires in ten minutes and
  works once in the same browser and origin. Mount the provider at the root of your site.
  The confirmation returns there and the SDK clears the sign-in fragment before exchanging it.
- **Passkeys** are registered from a recent sign-in via **Security** in `<UserButton />`.
  Registration and login require a browser that supports WebAuthn, a secure site and user
  verification. A passkey for a development site won’t work on your production origin.
- **Two-step verification** lets a user add an authenticator and save ten single-use recovery
  codes. A second factor then applies to every sign-in, including recovery and social providers.
  Turning off new enrollments preserves protection for people who already enrolled.

The console supports a sign-in logo, an accent colour and three fixed email layouts. A shared
FutureMail sender is available by default. Pro and Scale projects can connect a verified
FutureMail domain. Create a mailbox, disable link tracking and use a send-only API key restricted
to that exact mailbox and domain. Save the address and key under **Email sender**. Keep it out
of frontend code. Removing the sender or moving to Free restores the platform sender.

Every email request opens a Cloudflare Turnstile check. Call these methods from a user gesture.
Address, network, project and platform limits also apply. An accepted request deliberately does
not disclose whether an address is registered or whether mail was sent.

### React

Use the project's **publishable** key. The provider restores the browser session and refreshes the
short-lived access token for HTTP and WebSockets. Put query hooks under a TanStack `QueryClientProvider`.

```tsx
import { AndromedusProvider, SignIn, UserButton, useUser } from "andromedus/react";

export function App({ project, publishableKey }: { project: string; publishableKey: string }) {
  return (
    <AndromedusProvider url="https://api.andromedus.dev" project={project}
      publishableKey={publishableKey} auth="managed">
      <Account />
    </AndromedusProvider>
  );
}

function Account() {
  const { user, isLoading } = useUser();
  if (isLoading) return <p>Checking session…</p>;
  if (!user) return <SignIn />;
  return (
    <main>
      <UserButton />
      {user.isAnonymous && <SignIn title="Sign in to your account" />}
      <p>Welcome, {user.name || user.email || "guest"}</p>
    </main>
  );
}
```

Use `auth="guest"` to start a guest session automatically when there is no existing session.
In managed mode, the form offers the methods enabled for the current origin. A guest-only app
starts a guest session automatically in either mode. The built-in form handles each step. For a
custom UI, inspect `methods`, `isSignedIn` and `error` from `useUser()`, and handle `signOut()`,
`retry()` and `cancelSignIn()`. Start popup flows directly from a click handler.

| Flow | Methods on `useUser()` |
| --- | --- |
| Guest | `signInAsGuest()` |
| Social | `signInWithSocial("github")` or `signInWithGoogle()`, `signInWithGitHub()`, `signInWithApple()`, `signInWithMicrosoft()` |
| Social mailbox check | When `verificationEmail` is set, offer `sendCode(verificationEmail, "social")` and then `verifyCode(verificationEmail, code, "social")` |
| Email | `sendCode(email, purpose)` then `verifyCode(email, code, purpose)` with `"signup"` or `"email"` |
| Magic link | `sendMagicLink(email)` |
| Password | `signInWithPassword(email)` opens the password window. For registration or recovery, use `sendCode(email, purpose)` then `signInWithPassword(email, purpose, code)` with `"password-signup"` or `"reset"` |
| Passkey | `signInWithPasskey()`, `addPasskey()` and `removePasskey(id)` |
| Second factor | When `requiresMfa` is true, call `verifyMfa(code)` with an authenticator or recovery code |
| Security settings | `getSecurity()`, `startMfa()`, `enrollMfa(ticket, code)` and `disableMfa(code)` |

For a browser app without React, import `createAppAuth` from `andromedus`. Call
`const auth = createAppAuth({ project, publishableKey, mode: "managed" })`, start with
`const disconnect = auth.connect()`, and observe `auth.getSnapshot()` with `auth.subscribe(listener)`.
The same sign-in methods are available on the client. Use `getToken: auth.getToken` on your realtime
client and close or replace that client when the user ID changes. Call the subscription cleanup
function and `disconnect()` on teardown.

### Authorize requests in functions

The explicit public starter board is intentionally shared. Anyone with access to the board can edit every task.
For private data, derive the owner from the server-verified identity in each function.

```ts
import { query } from "./_generated/server";

export const mine = query({
  args: {},
  handler: async (ctx) => {
    const user = ctx.auth.getUser();
    if (!user || user.isAnonymous !== false) throw new Error("Sign in to see your tasks.");
    return ctx.db.query("tasks").where({ createdBy: user.id }).collect();
  },
});
```

For writes, set `createdBy` from `user.id` and check ownership before updating or deleting a row.
A managed guest has a stable ID for that browser session and `isAnonymous: true`.
A registered account has `isAnonymous: false` and a verified email. `provider` identifies
`guest`, `email`, `magic`, `password`, `passkey`, `google`, `github`, `apple` or `microsoft`.
These fields are optional for external tokens.
Signing in from a guest session opens a separate registered identity. Guest-owned app rows
are never transferred automatically. The same verified email and Google sign-in within a project
can resolve to the same registered account.

### Session behavior

The SDK keeps the access token in memory. It lasts at most five minutes. The browser holds an
HTTP-only refresh cookie scoped to the project and origin. Sessions roll for 30 days with activity.
Hosted apps use first-party cookies. An external site needs browser support for cross-site
partitioned cookies to retain a session. Clearing cookies or signing out loses a guest's identity.
A guest can start a new session, so require registered accounts for actions that need durable access controls.

Revoking sessions, disabling an account or turning off a provider prevents session refresh.
Previously issued access tokens can still work for up to five minutes. Re-enabling access requires
a fresh sign-in. Deleting an account leaves application records in place. Use the app's own
data retention policy to handle those records.

## Continue with Durango

Enable Durango in managed app sign-in settings to offer it alongside other
providers. Use `signInWithSocial("durango")` when the project advertises
`methods.durango`. The app retains its own user IDs. Confirm mailbox access
when prompted to link an existing account.

## Legacy Durango sign-in

Existing projects configured for Sign in with Durango can keep using `DurangoSignInButton`.
Its user IDs are separate from managed app accounts. Use this flow only for an existing integration.

Claim the project and publish an owner deployment first. App sign-in is unavailable
inside the anonymous preview frame. Mount the button on the app's authorized hosted origin. Keep it mounted while
the user is signed in and pass the session token to the provider. Place the app
under a TanStack QueryClientProvider if it uses the query hooks.

```tsx
import { useState, type ReactNode } from "react";
import { AndromedusProvider, DurangoSignInButton, type DurangoSession } from "andromedus/react";

export function HostedApp({ project, publishableKey, children }: { project: string, publishableKey: string, children: ReactNode }) {
  const [session, setSession] = useState<DurangoSession | null>(null);
  return (
    <AndromedusProvider url="https://api.andromedus.dev" project={project}
      publishableKey={publishableKey} token={session?.token ?? null}>
      <DurangoSignInButton project={project} onSession={setSession} />
      {session && children}
    </AndromedusProvider>
  );
}
```

Key the whole component by project when switching apps. The button reports
`null` on sign-out, expiry, project change or unmount. For custom UI call
`signInWithDurango(project, signal)` from a click handler and clear the
session when its millisecond `expiresAt` deadline passes. Keep credentials in memory.

## Faster local development

The watched CLI reuses up to 128 small transpiled modules. It still resolves
imports afresh on every edit. After 50 reloads the CLI restarts its child
on the same port to release the ESM cache. Disk state is retained and sockets
reconnect. In-memory and embedded servers manage their own lifetime.
During `dev --share`, frontend edits can reuse the last deployed backend if
the remote version, function tree, bundle inputs and configuration still match.
Restart the watcher after changing dependencies or environment files.

## Live documents

A JSON object that every connected client shares. It updates as people edit
it, saves itself and keeps working offline. Useful for game saves, shared
worlds and collaborative screens, where a function call per change would be
slow and expensive.

```ts
const save = client.doc<{ coins: number }>(`user/${userId}`, { persist: true });
await save.ready;
save.change(d => { d.coins = 10; });
save.subscribe(() => render(save.data));
```

React apps can use `useLiveDoc(id)`. A signed-in user owns `user/<their id>`.
Grant other documents with `docs`, `docsRead` or `docPrefixes` in
`live.tokens.create`. See the
[guide](https://github.com/Complexia/andromedus/blob/main/docs/live-documents.md)
for conflicts, access, cost and limits.

## Choosing a region

Automatic placement works well when the first request comes from near your
users. If a remote build machine or agent will deploy first, set a location
hint at project creation. For example, use `andromedus launch --region oc`
for players in Australia or New Zealand. The same option works with
`preview` and `dev --cloud`. For a concentrated Asian audience, choose
`apac-ne` for Northeast Asia or `apac-se` for Southeast Asia. Use `apac`
for a broader Asia-Pacific audience.

[Cloudflare placement hints](https://developers.cloudflare.com/durable-objects/reference/data-location/)
are best effort. Changing a hint affects new hubs only. Compare fresh projects
from a representative player connection before committing data. Keep the same
shard key across all reads, writes and subscriptions for one room.

## Choosing a transport

The default `transport: "auto"` starts with HTTP. When you repeat a small
query with identical arguments within 250 ms of its HTTP response, the SDK
keeps it on HTTP so the edge can serve a cached result. Public responses
can extend this preference for up to 30 seconds based on their remaining
freshness. A different call within 30
seconds can warm a socket in the background. Use `"http"` for a public
leaderboard that always benefits from regional caching, or `"ws"` for
continuous interactive traffic. Compute stays on HTTP.

After a successful RPC on an automatically warmed browser socket, the
client keeps that socket available for 45 seconds of inactivity. During
this window the SDK skips pings and closes the socket if proactive token
refresh comes due. An open socket still occupies a connection slot.
Set `idleCloseMs: 2000` to use the shorter default for other sockets, or
`0` to disable automatic warming. A one-off request opens no socket.

Consecutive identical `client.query()` calls started together, for example
in `Promise.all`, can share one HTTP request in auto mode. Each caller gets
a separate parsed value. Sharing ends at the next microtask and excludes
dynamic token providers, metadata requests and bodies over 8 KiB. A write
breaks the group. Sequential reads still contact the server.

To diagnose successful WebSocket calls, supply this client option.

```ts
onRpcTiming({ path, elapsedMs, socketWaitMs, hub, locationHint, admissionMs, executionMs }) {
  console.log(path, elapsedMs, socketWaitMs, hub, locationHint, admissionMs, executionMs);
}
```

Elapsed time includes socket readiness and token refresh. A supporting hub
reports the logical shard, requested placement hint when configured, time
from message arrival to invocation and function execution time. The hint
cannot confirm physical location. These measurements omit request arguments
and results. Leave the callback unset to omit timing fields on the wire.

For HTTP diagnostics on registered projects, append `?timing=1` to a
function POST authenticated with a user token or server key. Successful
responses report `Server-Timing` durations in milliseconds for configuration
lookup (`config`), authentication (`auth`), request parsing and routing
(`route`), dispatch through response creation (`rpc`) and the total
(`edge`). The config description distinguishes memory from a control
plane lookup. The dispatch phase can include a cache hit or shard setup.
Network time between the caller and the edge is outside these durations.
Keep server keys on the server.

## Realtime queries and offline use

Pass `{ watch: true }` to a typed `useLiveQuery` to share a server-pushed
subscription. This is the default for `transport: "ws"`. Identical calls to
`client.watchQuery` share one subscription per session until the last listener
leaves. The hook falls back to request and topic updates if the server rejects
the subscription or a snapshot does not arrive within ten seconds.


Typed React queries isolate in-memory data by client and credential. Manual
`queryKey` users must include tenant, account and route in their own keys.
Hosted function queries subscribe to table invalidations from the sequence
returned with the result. Related queries refresh together on a commit, but
their responses can arrive separately. Return related data from a single query
if it must be rendered as one snapshot. Fine-grained row deltas are available
on the local function server and compatible backends.

```tsx
const notes = useLiveQuery(api.notes.list, { folder }, {
  persist: { storage: window.localStorage, scope: JSON.stringify([tenantId, userId]), maxAgeMs: 3_600_000 },
});
const save = useLiveMutation(api.notes.save, { offline: "queue" });
```

For IndexedDB, import `createIndexedDBStorage` from `andromedus/react` and
pass `const storage = createIndexedDBStorage()` (created once outside render)
to either persistence option. On React Native pass AsyncStorage directly
and connect TanStack's online manager to your network status provider.
A cached query can render while the network revalidates. Late storage reads
never replace a fresh response.

Both options are opt-in. Use persistence only for non-sensitive JSON data. Storage contains arguments and results in clear text. Supply a
separate scope for each identity and tenant and clear stored data when needed.
The default expiry is 24 hours. TanStack's online manager controls offline
restoration and dispatch. A client can queue up to 100 mutations in memory,
in order. A credential change rejects unsent writes. Reloading discards the
queue. An ambiguous network failure is returned to the caller for reconciliation.

### Persist mutations across reloads

Use the hosted API or a compatible HTTPS or loopback server that enforces
`expectedSubject` and 24-hour idempotency receipts. For a signed-in user, replace `offline: "queue"` with
the following option. Pass the authenticated JWT subject as `userId` and
use a separate `scope` for each tenant.

```tsx
const save = useLiveMutation(api.notes.save, {
  offline: {
    storage: window.localStorage,
    userId,
    scope: tenantId,
    maxAgeMs: 3_600_000,
    onReplayError(error, key) {
      showSyncFailure(error.code, key);
    },
  },
});
```

This stores arguments and a random idempotency key in clear text **before**
dispatch. Use it only for data suitable for device storage. Keep this hook
mounted after sign-in so it can recover its pending writes on mount and when
TanStack reports connectivity. The SDK and server check the account before
delivery. Signing out stops dispatch but keeps pending records for the same
account. The queue runs in order per user and scope. Transient errors get two
retries with increasing delays and the same receipt key. The default lifetime is 12 hours, with a maximum of 23 hours.
Expired writes are removed during recovery. Each function and scope can
hold up to 100 records. Recovery orders them by save time within that function.

The hosted server keeps mutation receipts for 24 hours. Network failures,
timeouts and server errors get two retries using the original key. After
that, the write stays available for recovery along with throttled requests
and requests awaiting authentication. Handle errors from new writes in the
returned promise or `onError`. Recovered failures go to `onReplayError`.
Conflicts and other terminal errors remove the write. Reconcile against
current data before submitting a replacement. A new call creates a new key.

## Inspect an existing Postgres database

Set `DATABASE_URL` in the environment first. Run with Bun SQL or with the
project's `pg` driver under Node. Give the connection read access only.

```sh
andromedus introspect --schema public --tables notes,folders --dry-run
andromedus connect postgres --schema public --tables notes,folders
```

Both commands inspect the catalog in a read-only transaction. Use `--env` to
specify another environment variable name, `--out` to change the destination,
and `--force` to replace edited output. Generated files under
`andromedus/postgres/` include `schema.ts` with validators and `Row<"notes">`
types, plus `outbox.sql` for tables with a single-column primary key.
Review the warnings before use. Exact decimals and large integer values may
need a text projection. The CLI never runs the generated SQL.

To enable change capture, review the SQL with your database administrator.
Triggers copy full row images, including sensitive columns. Ensure writers
can insert into the outbox and use its sequence when you install the triggers.
Apply it with `andromedus postgres setup --tables <names> --apply` and run
`andromedus postgres relay` (see "Use Andromedus with any Postgres, hosted anywhere"),
or use the Postgres relay example above with a dedicated connection, the same
schema and restricted access to the outbox. Arrange an initial data load
separately if you need existing rows.

## Preview tools for agents

Run `andromedus mcp` in a project for a stdio MCP server with preview schema
counts, failure summaries, request traces and preview comparisons. Use
`--allow-build` only for a trusted project to opt into scaffolding, publishing
and forking. Builds execute project code locally and can publish data publicly.
See the [tool reference](https://github.com/Complexia/andromedus/blob/main/sdk/MCP.md)
for setup and arguments.

## Topic-only Postgres notifications and revocable grants

For apps that reread private data through their own API, use the same migration on
an existing Postgres database or a managed Neon database. Use a direct connection
for LISTEN. This mode stores topic names and delivery metadata only. Keep personal
data out of topic names. Existing row capture and WAL processing remain separate.

### Generate a scoped relay

With the SDK and `pg` installed in your server app, run:

```sh
andromedus postgres scaffold --table notes --tenant-column team_id --prefix team --suffix notes
```

This creates a new `andromedus-relay/` directory without contacting Postgres.
Use `--dir` for a different destination and `--schema` for a non-public schema.
Review `migration.sql` and apply it once to your existing table. Provide
`DIRECT_DATABASE_URL` (self-hosted or a direct Neon URL with TLS),
`ANDROMEDUS_PROJECT` and `ANDROMEDUS_SECRET_KEY` to the relay process.
Run `node andromedus-relay/relay.mjs` separately from your web server.
The default endpoint is managed scoped realtime. For a dedicated Worker set
`ANDROMEDUS_REALTIME_URL` to its origin. Keep server credentials out of the browser.

Register a subscriber for `team:blue:notes` as described below. Commit an edit
to a row with `team_id = 'blue'`. Expect an invalidation, then reread the row
through your authorized API. Repeat with a rollback and expect no event.

### Integrate an existing outbox

For an existing `seq bigint` outbox with `owner_user_id text`, `suffixes text[]`,
`topics text[]`, and epoch-millisecond `created_at` and nullable `published_at`,
keep the existing triggers. Add a pending index on seq where published_at is
null and an index on published_at for cleanup.

```ts
import { createInvalidationStore } from "andromedus/postgres";
import { invalidateRealtimeTopics } from "andromedus/realtime";

const store = createInvalidationStore({ schema: "app", table: "events", layout: "audience-ms" });
// tx is a checked-out client between BEGIN and COMMIT. Keep lookup and ACK in this transaction.
await store.flush(tx, {
  resolveAudience: owner => lookupAuthorizedRoot(tx, owner),
  invalidate: topics => invalidateRealtimeTopics(topics, { config }),
});
```

Returning null discards owner hints. Throw on transient lookup failures. Explicit
topics must already be authorized by the writer. Use the optional `normalize`
callback for application-specific filtering. Supply your channel to the relay.
Use `store.prune(pool)` periodically. Pending rows have no expiry unless you
explicitly set `stalePendingMaxAgeMs`. Sample `store.backlog(pool)` outside the
write path. Its default count caps at 1,000 and reports `truncated`.
`relay.stats` exposes cumulative failed batches, unconfirmed row attempts,
reconnects and total nonempty batch duration, plus the oldest acknowledged
row age in the last published audience batch. These timings end at the relay,
before client-side refetch. Exclude `lastError` when exporting metrics.

### Manual setup

```ts
import { generateInvalidationSql, flushInvalidations, pruneInvalidations,
  createRealtimeOutboxRelay } from "andromedus/postgres";
import { Client } from "pg";

// Apply this SQL once in a migration. Every writer needs access to the outbox and sequence.
const migration = generateInvalidationSql({
  table: "notes", tenantColumn: "team_id", prefix: "team", suffix: "notes",
});

const relay = createRealtimeOutboxRelay({
  channel: "andromedus_invalidations", connectionString: directUrl,
  createListenerClient: connectionString => new Client({connectionString, keepAlive:true}),
  processBatch: async () => {
    const db = await pool.connect();
    try {
      await db.query("BEGIN");
      const result = await flushInvalidations(db, {
        config: {url, projectSlug: project, serverKey: secretKey},
      });
      await db.query("COMMIT");
      return result;
    } catch (error) {
      await db.query("ROLLBACK");
      throw error;
    } finally { db.release(); }
  },
  prune: () => pruneInvalidations(pool),
});
await relay.start(); // stop with await relay.stop() during shutdown
```

Use one rule per table. Identifiers are lowercase, with up to 53 characters for
the table. Use trusted opaque tenant IDs of 1–120 letters, digits, dots, underscores
or hyphens, with at most 128 characters in the complete topic including separators. Null and unsupported IDs emit no hint. Changing teams invalidates both
teams. Delivery is at least once. Recheck permissions on every application read.
Custom outboxes can use the same relay with their own claim and prune operations
and call `deliverInvalidations` under row locks.

For a dedicated scoped Worker, mint a short-lived JWT with a fresh random `jti`,
expiry under 15 minutes and exact `topics` including the tenant root. While holding
the authorization locks, call `live.grants.register({jti, expiry}, bindings)` with
expiry in epoch milliseconds matching JWT exp. Release the token only after commit.
Use `await grantBinding("team", id)` from `andromedus/realtime` for each binding
(up to 100). Call `live.grants.revoke(bindings)` before committing a permission
change under conflicting locks. Abort on failure. Never retry a registration
outside its authorizing transaction. A rollback can require clients to reconnect.
Use reconnect-overlap rotation and stop on close code 4001 until reauthorized.

See [the standalone client](examples/scoped-postgres.mjs) for a complete example.
The dedicated example uses a static project. For managed projects, use the
scoped URL and the steps below.

### Managed realtime with immediate revocation

On a claimed project, set `url` to `https://api.andromedus.dev/scoped` on the
server, Postgres relay and socket client. Pass the project slug separately.
The regular URL continues to serve ordinary sockets, functions and storage.
The two endpoints have separate subscriptions and replay history. Use a
publishable key on the socket when your project has one.

```ts
import { createLiveServer } from "andromedus/server";
import { grantBinding } from "andromedus/realtime";

const url = "https://api.andromedus.dev/scoped";
const live = createLiveServer({ url, project, secretKey });

// In the server transaction, after locking and checking membership.
const membership = await grantBinding("membership", membershipId);
const issued = await live.tokens.create({
  user: { id: userId }, topics: ["team:blue:notes"], expiresInSeconds: 300,
});
if (!("jti" in issued) || typeof issued.jti !== "string") throw Error("Expected a scoped token");
await live.grants.register({ jti: issued.jti, expiry: issued.expiresAt }, [membership]);
// Return issued.token only after committing.

// In a later transaction, before committing a membership removal.
await live.grants.revoke([membership]);
```

Use SDK 0.10.4 or later. Check authorization under conflicting database locks,
abort on any failed grant operation and mint a fresh token for each retry.
The hosted mint uses the project's HS256 signing key. With your own issuer,
sign the usual project JWT with `andromedusScoped: true`, a fresh random
`jti`, exact `topics`, and `exp` within 15 minutes. Register with expiry in
milliseconds. Keep server keys out of clients. Scoped tokens cannot be used
for ordinary requests. Reconnect with a new token on rotation and stop on
4001 until reauthorized. In-band token changes and function calls are disabled.

Use one tenant per socket. All topics must share a root like `team:blue`.
The namespace starts with a letter and contains letters, digits, underscores
or hyphens. The tenant ID may also contain dots. Publish to exact topics.
The saved project shard count applies up to 64 and the plan limit, in both
manual and automatic modes. Drain sockets and refresh data after a resize.
Each hub has its own replay cursors. Grant writes fan out across the ring,
so start with one shard and increase the count as load grows.


## Publishing games

Use [one backend on two hosts](https://andromedus.dev/games/publishing).
Try [Lantern Relay](examples/shared-game/README.md) locally. For distribution
and an embedded game page, [publish on Metaloot](https://andromedus.dev/games/publishing/metaloot).
For a standalone site, [deploy to Durango Cloud](https://andromedus.dev/games/publishing/durango-cloud).
Use the same project and public client settings on each approved origin.
An existing Metaloot game can also use the built-in saves without installing this SDK.
Run `andromedus inspect storage --json` for a local inventory.
