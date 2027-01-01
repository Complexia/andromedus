# Andromedus

Andromedus is an MIT-licensed reactive TypeScript backend. Write typed queries and mutations, subscribe to changes from web or mobile, and run durable jobs. Use the built-in SQLite runtime or keep your existing Postgres database and publish changes after commit.

[Documentation](https://andromedus.dev/docs) · [SDK and CLI](sdk/README.md) · [Live documents](docs/live-documents.md) · [Self-hosting](docs/self-hosting.md) · [Architecture](docs/architecture.md) · [Managed service](https://andromedus.dev) · [npm](https://www.npmjs.com/package/andromedus)

## Run a simulation

Use [Compute](https://andromedus.dev/docs/compute) in SDK 0.19.0 or later
for isolated TypeScript and WebAssembly calculations. Run a direct call or
start a durable job and watch its progress. The [lap example](sdk/examples/lap-replay)
shares one simulation between the browser, a query and a Compute handler.

## Try multiplayer in two tabs

Open [Andromedus Playroom](sdk/examples/multiplayer) for a time trial with
server-verified laps, a collaborative whiteboard with offline edits and a
cooperative survival game with persistent inventories. All three run
locally with the public SDK and no account.

## Add persistence to an existing game

Run `andromedus inspect storage --json` from a source checkout with this
CLI build. Check help first on older installations. This command does not
load project code. It scans up to 32 MiB of source (1 MiB per file), skips
symlinks, hidden paths and common build outputs, and reports possible
storage keys, source locations and merge logic. It cannot measure browser
records. Treat filenames and keys as private. Confirm dynamic keys manually.

See [game recipes](https://andromedus.dev/games),
[HTTP and WebSocket contracts](https://github.com/Complexia/andromedus/blob/main/docs/protocol.md)
and the [checkpoint example](https://github.com/Complexia/andromedus/tree/main/sdk/examples/checkpoints).
The client examples work without a game SDK.

## Start a local app without an account

With Bun and Node 22.13+ installed, run this in a trusted parent directory.

```sh
bunx andromedus@0.24.1 create taskboard --start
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
`bunx andromedus@0.24.1 mcp --allow-local` in a trusted folder.

```sh
bunx skills add Complexia/andromedus --skill andromedus -a codex claude-code cursor
```

To verify a registry release from a clone of this repository, run
`node scripts/test-onboarding.mjs --published latest`. The test creates
a temporary app, checks writes and restarts through MCP, then cleans up.
CI exercises the same flow with the packed SDK before publication.

## Launch a private app

Use `bunx andromedus launch --plan --json` to review the private starter.
Only publish with owner approval. The [launch guide](docs/launch.md)
covers managed sign-in and deployment grants. See [production operations](https://andromedus.dev/docs/operations)
for testing an isolated replica, diagnosing an error and recovering data.

For a deployed example, see [how Metaloot saves game progress](https://andromedus.dev/guides/metaloot).
It uses private checkpoints alongside revisioned saves.

## Run just the backend

In an empty project, start a SQLite backend with hot reload and generated types. No account is required.

```sh
bun add andromedus
bunx andromedus init --backend
bunx andromedus dev
```

To test the generated backend without leaving a server running, stop dev, copy
[local-tasks.mjs](sdk/examples/local-tasks.mjs) to your project root and run
`bun local-tasks.mjs`. It creates and toggles a task using an in-memory database
and verifies the other room stays empty. See the [SQLite guide](https://andromedus.dev/guides/realtime-sqlite)
and [local Worker benchmark](https://andromedus.dev/guides/benchmark).

For an existing app, see [Postgres integration](sdk/README.md#use-andromedus-with-any-postgres-hosted-anywhere) and the [scoped realtime example](sdk/examples/scoped-postgres.mjs).

## Packages

| Directory | Package | Description |
|---|---|---|
| [`sdk/`](./sdk) | [`andromedus`](https://www.npmjs.com/package/andromedus) | Universal TypeScript SDK (core client, React / TanStack Query hooks, Expo / React Native client, Server SDK, schema & validator DSL, Standard Schema v1 support, codegen, local SQLite dev server with hot reload) + `andromedus` CLI. |
| [`runtime/`](./runtime) | Edge Worker | Multi-tenant Cloudflare Worker + SQLite-backed Hibernatable Durable Objects runtime serving `api.andromedus.dev` (self-hostable). |

## Share a working app

See [Hosted applications and recovery](./sdk/HOSTED.md).
It covers signed webhook handlers, scheduled work, ordered workflow steps, grouped reads,
provider permissions and the local Mossbell trial.

For server rendering, unrestricted HTTP response formats or public video, follow the
[Durango Cloud Worker quickstart](./sdk/README.md#deploy-a-worker-with-public-media).

```sh
bunx andromedus create taskboard --auth guest
cd taskboard
bun install
bun run preview
```

Open the returned public link in two tabs and add a task. Both tabs update. The frontend,
hosted functions and data survive closing your laptop. Anyone with the link can edit this
demo. Use sample data and keep credentials and claim URLs private.

Public previews work without an account. The CLI uses an existing Andromedus or
Durango Code CLI login when available. Run the same command in the same checkout
and branch to update the link. It expires 72 hours after creation unless claimed.
Manage signed-in links in [Console → Previews](https://andromedus.dev/console/previews).

This public starter gives each browser a guest identity. Run `bunx andromedus create taskboard --auth managed`
to offer email codes after claiming and publishing, or `--auth none` for a public board without
guest tracking. In **Authentication**, choose the available social providers, email codes,
passwords, magic links, passkeys and two-step verification. Managed Google sign-in needs no
Google Cloud project of your own. Magic links work for existing verified accounts only.
Manage accounts in **Users**. [Andromedus Auth](./sdk/README.md#andromedus-auth) works independently
of the developer's Durango account.

See [preview commands and limits](./sdk/README.md#share-a-working-app) for existing projects,
branch forks, deployment, sign-in and rollback.

## Backend-as-Code Example

Define tables in `andromedus/schema.ts` and typed functions in `andromedus/tasks.ts`:

```ts
// andromedus/schema.ts
import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  tasks: defineTable({
    title: v.string(),
    done: v.boolean(),
    roomId: v.string(),
  }).index("by_room", ["roomId"]),
});
```

```ts
// andromedus/tasks.ts
import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const list = query({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) =>
    ctx.db.query("tasks").withIndex("by_room", (q) => q.eq("roomId", roomId)).collect(),
});

export const create = mutation({
  args: { title: v.string(), roomId: v.string() },
  handler: async (ctx, { title, roomId }) =>
    ctx.db.insert("tasks", { title, done: false, roomId }),
});
```

Consume them in React with automatic WebSocket invalidation (no manual topics or `invalidate()` calls):

```tsx
import { AndromedusProvider, useLiveAction, useLiveMutation, useLiveQuery } from "andromedus/react";
import { api } from "../andromedus/_generated/api";

export function TaskBoard({ roomId }: { roomId: string }) {
  const { data: tasks = [] } = useLiveQuery(api.tasks.list, { roomId });
  const createTask = useLiveMutation(api.tasks.create);

  return (
    <div>
      <button onClick={() => createTask({ roomId, title: "Ship Phase 2" })}>Add</button>
      <ul>{tasks.map((t) => <li key={t._id}>{t.title}</li>)}</ul>
    </div>
  );
}
```

Or use the Server SDK directly from any server or edge runtime:

```ts
import { createLiveServer } from "andromedus/server";

const live = createLiveServer({
  url: process.env.ANDROMEDUS_URL!,
  project: process.env.ANDROMEDUS_PROJECT!,
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!,
});

await live.fn.mutation("tasks:create", { roomId: "alpha", title: "Ship SDK" });
await live.publish("tasks:room-1", { event: "task.updated", payload: { id: "tsk_1", status: "done" } });
await live.state.set("room:1:owner", { userId: "usr_1" }, { expectedVersion: 0 });
```

## Fine-Grained SQL Reactivity, Row-Diff Deltas & Postgres CDC

- **Exact read-set reactivity (`__fn:sub:<id>`):** Every `query` automatically captures its read-set (`ctx.db.get`, `.withIndex(...)`, `.where(...)`, `.filter(...)`) so writes to Room A never wake Room B.
- **Zero-DB-read `row.diff` deltas:** Indexed queries (`get`, `collect`, `take`, `paginate`) stream compact `row.diff` deltas (`upsert` / `remove` / `set`) patched in-place by `useLiveQuery` into TanStack Query with zero extra HTTP refetches or DB re-reads per viewer; joins, aggregations, raw SQL, and `take(N)` window shrinks fall back transparently to targeted predicate-matched invalidation. Edge-native DO-SQLite commits writes and `_live_change_log` atomically in the same transaction.
- **Direct entrypoints:** `"andromedus/reactivity"` (`ReactivityEngine`, `applyRowDiffToCache`) and `"andromedus/postgres"` (`createPostgresOutboxRelay`, `createPostgresWalCdcProcessor`, `decodePgOutputMessage`, `decodeWal2JsonMessage`, `generatePostgresPublicationSql`), plus `live.cdc.{ingest,status}` and `live.reactivity.{subscribe,unsubscribe,stats}` on `"andromedus/server"`.

```ts
import { createLiveServer } from "andromedus/server";
import { createPostgresOutboxRelay, createPostgresWalCdcProcessor } from "andromedus/postgres";

const live = createLiveServer({
  url: process.env.ANDROMEDUS_URL!,
  project: process.env.ANDROMEDUS_PROJECT!,
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!,
});

// Transactional Outbox Relay (works with pg, postgres.js, Drizzle, Bun.sql, Hyperdrive)
const relay = createPostgresOutboxRelay({ db, target: live.cdc, useTransaction: true });
relay.start();

// Or Pure TypeScript Postgres WAL CDC (pgoutput / wal2json) for external writers (Rust, DBOS, migrations)
const wal = createPostgresWalCdcProcessor({ target: live.cdc, tables: ["tasks"] });
```

## Queues and workflows

- **Optimistic Updates:** `useLiveMutation(fn, { optimisticUpdate })` or `.withOptimisticUpdate(...)` with `OptimisticLocalStore` (`getQuery`, `setQuery`, `getAllQueries`, `updatePaginatedQuery`), automatic rollback on error, and server reconciliation on success.
- **Reactive Cursor Pagination:** `useLivePaginatedQuery(api.messages.listPaginated, args | "skip", { initialNumItems })` returns `{ results, status, loadMore, isLoading, liveStatus }` with stable cursor boundaries and zero-refetch in-place `row.diff` patching across loaded pages.
- **Unified Full-Text & Vector Search:** `.searchIndex(...)` (SQLite FTS5 + triggers / Postgres GIN `tsvector`) via `ctx.db.query(...).withSearchIndex(...)` and `.vectorIndex(...)` (`cosine` / `dot` / `euclidean` + Postgres `pgvector` HNSW) via `ctx.db.vectorSearch(...)`, plus `live.db.search` & `live.db.vectorSearch`.
- **Built-In File Storage (`ctx.storage` & `live.storage`):** R2-first (with `.andromedus/blobs/` and DO-SQLite fallback), HMAC-signed upload/download URLs, resumable multipart uploads (`createMultipartUpload`, `uploadPart`, `completeMultipartUpload`, `abortMultipartUpload`), SHA-256 metadata, `signed | public | private` access modes, and tier `maxStorageBytes` quotas.
- **Heavy-Compute Durable Workflow Bridge:** `step.dispatchExternal(name, { url, payload, timeoutMs })` and `live.workflows.{dispatchExternal,completeCallback}` suspend durably on DO Alarms while external sandboxes/containers run `ffmpeg`, Rust compute, or long AI jobs and resume on HMAC-signed callback.
- **Schema Compatibility Fencing & Snapshots:** `validateSchemaCompatibility` (`safe | requires_backfill | breaking`), `expectedVersion` (`409 conflict`) + `allowBreaking` guards on `schema push` & `deploy`, immutable `schema history`, and point-in-time `live.snapshots.{create,list,restore}`.

## CLI Highlights

```bash
bunx andromedus init --backend                  # Scaffold schema.ts, tasks.ts, _generated/*
bunx andromedus dev [--once] [--preview feat]   # Local SQLite server, codegen & hot reload
bunx andromedus codegen [--check]               # Generate/verify _generated/{api,dataModel,server}.ts
bunx andromedus fn list | fn run tasks:list '{"roomId":"alpha"}'
bunx andromedus schema diff | check | push | status | history
bunx andromedus logs [--errors] [--limit 50]    # View function execution logs
bunx andromedus env set|get|list|unset          # Manage .andromedus/env.json & preview env
bunx andromedus export [--out backup.json]      # Export tables, schema & KV snapshot
bunx andromedus preview --branch demo          # Publish or update a public link
bunx andromedus preview status demo            # Inspect a release
bunx andromedus preview attach demo            # Add the link to the dashboard
bunx andromedus preview --private              # Private backend, public static files
bunx andromedus preview delete --private       # Permanently delete the linked private preview and data
bunx andromedus preview create|list|delete      # Isolated local or --cloud preview branches
bunx andromedus deploy [--dry-run] [--preview <branch>] [--expected-version <n>] [--allow-breaking]
bunx andromedus cdc sql [--outbox|--wal|--full] # Generate Postgres outbox triggers or WAL publication SQL
bunx andromedus cdc status                      # Inspect live CDC cursors & reactivity engine stats
bunx andromedus snapshot create|list|restore    # Create, list, or restore point-in-time DB snapshots
bunx andromedus storage list|upload|url|delete  # Manage blobs & signed URLs in Andromedus Storage
```

See [`sdk/README.md`](./sdk/README.md) for the full SDK & CLI reference.

## Development

See [Contributing](CONTRIBUTING.md) for prerequisites and the Postgres integration tests.

```sh
bash scripts/check.sh
```

## License

[MIT](LICENSE)
