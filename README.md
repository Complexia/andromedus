# Andromedus

**Realtime edge backend for any stack — powered by Durango.**

[andromedus.dev](https://andromedus.dev) · [npm (`andromedus`)](https://www.npmjs.com/package/andromedus)

Andromedus delivers typed backend-as-code functions (`schema.ts`, queries, transactional mutations, actions, HTTP routes, crons, queues, workflows), hibernatable WebSockets, automatic table-reactive queries on TanStack Query, direct delta push, presence rooms, and atomic hot SQLite state on Cloudflare Durable Objects — with zero frontend, database, or auth lock-in.

## Packages

| Directory | Package | Description |
|---|---|---|
| [`sdk/`](./sdk) | [`andromedus`](https://www.npmjs.com/package/andromedus) | Universal TypeScript SDK (core client, React / TanStack Query hooks, Expo / React Native client, Server SDK, schema & validator DSL, Standard Schema v1 support, codegen, local SQLite dev server with hot reload) + `andromedus` CLI. |
| [`runtime/`](./runtime) | Edge Worker | Multi-tenant Cloudflare Worker + SQLite-backed Hibernatable Durable Objects runtime serving `api.andromedus.dev` (self-hostable). |

## Share a working app

For the unreleased source build, see [Hosted applications and recovery](./sdk/HOSTED.md).
It covers signed webhook handlers, scheduled work, ordered workflow steps, grouped reads,
provider permissions and the local Mossbell trial.

For server rendering, unrestricted HTTP response formats or public video, follow the
[Durango Cloud Worker quickstart](./sdk/README.md#deploy-a-worker-with-public-media).

```sh
bunx andromedus create taskboard
cd taskboard
bun install
bun run preview
```

Open the returned public link in two tabs and add a task. Both tabs update. The frontend,
hosted functions and data survive closing your laptop. Anonymous previews last 72 hours.
Anyone with the link can edit this demo. Keep credentials and claim URLs private.

The starter gives each browser a guest identity. Run `bunx andromedus create taskboard --auth managed`
to offer email codes after claiming and publishing, or `--auth none` for a public board without
guest tracking. In **Authentication**, choose the available social providers, email codes,
passwords, magic links, passkeys and two-step verification. Managed Google sign-in needs no
Google Cloud project of your own. Magic links work for existing verified accounts only.
Manage accounts in **Users**. [Andromedus Auth](./sdk/README.md#andromedus-auth) works independently
of the developer's Durango account.

See [preview commands and limits](./sdk/README.md#share-a-working-app) for existing projects,
branch forks, deployment, sign-in and rollback.

## Zero-Account Quick Start

Start building immediately with **no signup, no login, and no credit card**:

### Option A — Local Dev Server + Backend-as-Code (`andromedus dev`)

Scaffolds `andromedus/schema.ts`, `andromedus/tasks.ts`, and typed `_generated/*`, starts a full wire-compatible local SQLite HTTP + WebSocket server with live hot reload, and writes `.env.local` (including `NEXT_PUBLIC_*`, `VITE_*`, or `EXPO_PUBLIC_*` when detected):

```bash
bunx andromedus init --backend
bunx andromedus dev
```

### Option B — Free Temporary Cloud Sandbox (`andromedus dev --cloud`)

Provisions an instant, zero-account edge sandbox on `api.andromedus.dev`, writes `.env.local`, and prints a **Claim URL** so you can attach it to an account later:

```bash
bunx andromedus dev --cloud
bunx andromedus claim
```

### Install the SDK

```bash
bun add andromedus
# or
pnpm add andromedus
```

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

## Phase 4 Ecosystem Primitives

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
bunx andromedus preview create|list|delete      # Isolated local or --cloud preview branches
bunx andromedus deploy [--dry-run] [--preview <branch>] [--expected-version <n>] [--allow-breaking]
bunx andromedus cdc sql [--outbox|--wal|--full] # Generate Postgres outbox triggers or WAL publication SQL
bunx andromedus cdc status                      # Inspect live CDC cursors & reactivity engine stats
bunx andromedus snapshot create|list|restore    # Create, list, or restore point-in-time DB snapshots
bunx andromedus storage list|upload|url|delete  # Manage blobs & signed URLs in Andromedus Storage
```

See [`sdk/README.md`](./sdk/README.md) for the full SDK & CLI reference.

## Development

```bash
# SDK & CLI
cd sdk && bun install && bun test && bun run typecheck && bun run build

# Edge Worker runtime
cd runtime && bun install && bun test && bun run typecheck
```

## License

MIT — see [LICENSE](./LICENSE).
