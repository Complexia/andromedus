# `andromedus`

Universal, zero-lock-in realtime edge backend SDK and CLI for **Andromedus** ([andromedus.dev](https://andromedus.dev), powered by Durango): typed backend-as-code functions (`schema.ts`, queries, transactional mutations, actions, HTTP routes, crons, queues, workflows), hibernatable WebSockets, automatic table-reactive queries on TanStack Query, live presence, and atomic hot SQLite state.

Works across **browsers, Next.js, TanStack Start, Expo / React Native, Node.js, Bun, Deno, and Edge runtimes** with zero runtime dependencies.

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
| `andromedus` | Isomorphic core `AndromedusClient`, `createAndromedusClient`, `createLiveClient`, wire & domain types |
| `andromedus/react` | `AndromedusProvider`, `useLiveQuery`, `useLivePaginatedQuery`, `useLiveMutation` (with `OptimisticLocalStore`), `useLiveAction`, `usePresence`, `useLiveEvent`, `useLiveStatus`, `useLiveAuth`, `anyApi` |
| `andromedus/react-native` | `createReactNativeLiveClient`, `createReactNativeAndromedusClient`, `createReactNativeLifecycle` (`AppState` + `NetInfo`) |
| `andromedus/server` | `AndromedusServer`, `createLiveServer` (`fn`, `schema`, `db`, `storage`, `snapshots`, `cdc`, `reactivity`, `workflows`, `queues`, `scheduler`, `state`), `createClientToken` (HS256 JWT), `verifyWebhookSignature`, plus function builders (`query`, `mutation`, `action`, `httpRouter`, `cronJobs`, `defineQueue`, `defineWorkflow`) |
| `andromedus/schema` | `defineSchema`, `defineTable`, SQLite/Postgres SQL compiler, forward migration differ (`diffSchemas`), `validateSchemaCompatibility` |
| `andromedus/values` | Zero-dep runtime validators (`v.string()`, `v.id()`, `v.object()`, etc.) + Standard Schema v1 (Zod, Valibot, ArkType) interoperability |
| `andromedus/functions` | Typed function builders, `anyApi`, `makeFunctionReference`, and `ApiFromModules` types |
| `andromedus/reactivity` | Fine-grained SQL reactivity engine (`ReactivityEngine`), row-diff cache patching (`applyRowDiffToCache`, `isRowDiffPayload`), and subscription topic helpers |
| `andromedus/postgres` | Zero-dep Postgres Transactional Outbox (`createPostgresOutboxRelay`, `generatePostgresOutboxSql`) & Logical Replication WAL CDC (`createPostgresWalCdcProcessor`, `decodePgOutputMessage`, `decodeWal2JsonMessage`, `generatePostgresPublicationSql`) |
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
bunx andromedus preview create [branch] [--cloud] [--json]
bunx andromedus preview list [--json]
bunx andromedus preview delete <branch> [--json]
bunx andromedus deploy [--dir <dir>] [--preview <branch>] [--dry-run] [--expected-version <n>] [--allow-breaking] [--json]

# Postgres CDC & fine-grained reactivity
bunx andromedus cdc sql [--outbox|--wal|--full] [--dir <dir>] [--tables <t1,t2>] [--out <file>]
bunx andromedus cdc status [--shard <key>] [--json]

# Snapshots & file storage
bunx andromedus snapshot create [label] [--json]
bunx andromedus snapshot list [--limit <n>] [--json]
bunx andromedus snapshot restore <snapshotId> [--json]
bunx andromedus storage list [--limit <n>] [--prefix <p>] [--json]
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
