# Andromedus

**Realtime edge backend for any stack — powered by Durango.**

[andromedus.dev](https://andromedus.dev) · [npm (`andromedus`)](https://www.npmjs.com/package/andromedus)

Andromedus delivers typed backend-as-code functions (`schema.ts`, queries, transactional mutations, actions, HTTP routes, crons, queues, workflows), hibernatable WebSockets, automatic table-reactive queries on TanStack Query, direct delta push, presence rooms, and atomic hot SQLite state on Cloudflare Durable Objects — with zero frontend, database, or auth lock-in.

## Packages

| Directory | Package | Description |
|---|---|---|
| [`sdk/`](./sdk) | [`andromedus`](https://www.npmjs.com/package/andromedus) | Universal TypeScript SDK (core client, React / TanStack Query hooks, Expo / React Native client, Server SDK, schema & validator DSL, Standard Schema v1 support, codegen, local SQLite dev server with hot reload) + `andromedus` CLI. |
| [`runtime/`](./runtime) | Edge Worker | Multi-tenant Cloudflare Worker + SQLite-backed Hibernatable Durable Objects runtime serving `api.andromedus.dev` (self-hostable). |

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

## CLI Highlights

```bash
bunx andromedus init --backend                  # Scaffold schema.ts, tasks.ts, _generated/*
bunx andromedus dev [--once] [--preview feat]   # Local SQLite server, codegen & hot reload
bunx andromedus codegen [--check]               # Generate/verify _generated/{api,dataModel,server}.ts
bunx andromedus fn list | fn run tasks:list '{"roomId":"alpha"}'
bunx andromedus schema diff | push | status     # Inspect & apply forward SQLite/Postgres migrations
bunx andromedus logs [--errors] [--limit 50]    # View function execution logs
bunx andromedus env set|get|list|unset          # Manage .andromedus/env.json & preview env
bunx andromedus export [--out backup.json]      # Export tables, schema & KV snapshot
bunx andromedus preview create|list|delete      # Isolated local or --cloud preview branches
bunx andromedus deploy [--dry-run] [--preview]  # Validate, codegen, and deploy schema + manifest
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
