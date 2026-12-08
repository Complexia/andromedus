# Andromedus

**Realtime edge backend for any stack — powered by Durango.**

[andromedus.dev](https://andromedus.dev) · [npm (`andromedus`)](https://www.npmjs.com/package/andromedus)

Andromedus delivers hibernatable WebSockets, zero-DB-read direct delta push, presence rooms, atomic hot SQLite state, sharded queues with dead-letter replay, cron schedules, and durable workflows on Cloudflare Durable Objects — with zero frontend, database, or auth lock-in.

## Packages

| Directory | Package | Description |
|---|---|---|
| [`sdk/`](./sdk) | [`andromedus`](https://www.npmjs.com/package/andromedus) | Universal TypeScript SDK (core client, React / TanStack Query hooks, Expo / React Native client, Server SDK, JWT minting, HMAC webhook verification, local dev server) + `andromedus` CLI. |
| [`runtime/`](./runtime) | Edge Worker | Multi-tenant Cloudflare Worker + SQLite-backed Hibernatable Durable Objects runtime serving `api.andromedus.dev` (self-hostable). |

## Zero-Account Quick Start

Start building immediately with **no signup, no login, and no credit card**:

### Option A — Local Dev Server (`andromedus dev`)

Runs a full wire-compatible Andromedus HTTP + WebSocket server locally (SQLite-backed, zero runtime dependencies) and automatically writes `.env.local` (including `NEXT_PUBLIC_*`, `VITE_*`, or `EXPO_PUBLIC_*` when detected). All `andromedus` CLI commands auto-load `.env.local` and `.env` from your working directory:

```bash
bunx andromedus dev
# or with npx:
npx andromedus dev
```

### Option B — Free Temporary Cloud Sandbox (`andromedus dev --cloud`)

Provisions an instant, zero-account edge sandbox on `api.andromedus.dev`, writes `.env.local`, and prints a **Claim URL** so you (or your user) can attach it to an account later:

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

Connect from React / Next.js:

```tsx
import { AndromedusProvider, useLiveQuery, usePresence } from "andromedus/react";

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
```

Push direct deltas and enqueue durable background work from any server or edge runtime:

```ts
import { createLiveServer } from "andromedus/server";

const live = createLiveServer({
  url: process.env.ANDROMEDUS_URL!,
  project: process.env.ANDROMEDUS_PROJECT!,
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!,
});

await live.publish("tasks:room-1", {
  event: "task.updated",
  payload: { id: "tsk_1", status: "done" },
});

// Optimistic concurrency (CAS) on atomic hot state (`expectedVersion: 0` = create-if-absent)
await live.state.set("room:1:owner", { userId: "usr_1" }, { expectedVersion: 0 });
```

## Development

```bash
# SDK & CLI
cd sdk && bun install && bun test && bun run typecheck && bun run build

# Edge Worker runtime
cd runtime && bun install && bun test && bun run typecheck
```

## License

MIT — see [LICENSE](./LICENSE).
