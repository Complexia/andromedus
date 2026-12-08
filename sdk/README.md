# `andromedus`

Universal, zero-lock-in realtime edge SDK and CLI for **Andromedus** ([andromedus.dev](https://andromedus.dev), powered by Durango): hibernatable WebSockets, zero-DB-read reactive queries on TanStack Query, live presence, atomic hot SQLite state, sharded queues, cron schedules, and durable workflows.

Works across **browsers, Next.js, TanStack Start, Expo / React Native, Node.js, Bun, Deno, and Edge runtimes** with zero runtime dependencies.

## Zero-Account Quick Start

Build and test immediately without creating an account:

```bash
# 1. Local dev server (SQLite-backed HTTP + WebSockets on 127.0.0.1:8787 + auto .env.local)
bunx andromedus dev

# 2. Or provision a free temporary edge sandbox on api.andromedus.dev + claim URL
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
| `andromedus/react` | `AndromedusProvider`, `DurangoLiveProvider`, `useLiveQuery`, `usePresence`, `useLiveEvent`, `useLiveStatus`, `useLiveAuth` |
| `andromedus/react-native` | `createReactNativeLiveClient`, `createReactNativeAndromedusClient`, `createReactNativeLifecycle` (`AppState` + `NetInfo`) |
| `andromedus/server` | `AndromedusServer`, `createLiveServer`, `createAndromedusServer`, `createClientToken` (HS256 JWT), `verifyWebhookSignature` |
| `andromedus/dev` | Programmatic local dev server (`startLocalDevServer`, `writeAndromedusEnvFile`) for tests and custom scripts |

## CLI

The `andromedus` CLI ships inside this package and automatically loads `.env.local` (then `.env`) from the current directory (`CLI flags > process.env > .env.local > .env > andromedus.json`):

```bash
# Zero-account local server & claimable cloud sandboxes
bunx andromedus dev [--port 8787] [--project my-app] [--reset] [--json]
bunx andromedus dev --cloud [--new] [--name "My App"] [--json]
bunx andromedus claim [token] [--json]

# Project & runtime commands
bunx andromedus init --project my-app
bunx andromedus health
bunx andromedus status
bunx andromedus token mint --user usr_123 --name "Ada"
bunx andromedus publish tasks:org_123 --event task.updated --payload '{"id":"tsk_1"}'
bunx andromedus state get counter:visits
bunx andromedus state incr counter:visits 5
bunx andromedus queues send emails --payload '{"to":"ada@example.com"}'
```

## Quick Start

### 1. React + TanStack Query (SSR-Safe)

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

export function TaskList({ orgId }: { orgId: string }) {
  const { data: tasks, liveStatus } = useLiveQuery({
    queryKey: ["tasks", orgId],
    queryFn: () => fetch(`/api/orgs/${orgId}/tasks`).then((r) => r.json()),
    topic: `tasks:${orgId}`,
    shardKey: orgId,
    onEvent: (prev, msg) =>
      msg.event === "task.created" && prev ? [...prev, msg.payload] : undefined,
  });

  const { peers } = usePresence(`tasks:${orgId}`, { viewing: true }, { shardKey: orgId });
  return <div>{liveStatus} · {peers.length} online</div>;
}
```

### 2. Expo / React Native

```ts
import { AppState } from "react-native";
import NetInfo from "@react-native-community/netinfo";
import { createReactNativeLiveClient } from "andromedus/react-native";

export const live = createReactNativeLiveClient({
  url: process.env.EXPO_PUBLIC_ANDROMEDUS_URL!,
  project: process.env.EXPO_PUBLIC_ANDROMEDUS_PROJECT!,
  publishableKey: process.env.EXPO_PUBLIC_ANDROMEDUS_PUBLISHABLE_KEY,
  appState: AppState,
  netInfo: NetInfo,
  getToken: () => authStore.getToken(),
});
```

### 3. Server SDK, JWT Minting & Webhook Verification

```ts
import {
  createLiveServer,
  createClientToken,
  verifyWebhookSignature,
} from "andromedus/server";

const live = createLiveServer({
  url: process.env.ANDROMEDUS_URL!,
  project: process.env.ANDROMEDUS_PROJECT!,
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!, // and_sec_...
});

// Push a direct delta to subscribed clients with zero DB reads
await live.publish(
  "tasks:org_123",
  { event: "task.created", payload: { id: "t_1", title: "Ship SDK" } },
  { shardKey: "org_123" },
);

// Atomic hot state (with optimistic concurrency CAS) & rate limiting
const created = await live.state.set("lock:job_1", { owner: "w1" }, { expectedVersion: 0, ttlMs: 30_000 });
await live.state.set("lock:job_1", { owner: "w1", done: true }, { expectedVersion: created.version });
const limit = await live.state.rateLimit("api:user_1", { limit: 100, windowMs: 60_000 });

// Mint a short-lived client JWT (pure Web Crypto HS256, zero external deps)
const token = await createClientToken({
  secret: process.env.ANDROMEDUS_JWT_SECRET!,
  user: { id: "u_1", email: "ada@example.com", name: "Ada" },
  expiresInSeconds: 3600,
});

// Verify incoming webhook signatures (reads X-Andromedus-* with legacy X-Durango-Live-* fallback)
const isValid = await verifyWebhookSignature({
  secret: process.env.ANDROMEDUS_JWT_SECRET!,
  headers: req.headers,
  rawBody,
});
```

## License

MIT
