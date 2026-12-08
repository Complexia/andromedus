# `andromedus`

Universal, zero-lock-in realtime edge SDK and CLI for **Andromedus** ([andromedus.dev](https://andromedus.dev), powered by Durango): hibernatable WebSockets, zero-DB-read reactive queries on TanStack Query, live presence, atomic hot SQLite state, sharded queues, cron schedules, and durable workflows.

Works across **browsers, Next.js, TanStack Start, Expo / React Native, Node.js, Bun, Deno, and Edge runtimes** with zero runtime dependencies.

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

## CLI

The `andromedus` CLI ships inside this package:

```bash
bunx andromedus init --project my-app
bunx andromedus health
bunx andromedus status
bunx andromedus token mint --user usr_123 --name "Ada"
bunx andromedus publish tasks:org_123 --event task.updated --payload '{"id":"tsk_1"}'
bunx andromedus state get counter:visits
bunx andromedus queues send emails --payload '{"to":"ada@example.com"}'
```

## Quick Start

### 1. React + TanStack Query (SSR-Safe)

```tsx
import { AndromedusProvider, useLiveQuery, usePresence } from "andromedus/react";

export function Providers({ children, getToken }: { children: React.ReactNode; getToken: () => Promise<string> }) {
  return (
    <AndromedusProvider
      url="https://api.andromedus.dev"
      project="my-app"
      publishableKey="dl_pub_..."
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
  url: "https://api.andromedus.dev",
  project: "my-app",
  publishableKey: "dl_pub_...",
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
  url: "https://api.andromedus.dev",
  project: "my-app",
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!,
});

// Push a direct delta to subscribed clients with zero DB reads
await live.publish(
  "tasks:org_123",
  { event: "task.created", payload: { id: "t_1", title: "Ship SDK" } },
  { shardKey: "org_123" },
);

// Atomic hot state & rate limiting
const limit = await live.state.rateLimit("api:user_1", { limit: 100, windowMs: 60_000 });

// Mint a short-lived client JWT (pure Web Crypto HS256, zero external deps)
const token = await createClientToken({
  secret: process.env.ANDROMEDUS_JWT_SECRET!,
  user: { id: "u_1", email: "ada@example.com", name: "Ada" },
  expiresInSeconds: 3600,
});
```

## License

MIT
