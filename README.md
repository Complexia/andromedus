# Andromedus

**Realtime edge backend for any stack — powered by Durango.**

[andromedus.dev](https://andromedus.dev) · [npm (`andromedus`)](https://www.npmjs.com/package/andromedus)

Andromedus delivers hibernatable WebSockets, zero-DB-read direct delta push, presence rooms, atomic hot SQLite state, sharded queues with dead-letter replay, cron schedules, and durable workflows on Cloudflare Durable Objects — with zero frontend, database, or auth lock-in.

## Packages

| Directory | Package | Description |
|---|---|---|
| [`sdk/`](./sdk) | [`andromedus`](https://www.npmjs.com/package/andromedus) | Universal TypeScript SDK (core client, React / TanStack Query hooks, Expo / React Native client, Server SDK, JWT minting, HMAC webhook verification) + `andromedus` CLI. |
| [`runtime/`](./runtime) | Edge Worker | Multi-tenant Cloudflare Worker + SQLite-backed Hibernatable Durable Objects runtime serving `api.andromedus.dev` (self-hostable). |

## Quick Start

Install the SDK and CLI:

```bash
bun add andromedus
# or
pnpm add andromedus
```

Initialize your project or ping the edge runtime with the bundled CLI:

```bash
bunx andromedus init --project my-app
bunx andromedus health
```

Connect from React / Next.js:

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
```

Push direct deltas and enqueue durable background work from any server or edge runtime:

```ts
import { createLiveServer } from "andromedus/server";

const live = createLiveServer({
  url: "https://api.andromedus.dev",
  project: "my-app",
  secretKey: process.env.ANDROMEDUS_SECRET_KEY!,
});

await live.publish("tasks:room-1", {
  event: "task.updated",
  payload: { id: "tsk_1", status: "done" },
});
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
