# Run your own edge backend

Use Node 22.13+ and Bun. From the repository root, build the SDK and run
the Worker locally. The last command uses a temporary project in Miniflare,
writes and reads SQLite state, and issues a scoped token without contacting a
hosted control plane.

```sh
(cd sdk && bun install --frozen-lockfile && bun run build)
cd runtime
bun install --frozen-lockfile
node scripts/smoke-self-host.mjs
```

## Start a persistent local project

From `runtime/`, pass your frontend origin to the project generator.

```sh
node scripts/init-project.mjs http://localhost:5173
bun run dev
```

The generator refuses to overwrite an existing project. Keep both generated
files private. The Worker loads `.dev.vars`, which contains the static
project ID, signing secret, allowed origin and hashed server key. Your
backend loads `.env.server`, which contains the project slug and server key.
Only send short-lived user tokens to the browser. Keep the project ID stable
across deployments because it selects the data namespace.

Use the Worker URL printed by Wrangler in your backend. For example, from
another terminal in `runtime/`, with the default port, run

```sh
node --env-file=.env.server --input-type=module <<'JS'
import { createLiveServer } from "../sdk/dist/server.js";
const live = createLiveServer({
  url: "http://127.0.0.1:8787",
  project: process.env.ANDROMEDUS_PROJECT,
  secretKey: process.env.ANDROMEDUS_SECRET_KEY,
});
await live.state.set("example", { value: 42 });
console.log((await live.state.get("example")).value);
JS
```

## Deploy to your Cloudflare account

Use a fresh directory for production keys. Run the generator there with your
HTTPS frontend origin. Store both files in your secret manager. In
`runtime/wrangler.jsonc`, choose a unique Worker name and an R2 bucket in your
account. Create the bucket first. Keep the Durable Object class names and
migration tags stable. Use a Workers plan supporting the configured bindings,
including Worker Loaders. With Wrangler authenticated, run from `runtime/`

```sh
bun run check
bun run wrangler deploy --secrets-file /secure/path/to/.dev.vars
```

Use the resulting HTTPS origin for ordinary requests and append `/scoped`
for revocable grants. Test a state round trip using the production backend
keys. The sample disables anonymous previews and hosted function execution.
Review [runtime requirements and limits](../runtime/README.md) before enabling
additional services. Cloudflare charges apply to your account.

## Postgres and authorization

The generated project uses three shards and reserves `team:` for scoped topics.
Check user membership in your backend before issuing a token. Follow the
[grant example](../sdk/README.md#managed-realtime-with-immediate-revocation)
with your own scoped URL. Each connection uses exact topics from one tenant.
Register grants before handing out a token and revoke them on membership changes.

For Postgres or Neon, [generate a relay](../sdk/README.md#generate-a-scoped-relay).
Use a direct database connection for LISTEN, with TLS for Neon. Set
`ANDROMEDUS_REALTIME_URL` to your Worker origin plus `/scoped` and run the relay
as a separate process. Pass the backend project and secret key to that process.
The [dedicated Worker](../runtime/README.md#dedicated-scoped-realtime-worker)
is an alternative with the scoped routes at its root.
