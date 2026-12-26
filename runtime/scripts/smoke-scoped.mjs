// Node 22+. Build the sibling SDK first. Set TEST_PG_URL to a disposable loopback Postgres.
import { randomUUID, createHash } from "node:crypto";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { exercise } from "../../sdk/examples/scoped-postgres.mjs";

const connectionString = process.env.TEST_PG_URL;
if (new URL(connectionString).hostname !== "127.0.0.1") throw new Error("Use a disposable loopback database");
const { Client } = createRequire(process.cwd() + "/package.json")("pg");
const db = new Client({ connectionString });
const secretKey = randomUUID(), secret = randomUUID(), project = "trial";
const source = await build({
  stdin: { contents: `import {createScopedRealtimeWorker,ScopedRealtimeHub} from "./scoped-realtime";
    export {ScopedRealtimeHub};
    export default createScopedRealtimeWorker({ project: "trial", tenantPrefix: "team", shards: 3 });`,
    resolveDir: fileURLToPath(new URL("../src/", import.meta.url)), loader: "ts" },
  write: false, bundle: true, format: "esm", external: ["cloudflare:*"],
});
const mf = new Miniflare(convertV4MiniflareOptions({
  cf: false, script: source.outputFiles[0].text, modules: true, host: "127.0.0.1", port: 0,
  compatibilityDate: "2026-08-01", durableObjects: { LIVE_HUB: { className: "ScopedRealtimeHub", useSQLite: true } },
  bindings: {
    LIVE_DISABLE_HOSTED_FUNCTIONS: "true",
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([{
      id: "project-id", slug: project, status: "active", tier: "pro", unmetered: true,
      allowedOrigins: ["*"], signingSecret: secret,
      apiKeys: [{ id: "owner", role: "server", keyHash: createHash("sha256").update(secretKey).digest("hex") }],
      authConfig: { mode: "hs256", allowAnonymous: false, scopedTopicPrefixes: ["team:"] },
    }]),
  }, outboundService: () => { throw new Error("Unexpected outbound request"); },
}));
try {
  await db.connect();
  await exercise({ db, url: (await mf.ready).origin, project, secretKey, secret });
  console.log("Scoped Postgres smoke passed");
} finally {
  await db.end();
  await mf.dispose();
}
