import { mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { generateInvalidationSql, type InvalidationSource } from "./postgres-invalidations.js";

export function scaffoldScopedRelay(cwd: string, directory: string, source: InvalidationSource) {
  const migration = generateInvalidationSql(source);
  const dir = resolve(cwd, directory);
  // Exclusive creation even on repeated runs. Never replace an existing migration or copy credentials.
  mkdirSync(dir);
  const write = (name: string, content: string) => writeFileSync(join(dir, name), content, { flag: "wx" });
  write("migration.sql", "BEGIN;\n" + migration + "\nCOMMIT;\n");
  write("relay.mjs", `import pg from "pg";
import { createRealtimeOutboxRelay, flushInvalidations, pruneInvalidations } from "andromedus/postgres";

function required(name) {
  const value = process.env[name]?.trim();
  if (!value) throw new Error("Missing " + name);
  return value;
}

const connectionString = required("DIRECT_DATABASE_URL");
const schema = ${JSON.stringify(source.schema ?? "public")};
const config = {
  url: process.env.ANDROMEDUS_REALTIME_URL || "https://api.andromedus.dev/scoped",
  projectSlug: required("ANDROMEDUS_PROJECT"),
  serverKey: required("ANDROMEDUS_SECRET_KEY"),
};
const pool = new pg.Pool({ connectionString, max: 2, connectionTimeoutMillis: 10000 });
pool.on("error", () => console.warn("Idle Postgres connection closed"));
const relay = createRealtimeOutboxRelay({
  channel: "andromedus_invalidations",
  connectionString,
  createListenerClient: url => new pg.Client({ connectionString: url, keepAlive: true, connectionTimeoutMillis: 10000 }),
  async processBatch() {
    const client = await pool.connect();
    let discard = false;
    try {
      await client.query("BEGIN");
      const result = await flushInvalidations(client, { schema, config, timeoutMs: 3000 });
      await client.query("COMMIT");
      return result;
    } catch (error) {
      try { await client.query("ROLLBACK"); } catch { discard = true; }
      throw error;
    } finally {
      client.release(discard);
    }
  },
  prune: () => pruneInvalidations(pool, schema),
  log: message => console.warn(message),
});
// Keep this standalone process alive through database outages. SDK retry timers are unref'd.
const report = setInterval(() => {
  const { listenerConnected, reconnectCount, failedBatches, rowsPublished, topicsSent } = relay.stats;
  console.info(JSON.stringify({ listenerConnected, reconnectCount, failedBatches, rowsPublished, topicsSent }));
}, 60_000);
let stopping = false;
async function stop() {
  if (stopping) return;
  stopping = true;
  clearInterval(report);
  await relay.stop();
  await pool.end();
}
process.once("SIGINT", stop);
process.once("SIGTERM", stop);
await relay.start();
`);
  write("README.md", `# Postgres realtime relay

1. Install andromedus@^0.10.5 and pg in your server project. Use Node 18+.
2. Review migration.sql for ${source.schema ?? "public"}.${source.table}. The table must already exist.
   Writers need insert and sequence privileges on the outbox. Apply with your migration tool.
3. Set DIRECT_DATABASE_URL to your own direct Postgres URL or the Neon direct
   connection with TLS. LISTEN needs a persistent session. Keep credentials server-side.
4. Set ANDROMEDUS_PROJECT and ANDROMEDUS_SECRET_KEY from your claimed project.
   The default is managed scoped realtime. For a dedicated Worker, set ANDROMEDUS_REALTIME_URL.
5. Run node relay.mjs as a separate long-lived process. Commit a change and
   check for an invalidation on ${source.prefix}:<${source.tenantColumn}>:${source.suffix}.
   Use trusted tenant IDs. A rollback sends nothing. A tenant move notifies both tenants.

Subscribe using the same endpoint and a registered short-lived token for one tenant.
Authorize the read on your server each time. See the SDK README for grants and revocation.
`);
  return dir;
}
