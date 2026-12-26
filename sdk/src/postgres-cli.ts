// `andromedus postgres setup` and `andromedus postgres relay`.
// Uses the application's `pg` driver when installed (LISTEN wakeups), otherwise
// Bun's built-in SQL client (polling). The SDK itself keeps zero dependencies.
import { existsSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { scaffoldScopedRelay } from "./scoped-starter.js";
import type { CliIo } from "./cli.js";
import {
  attachPostgresOutboxTriggersSql,
  createPostgresLive,
  generatePostgresOutboxSql,
  type PostgresLiveRoutes,
  type PostgresLiveServer,
  type PostgresQueryExecutor,
} from "./postgres.js";

const IDENTIFIER = /^[A-Za-z_][A-Za-z_0-9]{0,62}$/;
const NOTIFY_CHANNEL = "andromedus_changes";
const DEFAULT_PRUNE_AFTER_MS = 24 * 60 * 60 * 1000;
const PRUNE_EVERY_MS = 10 * 60 * 1000;

/** One Postgres connection used by the CLI. */
export interface PostgresCliSession extends PostgresQueryExecutor {
  /** Name of the driver, for logs. */
  driver: string;
  /** True when every query runs on the same connection (allows BEGIN ... COMMIT). */
  dedicated: boolean;
  /** Subscribe to NOTIFY on a channel, when the driver supports it. */
  listen?: (channel: string, onNotify: () => void) => Promise<void>;
  /** Resolves with an error when the connection is lost. */
  closed: Promise<Error>;
  close(): Promise<void>;
}

export interface PostgresCliDeps {
  open?: (url: string, cwd: string) => Promise<PostgresCliSession>;
  server?: () => PostgresLiveServer;
  waitForShutdown?: (signal?: AbortSignal) => Promise<void>;
}

type Flags = Record<string, string | boolean>;

function option(flags: Flags, key: string, fallback?: string): string | undefined {
  const value = flags[key];
  if (value === undefined) return fallback;
  if (typeof value !== "string" || !value.trim()) throw new Error("--" + key + " requires a value.");
  return value.trim();
}

function positiveInt(flags: Flags, key: string, fallback: number): number {
  const raw = option(flags, key);
  if (raw === undefined) return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n <= 0) throw new Error("--" + key + " must be a positive integer.");
  return n;
}

function databaseUrl(flags: Flags, io: CliIo): { env: string; url: string } {
  const env = option(flags, "env", "DATABASE_URL")!;
  if (!IDENTIFIER.test(env)) throw new Error("--env must name a variable containing a PostgreSQL URL.");
  const url = io.env[env];
  if (!url || !/^postgres(ql)?:\/\//.test(url)) throw new Error("Set " + env + " to a PostgreSQL connection URL.");
  return { env, url };
}

function pgSchema(flags: Flags): string {
  const schema = option(flags, "schema", "public")!;
  if (!IDENTIFIER.test(schema) || /^(pg_|information_schema$)/i.test(schema)) {
    throw new Error("Invalid application schema.");
  }
  return schema;
}

/** Driver errors can echo parts of the connection URL; strip them before printing. */
function redact(error: unknown, url: string): string {
  let message = error instanceof Error ? error.message : String(error);
  const secrets = new Set<string>([url]);
  try {
    const parsed = new URL(url);
    if (parsed.password) secrets.add(decodeURIComponent(parsed.password)).add(parsed.password);
    if (parsed.username) secrets.add(decodeURIComponent(parsed.username));
  } catch {
    // Unparseable URLs are still redacted whole.
  }
  for (const secret of secrets) {
    if (secret.length >= 3) message = message.split(secret).join("***");
  }
  return message.slice(0, 500);
}

/** Bun's SQL client binds arrays inconsistently; send Postgres array literals instead. */
function toPgArrayLiteral(values: readonly unknown[]): string {
  return "{" + values.map((v) => (typeof v === "number" || typeof v === "bigint" ? String(v) : JSON.stringify(String(v)))).join(",") + "}";
}

export async function openPostgres(url: string, cwd: string): Promise<PostgresCliSession> {
  let pg: { Client: new (config: Record<string, unknown>) => any } | undefined;
  try {
    pg = createRequire(join(cwd, "package.json"))("pg");
  } catch {
    pg = undefined;
  }
  if (pg?.Client) {
    const client = new pg.Client({ connectionString: url, connectionTimeoutMillis: 10_000 });
    let lost: (error: Error) => void = () => {};
    const closed = new Promise<Error>((r) => (lost = r));
    let ending = false;
    client.on("error", (error: Error) => lost(error));
    client.on("end", () => {
      if (!ending) lost(new Error("Postgres connection ended."));
    });
    await client.connect();
    return {
      driver: "pg",
      dedicated: true,
      closed,
      async query(sql, params) {
        return client.query(sql, params ? [...params] : undefined);
      },
      async listen(channel, onNotify) {
        client.on("notification", (msg: { channel: string }) => {
          if (msg.channel === channel) onNotify();
        });
        await client.query(`LISTEN "${channel}"`);
      },
      async close() {
        ending = true;
        await client.end().catch(() => {});
      },
    };
  }
  if (typeof Bun !== "undefined" && Bun.SQL) {
    const db = new Bun.SQL(url, { max: 1, connectionTimeout: 10 });
    const reserved = typeof (db as any).reserve === "function" ? await (db as any).reserve() : null;
    const conn = reserved ?? db;
    return {
      driver: "bun",
      dedicated: reserved !== null,
      closed: new Promise<Error>(() => {}),
      async query(sql, params) {
        const bound = (params ?? []).map((p) => (Array.isArray(p) ? toPgArrayLiteral(p) : p));
        const rows = await conn.unsafe(sql, bound);
        return [...rows];
      },
      async close() {
        try {
          reserved?.release?.();
        } catch {
          // Closing the pool below releases it too.
        }
        await db.close({ timeout: 1 });
      },
    };
  }
  throw new Error("No Postgres driver found. Install pg in this project (npm i pg) or run with Bun.");
}

function setupStatements(flags: Flags): { schema: string; tables: string[]; statements: string[] } {
  const schema = pgSchema(flags);
  const tablesRaw = option(flags, "tables");
  const tables = tablesRaw === undefined ? [] : [...new Set(tablesRaw.split(",").map((t) => t.trim()).filter(Boolean))];
  if (tablesRaw !== undefined && tables.length === 0) throw new Error("--tables requires at least one table name.");
  for (const table of tables) {
    if (!IDENTIFIER.test(table)) throw new Error(`Invalid table name "${table}".`);
  }
  const idColumn = option(flags, "id-column");
  if (idColumn !== undefined && !IDENTIFIER.test(idColumn)) throw new Error("Invalid --id-column.");
  const statements = [
    ...generatePostgresOutboxSql({ schema, ...(idColumn ? { idColumn } : {}) }),
    ...(tables.length > 0 ? attachPostgresOutboxTriggersSql(tables, { schema }) : []),
  ];
  return { schema, tables, statements };
}

async function runSetup(flags: Flags, io: CliIo, asJson: boolean, deps: PostgresCliDeps): Promise<number> {
  const { schema, tables, statements } = setupStatements(flags);
  const sql = statements.map((s) => s + ";").join("\n\n") + "\n";
  const out = option(flags, "out");
  const apply = flags.apply === true;

  if (out !== undefined) {
    const path = resolve(io.cwd, out);
    if (existsSync(path) && flags.force !== true) throw new Error("Refusing to overwrite " + path + ". Pass --force.");
    writeFileSync(path, sql, "utf8");
  }

  if (apply) {
    const { url } = databaseUrl(flags, io);
    const open = deps.open ?? openPostgres;
    let session: PostgresCliSession;
    try {
      session = await open(url, io.cwd);
    } catch (error) {
      throw new Error("Could not connect to Postgres: " + redact(error, url));
    }
    try {
      // One transaction: either the outbox and every trigger exist, or nothing changed.
      // Every statement is idempotent, so running setup again is safe.
      if (session.dedicated) await session.query("BEGIN");
      for (const statement of statements) await session.query(statement);
      if (session.dedicated) await session.query("COMMIT");
    } catch (error) {
      if (session.dedicated) await session.query("ROLLBACK").catch(() => {});
      throw new Error("Postgres setup failed: " + redact(error, url));
    } finally {
      await session.close();
    }
  }

  if (asJson) {
    io.stdout(JSON.stringify({ ok: true, applied: apply, schema, tables, statements: statements.length, ...(out ? { out: resolve(io.cwd, out) } : {}), ...(!apply && !out ? { sql } : {}) }, null, 2));
    return 0;
  }
  if (!apply && out === undefined) io.stdout(sql);
  if (out !== undefined) io.stdout("Wrote change capture SQL to " + resolve(io.cwd, out));
  if (apply) {
    io.stdout(
      "Installed the Andromedus outbox in " + schema + (tables.length ? " with triggers on " + tables.join(", ") : "") + ".",
    );
  }
  if (tables.length === 0) {
    io.stderr("No --tables given: only the outbox and trigger function were included. Add --tables to capture changes.");
  }
  if (apply) io.stderr("Triggers copy whole rows into the outbox. Remove private columns in your relay routes.");
  return 0;
}

interface RoutesModule {
  routes: PostgresLiveRoutes;
  event?: string;
  includeBefore?: boolean;
}

async function loadRoutes(path: string, cwd: string): Promise<RoutesModule> {
  const file = resolve(cwd, path);
  if (!existsSync(file)) throw new Error("Routes file not found: " + file);
  const mod = (await import(pathToFileURL(file).href)) as Record<string, unknown>;
  const value = (mod.default ?? mod) as Record<string, unknown>;
  if (!value || typeof value !== "object") throw new Error("The routes file must export an object.");
  if (value.routes && typeof value.routes === "object") {
    return {
      routes: value.routes as PostgresLiveRoutes,
      ...(typeof value.event === "string" ? { event: value.event } : {}),
      ...(typeof value.includeBefore === "boolean" ? { includeBefore: value.includeBefore } : {}),
    };
  }
  const routes: Record<string, unknown> = {};
  for (const [key, entry] of Object.entries(value)) {
    if (key !== "default" && entry !== undefined) routes[key] = entry;
  }
  return { routes: routes as PostgresLiveRoutes };
}

async function runRelay(flags: Flags, io: CliIo, deps: PostgresCliDeps): Promise<number> {
  const { url } = databaseUrl(flags, io);
  const schema = pgSchema(flags);
  const batchSize = positiveInt(flags, "batch-size", 200);
  const pruneAfter = flags["prune-after"] === undefined ? DEFAULT_PRUNE_AFTER_MS : positiveInt(flags, "prune-after", DEFAULT_PRUNE_AFTER_MS);
  const routesPath = option(flags, "routes");
  const routes = routesPath ? await loadRoutes(routesPath, io.cwd) : { routes: {} };
  if (!deps.server) throw new Error("Relay needs Andromedus server credentials.");
  const live = deps.server();

  const open = deps.open ?? openPostgres;
  let session: PostgresCliSession;
  try {
    session = await open(url, io.cwd);
  } catch (error) {
    throw new Error("Could not connect to Postgres: " + redact(error, url));
  }

  const listening = Boolean(session.listen);
  const pollIntervalMs = positiveInt(flags, "interval", listening ? 10_000 : 1_000);
  const pg = createPostgresLive({
    live,
    db: session,
    routes: routes.routes,
    ...(routes.event ? { event: routes.event } : {}),
    ...(routes.includeBefore !== undefined ? { includeBefore: routes.includeBefore } : {}),
    ingest: flags["no-ingest"] !== true,
  });
  const relay = pg.relay({
    schema,
    batchSize,
    pollIntervalMs,
    useTransaction: session.dedicated,
    prunePublishedAfterMs: pruneAfter,
    pruneEveryMs: PRUNE_EVERY_MS,
    onBatch: (batch) => {
      if (batch.processed > 0) io.stdout(`Delivered ${batch.processed} change(s) through seq ${batch.lastSeq}.`);
    },
    onError: (error) => io.stderr("Relay error (will retry): " + redact(error, url)),
  });

  try {
    if (session.listen) await session.listen(NOTIFY_CHANNEL, () => relay.notify());
  } catch (error) {
    await session.close();
    throw new Error("Could not LISTEN for changes: " + redact(error, url));
  }
  relay.start();
  io.stdout(
    `Relaying ${schema} outbox changes with ${session.driver} (${listening ? "LISTEN + " : ""}poll every ${pollIntervalMs} ms). Press Ctrl+C to stop.`,
  );

  const waitForShutdown = deps.waitForShutdown ?? (async () => new Promise<void>(() => {}));
  const outcome = await Promise.race([
    waitForShutdown(io.signal).then(() => "stopped" as const),
    session.closed.then((error) => error),
  ]);
  relay.stop();
  await session.close();
  if (outcome === "stopped") {
    io.stdout("Relay stopped. Undelivered changes stay in the outbox for the next run.");
    return 0;
  }
  io.stderr("Postgres connection lost: " + redact(outcome, url) + ". Restart the relay; pending changes stay in the outbox.");
  return 1;
}

export async function runPostgresCommand(
  sub: string | undefined,
  flags: Flags,
  io: CliIo,
  asJson: boolean,
  deps: PostgresCliDeps = {},
): Promise<number> {
  if (sub === "scaffold") {
    if (flags.apply) throw new Error("Scaffolding only generates files. Review migration.sql before applying it.");
    const table = option(flags, "table");
    const tenantColumn = option(flags, "tenant-column");
    if (!table || !tenantColumn) throw new Error("Provide --table and --tenant-column.");
    const dir = scaffoldScopedRelay(io.cwd, option(flags, "dir") ?? "andromedus-relay", {
      schema: option(flags, "schema"), table, tenantColumn,
      prefix: option(flags, "prefix") ?? "team", suffix: option(flags, "suffix") ?? table,
    });
    io.stdout(asJson ? JSON.stringify({ ok: true, dir }) : "Created " + dir + ". Review migration.sql and follow README.md.");
    return 0;
  }
  if (sub === "setup") return runSetup(flags, io, asJson, deps);
  if (sub === "relay") return runRelay(flags, io, deps);
  throw new Error("Usage: andromedus postgres scaffold|setup|relay (see andromedus help).");
}
