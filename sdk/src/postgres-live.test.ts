import { describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCli } from "./cli.js";
import {
  createPostgresLive,
  createPostgresOutboxRelay,
  type CdcIngestInput,
  type CdcIngestResult,
  type PostgresLiveServer,
  type PostgresQueryExecutor,
} from "./postgres.js";
import { openPostgres, runPostgresCommand, type PostgresCliSession } from "./postgres-cli.js";
import { applyRowChange, isRowChangeEvent, type RowChangeEvent } from "./row-change.js";

type Published = { topic: string; event: string; payload?: unknown };

function fakeLive(opts: { dedupe?: boolean; failPublishOnce?: boolean } = {}) {
  const ingests: CdcIngestInput[] = [];
  const batches: Published[][] = [];
  const seenKeys = new Set<string>();
  let failNext = opts.failPublishOnce === true;
  const live: PostgresLiveServer = {
    cdc: {
      async ingest(input): Promise<CdcIngestResult> {
        ingests.push(input);
        if (opts.dedupe && input.idempotencyKey && seenKeys.has(input.idempotencyKey)) {
          return { accepted: 0, deduplicated: true };
        }
        if (input.idempotencyKey) seenKeys.add(input.idempotencyKey);
        return { accepted: input.changes.length };
      },
    },
    async publishBatch(items) {
      if (failNext) {
        failNext = false;
        throw new Error("publish unavailable");
      }
      batches.push([...items]);
      return { delivered: items.length, results: [] };
    },
  };
  return { live, ingests, batches, published: () => batches.flat() };
}

describe("createPostgresLive", () => {
  test("routes committed changes to topics, projects rows and still ingests unrouted tables", async () => {
    const { live, ingests, published } = fakeLive();
    const pg = createPostgresLive({
      live,
      routes: {
        todos: {
          topics: (c) =>
            [c.before?.list_id, c.after?.list_id]
              .filter((v) => v !== undefined && v !== null)
              .map((id) => `todos:list:${id}`),
          row: ({ secret: _secret, ...row }) => row,
        },
      },
    });

    const res = await pg.publish([
      { table: "todos", op: "update", before: { id: 1, list_id: "a", secret: "x" }, after: { id: 1, list_id: "b", secret: "x" } },
      { table: "audit_log", op: "insert", row: { id: "e1" } },
    ]);

    expect(res).toEqual({ changes: 2, ingested: 2, deduplicated: false, published: 2 });
    expect(ingests).toHaveLength(1);
    expect(ingests[0]!.source).toBe("postgres_push");
    expect(ingests[0]!.changes.map((c) => c.table)).toEqual(["todos", "audit_log"]);
    expect(ingests[0]!.changes[0]!.before).toEqual({ id: 1, list_id: "a" });
    expect(ingests[0]!.changes[0]!.after).toEqual({ id: 1, list_id: "b" });
    const items = published();
    expect(items.map((i) => i.topic)).toEqual(["todos:list:a", "todos:list:b"]);
    const payload = items[0]!.payload as RowChangeEvent;
    expect(items[0]!.event).toBe("row.change");
    expect(payload).toMatchObject({ table: "todos", op: "update", id: "1", row: { id: 1, list_id: "b" } });
    expect(payload.row).not.toHaveProperty("secret");
    expect(payload).not.toHaveProperty("before");
    expect(isRowChangeEvent(payload)).toBe(true);
  });

  test("deletes publish a null row and before images only when requested", async () => {
    const { live, published } = fakeLive();
    const pg = createPostgresLive({ live, includeBefore: true, routes: { todos: () => "todos" } });
    await pg.publish({ table: "todos", op: "delete", row: { id: "t1", title: "old" } });
    expect(published()[0]!.payload).toMatchObject({ op: "delete", id: "t1", row: null, before: { id: "t1", title: "old" } });
  });

  test("chunks topic messages at 100 and ingest batches at 500, keeping idempotency keys distinct", async () => {
    const { live, ingests, batches } = fakeLive();
    const pg = createPostgresLive({ live, routes: { items: (c) => [`a:${c.id}`, `b:${c.id}`] } });
    const changes = Array.from({ length: 600 }, (_, i) => ({ table: "items", op: "insert" as const, row: { id: i } }));
    const res = await pg.publish(changes, { idempotencyKey: "req_1" });
    expect(res.published).toBe(1200);
    expect(batches.map((b) => b.length)).toEqual(Array(12).fill(100));
    expect(ingests.map((i) => i.changes.length)).toEqual([500, 100]);
    expect(ingests.map((i) => i.idempotencyKey)).toEqual(["req_1#0", "req_1#1"]);
  });

  test("ingest: false publishes topics only", async () => {
    const { live, ingests, published } = fakeLive();
    const pg = createPostgresLive({ live: { publishBatch: live.publishBatch }, ingest: false, routes: { t: () => "t" } });
    const res = await pg.publish({ table: "t", op: "insert", id: 7, row: { title: "x" } });
    expect(res).toMatchObject({ ingested: 0, published: 1 });
    expect(ingests).toHaveLength(0);
    expect(published()[0]!.payload).toMatchObject({ id: "7" });
  });

  test("rejects changes without an id, a row, or a valid table", async () => {
    const { live } = fakeLive();
    const pg = createPostgresLive({ live });
    await expect(pg.publish({ table: "t", op: "insert", row: { title: "no id" } })).rejects.toThrow(/needs an id/);
    await expect(pg.publish({ table: "t", op: "update", id: "1" })).rejects.toThrow(/committed row/);
    await expect(pg.publish({ table: "bad name", op: "insert", id: "1", row: {} })).rejects.toThrow(/Invalid Postgres table/);
    expect(() => createPostgresLive({ live: { publishBatch: live.publishBatch } })).toThrow(/ingest: false/);
    expect(() => createPostgresLive({ live })).not.toThrow();
    expect(() => createPostgresLive({ live }).relay()).toThrow(/requires `db`/);
  });

  test("relay retries fan-out after a failed publish even when ingestion was deduplicated", async () => {
    const { live, ingests, published } = fakeLive({ dedupe: true, failPublishOnce: true });
    const rows = [
      { seq: 1, table_name: "todos", op: "insert", row_id: "1", before_json: null, after_json: { id: "1" }, created_at: new Date().toISOString(), published_at: null as string | null },
    ];
    const db: PostgresQueryExecutor = {
      async query(sql: string, params?: readonly unknown[]) {
        if (/^\s*SELECT/i.test(sql)) return { rows: rows.filter((r) => r.published_at === null) } as never;
        if (/^\s*UPDATE/i.test(sql)) {
          const seqs = new Set((params?.[0] as number[]).map(Number));
          for (const r of rows) if (seqs.has(r.seq)) r.published_at = "now";
        }
        return { rows: [] } as never;
      },
    };
    const relay = createPostgresLive({ live, db, routes: { todos: () => "todos" } }).relay();
    await expect(relay.flushOnce()).rejects.toThrow("publish unavailable");
    expect(rows[0]!.published_at).toBeNull();
    const second = await relay.flushOnce();
    expect(second).toMatchObject({ processed: 1, deduplicated: true, idempotencyKey: "pg_outbox:1-1" });
    expect(ingests).toHaveLength(2);
    expect(published().map((p) => p.topic)).toEqual(["todos"]);
    expect(rows[0]!.published_at).toBe("now");
  });

  test("outbox relay names non-contiguous batches by their members", async () => {
    const keys: string[] = [];
    let call = 0;
    const db: PostgresQueryExecutor = {
      async query(sql: string) {
        if (/^\s*SELECT/i.test(sql)) {
          call += 1;
          const seqs = call === 1 ? [4, 6] : call === 2 ? [4, 5, 6] : [];
          return {
            rows: seqs.map((seq) => ({ seq, table_name: "t", op: "insert", row_id: String(seq), before_json: null, after_json: { id: seq } })),
          } as never;
        }
        return { rows: [] } as never;
      },
    };
    const relay = createPostgresOutboxRelay({
      db,
      target: { ingest: async (input) => { keys.push(input.idempotencyKey!); return { accepted: input.changes.length }; } },
    });
    await relay.flushOnce();
    await relay.flushOnce();
    expect(keys[0]).toMatch(/^pg_outbox:4-6:[0-9a-f]{16}$/);
    expect(keys[1]).toBe("pg_outbox:4-6");
  });
});

describe("applyRowChange", () => {
  const event = (op: RowChangeEvent["op"], row: Record<string, unknown> | null, id = "1"): RowChangeEvent => ({
    table: "todos", op, id, row, ts: 1,
  });

  test("upserts idempotently, removes deletes and rows that left the list", () => {
    const belongs = (r: { list: string }) => r.list === "a";
    let list: Array<{ id: string; list: string; title?: string }> = [{ id: "0", list: "a" }];
    list = applyRowChange(list, event("insert", { id: "1", list: "a", title: "x" }), { belongs })!;
    list = applyRowChange(list, event("insert", { id: "1", list: "a", title: "x" }), { belongs })!;
    expect(list.map((r) => r.id)).toEqual(["0", "1"]);
    list = applyRowChange(list, event("update", { id: "1", list: "a", title: "y" }), { belongs })!;
    expect(list[1]!.title).toBe("y");
    list = applyRowChange(list, event("update", { id: "1", list: "b" }), { belongs })!;
    expect(list.map((r) => r.id)).toEqual(["0"]);
    list = applyRowChange(list, event("delete", null, "0"))!;
    expect(list).toEqual([]);
  });

  test("returns undefined for other tables, missing caches or foreign payloads", () => {
    expect(applyRowChange(undefined, event("insert", { id: "1" }))).toBeUndefined();
    expect(applyRowChange([], { hello: "world" })).toBeUndefined();
    expect(applyRowChange([], event("insert", { id: "1" }), { table: "other" })).toBeUndefined();
  });

  test("sorts and uses a custom id column", () => {
    const list = [{ key: 2 }, { key: 9 }];
    const next = applyRowChange(list, { table: "t", op: "insert", id: "5", row: { key: 5 }, ts: 1 }, {
      idKey: "key",
      sort: (a, b) => a.key - b.key,
    });
    expect(next!.map((r) => r.key)).toEqual([2, 5, 9]);
  });

  test("ignores changes older than the cached row when a version is given", () => {
    const at = (title: string, updated_at: string) => ({ id: "1", list: "a", title, updated_at });
    let list: Array<Record<string, unknown>> = [at("new", "2026-12-21T12:00:02Z")];
    const late = { table: "todos", op: "update", id: "1", row: at("old", "2026-12-21T12:00:01Z"), ts: 1 };
    expect(applyRowChange(list, late, { version: "updated_at" })).toBe(list);
    // Without a version the latest event to arrive wins.
    expect(applyRowChange(list, late)![0]!.title).toBe("old");
    const newer = { ...late, row: at("newer", "2026-12-21T12:00:03Z") };
    list = applyRowChange(list, newer, { version: (row) => row.updated_at as string })!;
    expect(list[0]!.title).toBe("newer");
    // An older update that moves the row out of this list does not remove the newer row.
    const movedEarlier = { ...late, row: { ...at("old", "2026-12-21T12:00:00Z"), list: "b" } };
    const belongs = (row: Record<string, unknown>) => row.list === "a";
    expect(applyRowChange(list, movedEarlier, { version: "updated_at", belongs })).toBe(list);
  });
});

function cliIo(cwd: string, env: Record<string, string | undefined> = {}) {
  const out: string[] = [];
  const err: string[] = [];
  return { out, err, io: { stdout: (l: string) => out.push(l), stderr: (l: string) => err.push(l), cwd, env } };
}

function fakeSession(log: string[], opts: { failOn?: RegExp; listen?: boolean } = {}): PostgresCliSession {
  return {
    driver: "fake",
    dedicated: true,
    closed: new Promise(() => {}),
    async query(sql: string) {
      log.push(sql);
      if (opts.failOn?.test(sql)) throw new Error("relation failed for postgres://u:hunter22@db.example.com/app");
      return { rows: [] };
    },
    ...(opts.listen ? { listen: async (channel: string) => { log.push("LISTEN " + channel); } } : {}),
    async close() {
      log.push("CLOSE");
    },
  };
}

describe("andromedus postgres CLI", () => {
  test("setup prints idempotent SQL with triggers and warns without tables", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-pg-setup-"));
    try {
      const a = cliIo(cwd);
      expect(await runCli(["postgres", "setup", "--tables", "todos,lists"], a.io)).toBe(0);
      const sql = a.out.join("\n");
      expect(sql).toContain('CREATE TABLE IF NOT EXISTS "public"."_andromedus_outbox"');
      expect(sql).toContain("CREATE OR REPLACE FUNCTION");
      expect(sql).toContain('DROP TRIGGER IF EXISTS "andromedus_outbox_todos" ON "public"."todos"');
      expect(sql).toContain('ON "public"."lists"');

      const b = cliIo(cwd);
      expect(await runCli(["postgres", "setup", "--out", "cdc.sql"], b.io)).toBe(0);
      expect(readFileSync(join(cwd, "cdc.sql"), "utf8")).not.toContain("CREATE TRIGGER");
      expect(b.err.join("\n")).toContain("No --tables given");
      expect(await runCli(["postgres", "setup", "--out", "cdc.sql"], cliIo(cwd).io)).toBe(1);

      const c = cliIo(cwd);
      expect(await runCli(["postgres", "setup", "--tables", "bad-name"], c.io)).toBe(1);
      expect(c.err.join("\n")).toContain("Invalid table name");
      const d = cliIo(cwd);
      expect(await runCli(["postgres", "setup", "--apply", "--tables", "todos"], d.io)).toBe(1);
      expect(d.err.join("\n")).toContain("Set DATABASE_URL");
      const e = cliIo(cwd);
      expect(await runCli(["postgres", "nope"], e.io)).toBe(1);
      expect(e.err.join("\n")).toContain("Usage: andromedus postgres scaffold|setup|relay");
    } finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  });

  test("setup --apply runs one transaction and redacts credentials from errors", async () => {
    const url = "postgres://u:hunter22@db.example.com/app";
    const log: string[] = [];
    const ok = cliIo("/tmp", { DATABASE_URL: url });
    expect(await runPostgresCommand("setup", { tables: "todos", apply: true }, ok.io, false, { open: async () => fakeSession(log) })).toBe(0);
    expect(log[0]).toBe("BEGIN");
    expect(log.at(-2)).toBe("COMMIT");
    expect(log.at(-1)).toBe("CLOSE");
    expect(ok.out.join("\n")).toContain("with triggers on todos");

    const failLog: string[] = [];
    const bad = cliIo("/tmp", { DATABASE_URL: url });
    const run = runPostgresCommand("setup", { tables: "todos", apply: true }, bad.io, false, {
      open: async () => fakeSession(failLog, { failOn: /CREATE TRIGGER/ }),
    });
    await expect(run).rejects.toThrow(/Postgres setup failed/);
    await run.catch((error: Error) => {
      expect(error.message).not.toContain("hunter22");
      expect(error.message).not.toContain(url);
    });
    expect(failLog).toContain("ROLLBACK");
    expect(failLog).not.toContain("COMMIT");
  });

  test("relay listens, loads routes from a module and stops cleanly", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-pg-relay-"));
    try {
      writeFileSync(
        join(cwd, "routes.mjs"),
        "export default { routes: { todos: (c) => `todos:${c.after?.list_id}` }, includeBefore: false };\n",
      );
      const log: string[] = [];
      const { live } = fakeLive();
      const { io, out } = cliIo(cwd, { DATABASE_URL: "postgres://localhost/app" });
      const code = await runPostgresCommand("relay", { routes: "routes.mjs", interval: "50" }, io, false, {
        open: async () => fakeSession(log, { listen: true }),
        server: () => live,
        waitForShutdown: () => new Promise((r) => setTimeout(r, 120)),
      });
      expect(code).toBe(0);
      expect(log).toContain("LISTEN andromedus_changes");
      expect(log.some((q) => q.includes('FROM "public"."_andromedus_outbox"'))).toBe(true);
      expect(out.join("\n")).toContain("Relay stopped");
      expect(log.at(-1)).toBe("CLOSE");
      await expect(
        runPostgresCommand("relay", { routes: "missing.mjs" }, io, false, { server: () => live }),
      ).rejects.toThrow(/Routes file not found/);
    } finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  });

  test("relay reconnects, restores LISTEN, and stops without reopening", async () => {
    const { live } = fakeLive();
    const { io, err } = cliIo("/tmp", { DATABASE_URL: "postgres://localhost/app" });
    const log: string[] = [];
    let opens = 0;
    let shutdown!: () => void;
    const code = await runPostgresCommand("relay", {}, io, false, {
      waitForShutdown: () => new Promise(resolve => { shutdown = resolve; }),
      open: async () => {
        const session = fakeSession(log, { listen: true });
        if (++opens === 1) session.closed = Promise.resolve(new Error("terminated"));
        else setTimeout(shutdown, 30);
        return session;
      }, server: () => live,
    });
    expect(code).toBe(0);
    expect(log.filter(x => x.startsWith("LISTEN"))).toHaveLength(2);
    expect(log.filter(x => x === "CLOSE")).toHaveLength(2);
    expect(err.join("\n")).toContain("connection lost");
  });
});

// Real Postgres: ANDROMEDUS_TEST_DATABASE_URL=postgres://... bun test src/postgres-live.test.ts
const realUrl = process.env.ANDROMEDUS_TEST_DATABASE_URL;
describe.skipIf(!realUrl)("postgres outbox against a real database", () => {
  test("setup twice, commit one write, roll one back: only the committed change is relayed", async () => {
    const url = realUrl!;
    const io = cliIo(process.cwd(), { DATABASE_URL: url });
    const admin = await openPostgres(url, process.cwd());
    try {
      await admin.query("DROP TABLE IF EXISTS live_todos");
      await admin.query('DROP TABLE IF EXISTS "_andromedus_outbox"');
      await admin.query("CREATE TABLE live_todos (id text PRIMARY KEY, list_id text NOT NULL, title text NOT NULL)");
      expect(await runPostgresCommand("setup", { tables: "live_todos", apply: true }, io.io, false)).toBe(0);
      expect(await runPostgresCommand("setup", { tables: "live_todos", apply: true }, io.io, false)).toBe(0);

      await admin.query("BEGIN");
      await admin.query("INSERT INTO live_todos VALUES ('t1', 'a', 'kept')");
      await admin.query("COMMIT");
      await admin.query("BEGIN");
      await admin.query("INSERT INTO live_todos VALUES ('t2', 'a', 'discarded')");
      await admin.query("ROLLBACK");

      const { live, ingests, published } = fakeLive();
      const relay = createPostgresLive({ live, db: admin, routes: { live_todos: (c) => `todos:${c.after?.list_id}` } }).relay({
        useTransaction: admin.dedicated,
      });
      const first = await relay.flushOnce();
      expect(first.processed).toBe(1);
      expect(ingests[0]!.changes.map((c) => c.id)).toEqual(["t1"]);
      expect(published()).toHaveLength(1);
      expect(published()[0]).toMatchObject({ topic: "todos:a", payload: { id: "t1", row: { title: "kept" } } });
      expect((await relay.flushOnce()).processed).toBe(0);
    } finally {
      await admin.query("DROP TABLE IF EXISTS live_todos").catch(() => {});
      await admin.query('DROP TABLE IF EXISTS "_andromedus_outbox"').catch(() => {});
      await admin.close();
    }
  });
});
