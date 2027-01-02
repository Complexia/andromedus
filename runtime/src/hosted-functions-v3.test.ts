import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { FunctionDatabase, ReadCache, type SearchOperations } from "./function-db";
import {
  extractLockKeys,
  HostedFunctions,
  KeyLockManager,
  type FunctionTrace,
} from "./hosted-functions";
import { defaultRuntimeContext, type LiveSql } from "./hub-core";
import type { RowChange } from "./reactivity";
import type { SchemaSnapshot } from "./schema-sql";
import { LiveError } from "./types";

function createSqlite(): LiveSql {
  const db = new Database(":memory:");
  return {
    exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
      const stmt = db.query(query);
      if (stmt.columnNames.length > 0) {
        return stmt.all(...(params as never[])) as T[];
      }
      stmt.run(...(params as never[]));
      return [];
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

const noopSearch: SearchOperations = {
  search: () => ({ items: [], nextCursor: null, isDone: true, totalCount: 0, engine: "token" }),
  vector: () => ({ hits: [] }),
};

function makeTrace(): FunctionTrace {
  return {
    traceId: crypto.randomUUID(),
    readTables: [],
    writtenTables: [],
    sqlStatements: 0,
    rowsRead: 0,
    rowsWritten: 0,
    retries: 0,
    storageCalls: 0,
  };
}

interface MockEntrypoint {
  describe(): Promise<string>;
  plans?(): Promise<string>;
  run(
    input: Record<string, unknown>,
    database: (req: string) => string,
    storage: (req: string) => Promise<string>,
  ): Promise<string>;
}

function createHostedHarness(opts: {
  schema: SchemaSnapshot;
  entrypoint: MockEntrypoint;
  manifest: Record<string, unknown>;
  env?: Record<string, string>;
  maxPayload?: number;
  onSql?: (query: string) => void;
  onCommit?: (changes: RowChange[]) => void;
  beforeSave?: () => void;
  now?: () => number;
  context?: typeof defaultRuntimeContext;
}) {
  const baseSql = createSqlite();
  const sql: LiveSql = opts.onSql
    ? {
        exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
          opts.onSql!(query);
          return baseSql.exec<T>(query, ...params);
        },
        transactionSync: baseSql.transactionSync,
      }
    : baseSql;
  sql.exec(`CREATE TABLE IF NOT EXISTS _live_app_schema (id INTEGER PRIMARY KEY CHECK (id = 1), snapshot_json TEXT NOT NULL)`);
  sql.exec(`CREATE TABLE IF NOT EXISTS _live_app_manifest (id INTEGER PRIMARY KEY CHECK (id = 1), version TEXT NOT NULL, manifest_json TEXT NOT NULL)`);

  // Materialize tables + indexes from schema
  for (const table of opts.schema.tables) {
    const colDefs = [
      `"_id" TEXT PRIMARY KEY`,
      `"_creationTime" REAL NOT NULL`,
      ...table.columns.map((c) => `"${c.name}" ${c.sqlType === "BOOLEAN" ? "INTEGER" : c.sqlType}`),
    ];
    sql.exec(`CREATE TABLE "${table.name}" (${colDefs.join(", ")})`);
    for (const idx of table.indexes) {
      const fields = idx.fields.map((f) => `"${f}"`).join(", ");
      sql.exec(`CREATE INDEX "idx_${table.name}_${idx.name}" ON "${table.name}" (${fields})`);
    }
  }
  sql.exec("INSERT OR REPLACE INTO _live_app_schema (id, snapshot_json) VALUES (1, ?)", JSON.stringify(opts.schema));

  let activeManifest: Record<string, unknown> | null = null;
  let commitSeq = 0;
  let attemptsCharged = 0;
  const dirtySeq = new Map<string, number>();

  const loader = {
    get: () => ({
      getEntrypoint: () => opts.entrypoint,
    }),
  } as unknown as WorkerLoader;

  let hosted!: HostedFunctions;
  hosted = new HostedFunctions({
    context: opts.context ?? defaultRuntimeContext,
    sql,
    storage: async () => null,
    loader,
    projectId: () => "proj_v3_test",
    anonymous: () => false,
    manifest: () => activeManifest,
    applySchema: () => null,
    setManifest: (m, version) => {
      activeManifest = m;
      sql.exec(
        "INSERT OR REPLACE INTO _live_app_manifest (id, version, manifest_json) VALUES (1, ?, ?)",
        version,
        JSON.stringify(m),
      );
    },
    maxPayload: () => opts.maxPayload ?? 1024 * 1024,
    now: opts.now ?? (() => Date.now()),
    assertActive: () => {},
    charge: (kind) => {
      if (kind === "attempts") attemptsCharged++;
    },
    budget: () => {},
    search: noopSearch,
    read: (q, params) => sql.exec(q, ...params),
    commit: (db, save) => {
      const changes: RowChange[] = sql.transactionSync!(() => {
        const applied = db.apply();
        opts.beforeSave?.();
        save();
        return applied;
      });
      commitSeq++;
      const touched = new Set(changes.map((c) => c.table));
      for (const t of touched) dirtySeq.set(t, commitSeq);
      if (changes.length > 0) {
        hosted.changed(false, changes);
      }
      opts.onCommit?.(changes);
      return commitSeq;
    },
    latestSeq: (topic) => {
      const t = topic.replace("__fn:dirty:", "");
      return dirtySeq.get(t) ?? 0;
    },
    shard: async () => ({ id: "s", hub: "h", key: "k" }),
    stage: () => ({ id: "j" }),
    checkpoint: () => {},
    syncAlarm: async () => {},
    queueReload: () => () => {},
  });
  hosted.init();

  async function deploy() {
    await hosted.deploy({
      version: "v1",
      bundle: "export default class {}",
      manifest: { ...opts.manifest, version: "v1" },
      env: opts.env ?? {},
    });
  }

  return {
    sql,
    hosted,
    deploy,
    getAttemptsCharged: () => attemptsCharged,
  };
}

const benchSchema: SchemaSnapshot = {
  version: 1,
  tables: [
    {
      name: "counters",
      columns: [
        { name: "key", sqlType: "TEXT", optional: false, nullable: false },
        { name: "value", sqlType: "INTEGER", optional: false, nullable: false },
      ],
      indexes: [{ name: "by_key", fields: ["key"] }],
    },
    {
      name: "messages",
      columns: [
        { name: "room", sqlType: "TEXT", optional: false, nullable: false },
        { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
        { name: "author", sqlType: "TEXT", optional: false, nullable: false },
        { name: "body", sqlType: "TEXT", optional: false, nullable: false },
      ],
      indexes: [{ name: "by_room_seq", fields: ["room", "seq"] }],
    },
  ],
};

describe("hosted batched settlements", () => {
  async function fixture() {
    let now = 100;
    const context = { ...defaultRuntimeContext(), signingSecret: crypto.randomUUID() };
    let rollback = false;
    let afterRead: (() => Promise<unknown>) | undefined;
    const commits: RowChange[][] = [];
    const path = "game:save";
    const entrypoint: MockEntrypoint = {
      describe: async () => JSON.stringify([[path, "mutation", "public"]]),
      async run(input, db, storage) {
        const { room, mode, result, waitMs } = input.args as {
          room: string; mode: string; result: string; waitMs: number;
        };
        const actor = (input.user as { id: string }).id;
        if (mode === "register" || mode === "join") {
          const grant = await storage(JSON.stringify({ op: "sessionGrant", path, publicKey: actor.repeat(87) }));
          if (mode === "join")
            db(JSON.stringify({ op: "insert", table: "counters", value: { key: "join", value: 1 } }));
          return JSON.stringify({ value: JSON.parse(grant) });
        }
        // Each replay has its own authorization dependency.
        db(JSON.stringify({ op: "read", table: "counters", where: { _id: room }, limit: 1 }));
        if (mode.startsWith("signed")) {
          const { grants, slots } = input.args as { grants: unknown[]; slots: unknown[] };
          const verify = () => storage(JSON.stringify({ op: "sessionVerify", grants }));
          const collect = () => storage(JSON.stringify({
            op: "sessionCollect", group: mode === "signedWrong" ? "other" : "cup", waitMs, slots,
          }));
          if (mode !== "signedSkip") await verify();
          if (mode === "signedVerifyTwice") await verify();
          if (mode !== "signedEmpty") await collect();
          if (mode === "signedCollectTwice") await collect();
          if (mode === "signedEffects")
            db(JSON.stringify({ op: "insert", table: "counters", value: { key: "reward", value: 1 } }));
          return JSON.stringify({ value: "private" });
        }
        if (mode === "whole")
          db(JSON.stringify({ op: "read", table: "sessionReceipts", where: { _id: ":cup" }, limit: 1 }));
        const frame = JSON.parse(await storage(JSON.stringify({
          op: "sessionRead", batch: true, inline: true, expectedHub: "global", room,
        })));
        const interleave = afterRead;
        afterRead = undefined;
        if (interleave) await interleave();
        if (frame.slot) return JSON.stringify({ value: { status: "committed", results: frame.slot[1] } });
        const until = frame.data ? JSON.parse(frame.data).until : frame.now + 30_000;
        if (!frame.data) {
          const data = JSON.stringify({ actor, fingerprint: "a".repeat(64), until });
          return JSON.stringify({ value: { status: "pending" } }) + "\n" + JSON.stringify({ data, until });
        }
        if (mode === "write")
          db(JSON.stringify({ op: "insert", table: "counters", value: { key: "reward", value: 1 } }));
        if (mode === "extra")
          await storage(JSON.stringify({ op: "sessionWrite", data: "other", until }));
        return JSON.stringify({ value: { status: "committed", results: [result] } }) +
          "\n" + JSON.stringify({ data: null, until, waitMs });
      },
    };
    const h = createHostedHarness({
      entrypoint, now: () => now, context: () => context, maxPayload: 64 * 1024,
      schema: { version: 1, tables: [...benchSchema.tables, {
        name: "sessionReceipts", indexes: [],
        columns: [{ name: "checkpoint", sqlType: "TEXT", optional: false, nullable: false }],
      }] },
      manifest: { queries: [], mutations: [{ path, kind: "mutation", visibility: "public" }], actions: [] },
      onCommit: changes => commits.push(changes),
      beforeSave() { if (rollback) throw new LiveError("storage_quota_exceeded", "Storage full"); },
    });
    await h.deploy();
    const invoke = (room: string, id = "b", result = room, mode = "", waitMs = 20, trace = makeTrace()) =>
      h.hosted.invoke("mutation", { path, args: { room, mode, result, waitMs } }, { id }, false, "", trace);
    const vote = async (room: string) => expect((await invoke(room, "a")).value).toEqual({ status: "pending" });
    const keys = () => Promise.all(["x", "y"].map(async id => (await invoke("cup:0", id, "", "register")).value));
    const submit = (grants: unknown[], slots: unknown[], mode = "signed", trace = makeTrace(), waitMs = 20) =>
      h.hosted.invoke("mutation", { path, args: { room: "roster", group: "cup", mode, grants, slots, waitMs } },
        { id: "collector" }, false, "", trace);
    const page = (id = ":cup") => {
      const row = h.sql.exec<{checkpoint:string}>("SELECT checkpoint FROM sessionReceipts WHERE _id = ?", id)[0];
      return row ? JSON.parse(row.checkpoint) : [];
    };
    return { ...h, invoke, vote, commits, page, keys, submit, context,
      onNextRead: (fn: () => Promise<unknown>) => { afterRead = fn; },
      setTime: (n: number) => { now = n; },
      setRollback: (flag: boolean) => { rollback = flag; },
    };
  }

  function signed(slot: number, until = 20_000, result = "board") {
    return { slot, until, entry: ["b".repeat(64), [result]] };
  }

  test("key-only joins skip the transaction and ordinary join writes still commit", async () => {
    const { keys, invoke, commits, sql } = await fixture();
    await keys();
    expect(commits).toHaveLength(0);
    await invoke("cup:0", "x", "", "join");
    expect(commits).toHaveLength(1);
    expect(sql.exec("SELECT value FROM counters")).toEqual([{ value: 1 }]);
  });

  test("signed packets coalesce with ordinary votes, isolate slots and retry without writing", async () => {
    const { keys, submit, vote, invoke, page, commits } = await fixture();
    const pair = await keys();
    await vote("cup:3");
    const traces = [makeTrace(), makeTrace()];
    const [reply, plain] = await Promise.all([
      submit([...pair, null, null, ...pair], [signed(0), signed(1), signed(2)], "signed", traces[0]),
      invoke("cup:3", "b", "ordinary", "", 20, traces[1]),
    ]);
    expect(reply.value).toEqual({ committed: ["cup:0", "cup:2"], rejected: ["cup:1"] });
    expect(plain.value).toEqual({ status: "committed", results: ["ordinary"] });
    expect(page().map((e: unknown[]) => e?.[1] ?? null)).toEqual([["board"], null, ["board"], ["ordinary"]]);
    expect(commits).toHaveLength(1);
    expect(traces.reduce((sum, t) => sum + t.rowsWritten, 0)).toBe(1);
    const retry = await submit([...pair, ...pair], [signed(0), signed(2, 20_000, "different")]);
    expect(retry.value).toEqual({ committed: ["cup:0"], rejected: ["cup:2"] });
    expect(retry).toMatchObject({ invalidatedTables: [] });
    expect(commits).toHaveLength(1);
  });

  test("signed settlement cannot skip verification, mix effects, or fill slots without valid grants", async () => {
    const { keys, submit, sql, commits } = await fixture();
    const pair = await keys();
    for (const mode of ["signedSkip", "signedVerifyTwice", "signedCollectTwice", "signedWrong", "signedEmpty", "signedEffects"])
      await expect(submit(pair, [signed(0)], mode)).rejects.toThrow();
    await expect(submit(pair, [signed(0), signed(1)])).rejects.toThrow();
    await expect(submit([...pair, ...pair], [signed(0), signed(0)])).rejects.toThrow();
    await expect(submit(pair, [signed(256)])).rejects.toThrow();
    expect((await submit([pair[0], pair[0], ...pair, ...pair], [
      signed(0), signed(1, 100), signed(2, 90_101),
    ])).value).toEqual({ committed: [], rejected: ["cup:0", "cup:1", "cup:2"] });
    expect(commits).toHaveLength(0);
    expect(sql.exec("SELECT * FROM counters")).toHaveLength(0);
  });

  test("signed slots recheck deadlines, membership, deployment and signing policy at flush", async () => {
    const { keys, submit, page, setTime, context, hosted } = await fixture();
    const pair = await keys();
    const pending = submit([...pair, ...pair], [signed(1, 500), signed(2)]);
    await Bun.sleep(2);
    setTime(500);
    expect((await pending).value).toEqual({ committed: ["cup:2"], rejected: ["cup:1"] });
    const failPending = async (change: () => void) => {
      const next = expect(submit(pair, [signed(1)], "signed", makeTrace(), 40)).rejects.toMatchObject({ code: "conflict" });
      await Bun.sleep(2);
      change();
      await next;
      expect(page()[1]).toBeNull();
    };
    await failPending(() => hosted.changed(false, [{ table: "counters", id: "roster", op: "insert", before: null,
      after: { _id: "roster" }, decoded: true, source: "function" }]));
    await failPending(() => hosted.changed(true));
    await failPending(() => { context.signingSecret = crypto.randomUUID(); });
    expect((await submit(pair, [signed(1)])).value).toEqual({ committed: [], rejected: ["cup:1"] });
  });

  test("a failed signed checkpoint acknowledges nothing until a successful retry", async () => {
    const { keys, submit, setRollback, page, commits } = await fixture();
    const pair = await keys();
    setRollback(true);
    await expect(submit(pair, [signed(5)])).rejects.toMatchObject({ code: "storage_quota_exceeded" });
    expect(page()).toEqual([]);
    setRollback(false);
    expect((await submit(pair, [signed(5)])).value).toEqual({ committed: ["cup:5"], rejected: [] });
    expect(commits).toHaveLength(1);
  });

  test("another slot can finish mid-replay without a retry, but explicit whole-row and own-slot reads are fenced", async () => {
    const { onNextRead, vote, invoke, getAttemptsCharged, page } = await fixture();
    await vote("cup:0");
    await vote("cup:1");
    await vote("cup:2");
    const attempts = getAttemptsCharged();
    onNextRead(() => invoke("cup:1"));
    await invoke("cup:0");
    expect(getAttemptsCharged() - attempts).toBe(2);
    expect(page().map((item: unknown[]) => item[1])).toEqual([["cup:0"], ["cup:1"]]);
    const whole = makeTrace();
    onNextRead(() => invoke("cup:2"));
    await invoke("cup:0", "a", "cup:0", "whole", 20, whole);
    expect(whole.retries).toBe(1);
    const own = makeTrace();
    onNextRead(async () => {
      await vote("cup:3");
      await invoke("cup:3");
    });
    const result = await invoke("cup:3", "a", "cup:3", "", 20, own);
    expect(own.retries).toBe(1);
    expect(result.value).toEqual({ status: "committed", results: ["cup:3"] });
  });

  test("joins distinct rooms and duplicate finals without sharing answers or accounting a write twice", async () => {
    const { invoke, vote, page, commits, hosted } = await fixture();
    const ids = Array.from({ length: 40 }, (_, i) => "cup:" + i);
    await Promise.all(ids.map(vote));
    const traces = [...ids, ids[0]!].map(() => makeTrace());
    const replies = await Promise.all([...ids, ids[0]!].map((room, i) => invoke(room, "b", room, "", 20, traces[i])));
    expect(new Set(replies.map(r => "commitSeq" in r ? r.commitSeq : null)).size).toBe(1);
    expect(commits).toHaveLength(1);
    expect(commits[0]).toHaveLength(1);
    expect(traces.reduce((n, t) => n + t.rowsWritten, 0)).toBe(1);
    for (const [index, id] of ids.entries()) {
      expect(replies[index]!.value).toEqual({ status: "committed", results: [id] });
      expect(page()[index][1]).toEqual([id]);
    }
    hosted.changed(true);
    expect((await invoke("cup:3")).value).toEqual({ status: "committed", results: ["cup:3"] });
    expect(commits).toHaveLength(1);
    await vote("cup:255");
    await vote("else:0");
    await Promise.all([invoke("cup:255"), invoke("else:0")]);
    expect(page()[255][1]).toEqual(["cup:255"]);
    expect(page()[3][1]).toEqual(["cup:3"]);
    expect(page(":else")[0][1]).toEqual(["else:0"]);
    expect(commits).toHaveLength(3);
  });

  test("invalid or oversized finals cannot poison adjacent results or perform extra effects", async () => {
    const { invoke, vote, commits, sql, page } = await fixture();
    for (const id of ["cup:00", "other", "cup:256", "cup:-1", "cup:1:2"]) await expect(invoke(id)).rejects.toThrow();
    await vote("cup:0");
    await vote("cup:1");
    await expect(invoke("cup:0", "a")).rejects.toThrow();
    await expect(invoke("cup:0", "b", "big".repeat(90))).rejects.toThrow();
    await expect(invoke("cup:0", "b", "ok", "write")).rejects.toThrow();
    await expect(invoke("cup:0", "b", "ok", "extra")).rejects.toThrow();
    await expect(invoke("cup:0", "b", "ok", "", 2001)).rejects.toThrow();
    expect(sql.exec("SELECT * FROM counters")).toHaveLength(0);
    expect(commits).toHaveLength(0);
    const conflicts = await Promise.allSettled([invoke("cup:0"), invoke("cup:0", "b", "changed"), invoke("cup:1")]);
    expect(conflicts.map(r => r.status)).toEqual(["fulfilled", "rejected", "fulfilled"]);
    expect(page().map((entry: unknown[]) => entry[1])).toEqual([["cup:0"], ["cup:1"]]);
    expect(commits).toHaveLength(1);
  });

  test("rechecks independent roster dependencies and approval expiry at the write boundary", async () => {
    const { vote, invoke, page, setTime, hosted } = await fixture();
    await vote("cup:0");
    setTime(200);
    await vote("cup:1");
    await vote("cup:2");
    const pending = Promise.allSettled([invoke("cup:0"), invoke("cup:1"), invoke("cup:2")]);
    await Bun.sleep(1);
    expect(page()).toEqual([]);
    setTime(30_100);
    hosted.changed(false, [{ table: "counters", id: "cup:1", op: "insert", before: null,
      after: { _id: "cup:1" }, decoded: true, source: "function" }]);
    expect((await pending).map(r => r.status)).toEqual(["rejected", "rejected", "fulfilled"]);
    expect(page()[0]).toBeNull();
    expect(page()[1]).toBeNull();
    expect(page()[2][1]).toEqual(["cup:2"]);
  });

  test("a failed SQLite commit rolls back all slots, frees no approvals and permits one retry", async () => {
    const { vote, invoke, page, commits, setRollback } = await fixture();
    await Promise.all([vote("cup:1"), vote("cup:2")]);
    setRollback(true);
    const failed = await Promise.allSettled([invoke("cup:1"), invoke("cup:2")]);
    for (const result of failed) expect(result).toMatchObject({ status: "rejected", reason: { code: "storage_quota_exceeded" } });
    expect(page()).toEqual([]);
    setRollback(false);
    await Promise.all([invoke("cup:2"), invoke("cup:1")]);
    expect(commits).toHaveLength(1);
    expect(page().slice(1).map((entry: unknown[]) => entry[1])).toEqual([["cup:1"], ["cup:2"]]);
  });

  test("deployment fences discard outstanding approvals, including those already waiting to commit", async () => {
    const { vote, invoke, hosted, page } = await fixture();
    await vote("cup:0");
    const pending = invoke("cup:0", "b", "result", "", 1000);
    await Bun.sleep(1);
    hosted.changed(true);
    await expect(pending).rejects.toMatchObject({ code: "conflict" });
    expect(page()).toEqual([]);
    expect((await invoke("cup:0")).value).toEqual({ status: "pending" });
  });

  test("all 256 slots fit a single 64 KiB operation, including escaped projections", async () => {
    const { vote, invoke, commits, page } = await fixture();
    const ids = Array.from({ length: 256 }, (_, i) => "cup:" + i);
    for (let i = 0; i < ids.length; i += 32) await Promise.all(ids.slice(i, i+32).map(vote));
    const result = '"'.repeat(39);
    const pending = [];
    for (let i = 0; i < ids.length; i += 32) {
      pending.push(...ids.slice(i, i+32).map(room => invoke(room, "b", result, "", 1500)));
      await Bun.sleep(0);
    }
    await Promise.all(pending);
    expect(commits).toHaveLength(1);
    expect(page()).toHaveLength(256);
    expect(page()[255][1]).toEqual([result]);
  });
});

// ---------------------------------------------------------------------------
// 1. Predicate-Level OCC + Per-Key Micro-Mutex Queuing
// ---------------------------------------------------------------------------

describe("v3 upgrade 1: predicate-level OCC & KeyLockManager", () => {
  test("one room callback reads the checkpoint and only publishes a bounded successful result", async () => {
    const path = "game:play";
    let calls = 0;
    let observed: any;
    const entrypoint: MockEntrypoint = {
      describe: async () => JSON.stringify([[path, "mutation", "public"]]),
      run: async (input, _db, storage) => {
        const { mode } = input.args as { mode: string };
        calls++;
        observed = JSON.parse(await storage(JSON.stringify({
          op: "sessionRead", room: "match", inline: true,
          expectedHub: mode === "wrong" ? "other" : "global",
        })));
        if (mode === "duplicate") await storage(JSON.stringify({
          op: "sessionWrite", data: "duplicate", until: observed.now + 5000,
        }));
        const value = mode === "oversized" ? "x".repeat(4096) : observed.data;
        const data = mode === "huge" ? "x".repeat(16385) : mode;
        return JSON.stringify({ value }) + "\n" + JSON.stringify({ data, until: observed.now + 5000 });
      },
    };
    const h = createHostedHarness({
      schema: { version: 1, tables: [{
        name: "sessions",
        columns: ["path", "room"].map(name => ({ name, sqlType: "TEXT", optional: false, nullable: false })),
        indexes: [{ name: "by_session", fields: ["path", "room"] }],
      }] },
      entrypoint, maxPayload: 1024,
      manifest: { queries: [], mutations: [{ path, kind: "mutation", visibility: "public" }], actions: [] },
    });
    await h.deploy();
    h.sql.exec('INSERT INTO sessions (_id, _creationTime, path, room) VALUES (?, ?, ?, ?)', "one", 1, path, "match");
    const trace = makeTrace();
    const invoke = (mode: string, user: { id: string } | null = { id: "alice" }) =>
      h.hosted.invoke("mutation", { path, args: { mode } }, user, false, "", mode === "first" ? trace : makeTrace());
    expect((await invoke("first")).value).toBeNull();
    expect(calls).toBe(1);
    expect(observed).toMatchObject({ inline: true, rows: [{ _id: "one", room: "match", path }] });
    expect(trace.storageCalls).toBe(2);
    expect(trace.readTables).toContain("sessions");
    await expect(invoke("wrong")).rejects.toThrow();
    expect(observed.inline).toBeUndefined();
    await expect(invoke("anonymous", null)).rejects.toThrow();
    for (const mode of ["oversized", "huge", "duplicate"]) await expect(invoke(mode)).rejects.toThrow();
    expect((await invoke("final")).value).toBe("first");
  });

  test("active room scheduling orders a burst without retries or empty transactions", async () => {
    const path = "game:play";
    let commits = 0;
    const entrypoint: MockEntrypoint = {
      describe: async () => JSON.stringify([[path, "mutation", "public"]]),
      run: async (input, _db, storage) => {
        const { room } = input.args as { room: string };
        const { data, now } = JSON.parse(await storage(JSON.stringify({ op: "sessionRead", room })));
        const value = Number(data) + 1;
        await storage(JSON.stringify({ op: "sessionWrite", data: String(value), until: now + 30000 }));
        return JSON.stringify({ value });
      },
    };
    const h = createHostedHarness({
      schema: benchSchema,
      entrypoint,
      onCommit() { commits++; },
      manifest: { queries: [], mutations: [{ path, kind: "mutation", visibility: "public" }], actions: [] },
    });
    await h.deploy();
    const tick = (room: string) =>
      h.hosted.invoke("mutation", { path, args: { room } }, { id: "a" }, false, "", makeTrace());
    await Promise.all([tick("a"), tick("b")]);
    const calls = Array.from({ length: 32 }, () => tick("a"));
    expect((await tick("b")).value).toBe(2);
    expect((await Promise.all(calls)).map(r => r.value)).toEqual(Array.from({ length: 32 }, (_, i) => i + 2));
    expect(h.getAttemptsCharged()).toBe(35);
    expect(commits).toBe(0);
  });

  test("room contention returns a retryable conflict before exhausting storage calls", async () => {
    const path = "game:play";
    const entrypoint: MockEntrypoint = {
      describe: async () => JSON.stringify([[path, "mutation", "public"]]),
      run: async (input, _db, storage) => {
        const { now } = JSON.parse(await storage(JSON.stringify({ op: "sessionRead", room: "test" })));
        // A fresh command wins every time the original command is retried.
        if ((input.user as { id: string }).id === "first") {
          await h.hosted.invoke("mutation", { path, args: {} }, { id: "peer" }, false, "", makeTrace());
        }
        await storage(JSON.stringify({ op: "sessionWrite", data: "ok", until: now + 30000 }));
        return JSON.stringify({ value: true });
      },
    };
    const h = createHostedHarness({
      schema: benchSchema,
      entrypoint,
      manifest: { queries: [], mutations: [{ path, kind: "mutation", visibility: "public" }], actions: [] },
    });
    await h.deploy();
    const trace = makeTrace();
    await expect(h.hosted.invoke("mutation", { path, args: {} }, { id: "first" }, false, "", trace))
      .rejects.toMatchObject({ code: "conflict" });
    expect(trace.storageCalls).toBe(8);
    expect(trace.retries).toBe(3);
  });

  test("16 concurrent uncontended RMWs (c0..c15) succeed 100% with 0 retries and 0 409s", async () => {
    const entrypoint: MockEntrypoint = {
      describe: async () => JSON.stringify([["counters:inc", "mutation", "public"]]),
      run: async (input, database) => {
        const key = String((input.args as { key: string }).key);
        const rows = JSON.parse(
          database(
            JSON.stringify({
              op: "read",
              table: "counters",
              index: "by_key",
              range: [{ op: "eq", field: "key", value: key }],
              limit: 1,
            }),
          ),
        ) as Array<{ _id: string; key: string; value: number }>;
        // Yield across microtask/timer so all 16 RMWs overlap concurrently!
        await new Promise((r) => setTimeout(r, 5));
        const row = rows[0]!;
        const next = row.value + 1;
        database(
          JSON.stringify({
            op: "replace",
            table: "counters",
            id: row._id,
            value: { key, value: next },
          }),
        );
        return JSON.stringify({ value: next });
      },
    };

    const h = createHostedHarness({
      schema: benchSchema,
      entrypoint,
      manifest: {
        queries: [],
        mutations: [{ path: "counters:inc", kind: "mutation", visibility: "public" }],
        actions: [],
      },
    });
    await h.deploy();

    // Seed c0..c15
    for (let i = 0; i < 16; i++) {
      h.sql.exec(
        'INSERT INTO "counters" ("_id", "_creationTime", "key", "value") VALUES (?, ?, ?, ?)',
        `id_${i}`,
        Date.now(),
        `c${i}`,
        0,
      );
    }

    const traces = Array.from({ length: 16 }, () => makeTrace());
    const results = await Promise.all(
      Array.from({ length: 16 }, (_, i) =>
        h.hosted.invoke("mutation", { path: "counters:inc", args: { key: `c${i}` } }, null, false, "", traces[i]!),
      ),
    );

    expect(results.map((r) => r.value)).toEqual(Array(16).fill(1));
    // Every single uncontended RMW should succeed on attempt 0 with ZERO retries!
    expect(traces.every((t) => t.retries === 0)).toBe(true);
  });

  test("16 concurrent CONTENDED RMWs hammering the exact same counter succeed 100% with final value 16", async () => {
    const entrypoint: MockEntrypoint = {
      describe: async () => JSON.stringify([["counters:inc", "mutation", "public"]]),
      run: async (input, database) => {
        const key = String((input.args as { key: string }).key);
        const rows = JSON.parse(
          database(
            JSON.stringify({
              op: "read",
              table: "counters",
              index: "by_key",
              range: [{ op: "eq", field: "key", value: key }],
              limit: 1,
            }),
          ),
        ) as Array<{ _id: string; key: string; value: number }>;
        await new Promise((r) => setTimeout(r, 2));
        const row = rows[0]!;
        const next = row.value + 1;
        database(
          JSON.stringify({
            op: "replace",
            table: "counters",
            id: row._id,
            value: { key, value: next },
          }),
        );
        return JSON.stringify({ value: next });
      },
    };

    const h = createHostedHarness({
      schema: benchSchema,
      entrypoint,
      manifest: {
        queries: [],
        mutations: [{ path: "counters:inc", kind: "mutation", visibility: "public" }],
        actions: [],
      },
    });
    await h.deploy();

    h.sql.exec(
      'INSERT INTO "counters" ("_id", "_creationTime", "key", "value") VALUES (?, ?, ?, ?)',
      "hot_id",
      Date.now(),
      "hot",
      0,
    );

    const results = await Promise.all(
      Array.from({ length: 16 }, () =>
        h.hosted.invoke("mutation", { path: "counters:inc", args: { key: "hot" } }, null, false, "", makeTrace()),
      ),
    );

    const returnedValues = results.map((r) => r.value as number).sort((a, b) => a - b);
    expect(returnedValues).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);
    const finalRow = h.sql.exec<{ value: number }>('SELECT value FROM "counters" WHERE key = ?', "hot")[0]!;
    expect(finalRow.value).toBe(16);
  });

  test("recentChanges ring buffer supports >64 (200) unrelated commits without false OCC aborts", async () => {
    let releaseReader!: () => void;
    let readerStarted!: () => void;
    const readerGate = new Promise<void>((r) => {
      releaseReader = r;
    });
    const started = new Promise<void>((r) => {
      readerStarted = r;
    });

    const entrypoint: MockEntrypoint = {
      describe: async () => JSON.stringify([["counters:slowInc", "mutation", "public"]]),
      run: async (input, database) => {
        const key = String((input.args as { key: string }).key);
        const rows = JSON.parse(
          database(
            JSON.stringify({
              op: "read",
              table: "counters",
              index: "by_key",
              range: [{ op: "eq", field: "key", value: key }],
              limit: 1,
            }),
          ),
        ) as Array<{ _id: string; key: string; value: number }>;
        if (key === "target") {
          readerStarted();
          await readerGate;
        }
        const row = rows[0]!;
        const next = row.value + 1;
        database(
          JSON.stringify({
            op: "replace",
            table: "counters",
            id: row._id,
            value: { key, value: next },
          }),
        );
        return JSON.stringify({ value: next });
      },
    };

    const h = createHostedHarness({
      schema: benchSchema,
      entrypoint,
      manifest: {
        queries: [],
        mutations: [{ path: "counters:slowInc", kind: "mutation", visibility: "public" }],
        actions: [],
      },
    });
    await h.deploy();

    h.sql.exec(
      'INSERT INTO "counters" ("_id", "_creationTime", "key", "value") VALUES (?, ?, ?, ?)',
      "t1",
      Date.now(),
      "target",
      10,
    );
    h.sql.exec(
      'INSERT INTO "counters" ("_id", "_creationTime", "key", "value") VALUES (?, ?, ?, ?)',
      "o1",
      Date.now(),
      "other",
      0,
    );

    const trace = makeTrace();
    const slowPromise = h.hosted.invoke("mutation", { path: "counters:slowInc", args: { key: "target" } }, null, false, "", trace);
    await started;

    // Perform 200 unrelated commits (well past old 64-entry ring buffer cap)
    for (let i = 0; i < 200; i++) {
      await h.hosted.invoke("mutation", { path: "counters:slowInc", args: { key: "other" } }, null, false, "", makeTrace());
    }

    releaseReader();
    const res = await slowPromise;
    expect(res.value).toBe(11);
    expect(trace.retries).toBe(0);
  });

  test("KeyLockManager acquires sorted keys FIFO without deadlocks", async () => {
    const mgr = new KeyLockManager();
    const keysA = extractLockKeys([
      { kind: "point", table: "counters", id: "z" },
      { kind: "scan", table: "counters", clauses: [{ op: "eq", field: "key", value: "a" }] },
    ]);
    const keysB = extractLockKeys([
      { kind: "scan", table: "counters", clauses: [{ op: "eq", field: "key", value: "a" }] },
      { kind: "point", table: "counters", id: "z" },
    ]);
    expect(keysA).toEqual(keysB);

    const order: number[] = [];
    await Promise.all(
      [1, 2, 3, 4].map(async (id) => {
        const rel = await mgr.acquire(keysA);
        try {
          order.push(id);
          await new Promise((r) => setTimeout(r, 2));
        } finally {
          rel();
        }
      }),
    );
    expect(order).toEqual([1, 2, 3, 4]);
  });
});

// ---------------------------------------------------------------------------
// 2. Structured AppError (with Secret Scrubbing) & Higher Query Limits
// ---------------------------------------------------------------------------

describe("v3 upgrade 2: AppError propagation, secret scrubbing & 16384 / 8 MiB limits", () => {
  test("propagates AppError message/code/data, scrubs env secrets, and keeps plain Error redacted", async () => {
    const secretVal = "sk_live_super_secret_987654";
    const entrypoint: MockEntrypoint = {
      describe: async () =>
        JSON.stringify([
          ["err:app", "query", "public"],
          ["err:leakyApp", "query", "public"],
          ["err:oversizedData", "query", "public"],
          ["err:plain", "query", "public"],
        ]),
      run: async (input) => {
        if (input.path === "err:app") {
          return JSON.stringify({
            appError: { message: "Item out of stock", code: "conflict", data: { sku: "SKU-1", left: 0 } },
          });
        }
        if (input.path === "err:leakyApp") {
          return JSON.stringify({
            appError: {
              message: `Failed with key ${secretVal} in header`,
              code: "forbidden",
              data: { nested: { leaked: `token=${secretVal}` } },
            },
          });
        }
        if (input.path === "err:oversizedData") {
          return JSON.stringify({
            appError: { message: "Too much data", code: "invalid", data: { blob: "x".repeat(16384) } },
          });
        }
        throw new Error(`Plain failure containing ${secretVal}`);
      },
    };

    const h = createHostedHarness({
      schema: benchSchema,
      entrypoint,
      env: { STRIPE_KEY: secretVal, SHORT: "1" },
      manifest: {
        queries: [
          { path: "err:app", kind: "query", visibility: "public" },
          { path: "err:leakyApp", kind: "query", visibility: "public" },
          { path: "err:oversizedData", kind: "query", visibility: "public" },
          { path: "err:plain", kind: "query", visibility: "public" },
        ],
        mutations: [],
        actions: [],
      },
    });
    await h.deploy();

    // 1. Clean AppError
    try {
      await h.hosted.invoke("query", { path: "err:app", args: {} }, null, false, "", makeTrace());
      expect.unreachable();
    } catch (err) {
      expect(err).toBeInstanceOf(LiveError);
      const le = err as LiveError;
      expect(le.code).toBe("conflict");
      expect(le.status).toBe(409);
      expect(le.message).toBe("Item out of stock");
      expect(le.details).toEqual({ data: { sku: "SKU-1", left: 0 } });
    }

    // 2. AppError secret scrubbing in message AND nested data
    try {
      await h.hosted.invoke("query", { path: "err:leakyApp", args: {} }, null, false, "", makeTrace());
      expect.unreachable();
    } catch (err) {
      const le = err as LiveError;
      expect(le.code).toBe("forbidden");
      expect(le.message).toBe("Failed with key [REDACTED] in header");
      expect(le.message).not.toContain(secretVal);
      expect(le.details).toEqual({ data: { nested: { leaked: "token=[REDACTED]" } } });
    }

    // 3. Oversized AppError data is dropped cleanly while message still surfaces
    try {
      await h.hosted.invoke("query", { path: "err:oversizedData", args: {} }, null, false, "", makeTrace());
      expect.unreachable();
    } catch (err) {
      const le = err as LiveError;
      expect(le.message).toBe("Too much data");
      expect(le.details).toBeUndefined();
    }

    // 4. Plain Error stays strictly redacted
    try {
      await h.hosted.invoke("query", { path: "err:plain", args: {} }, null, false, "", makeTrace());
      expect.unreachable();
    } catch (err) {
      const le = err as LiveError;
      expect(le.code).toBe("invalid");
      expect(le.message).toBe("Function failed. Check arguments, permissions and deployment.");
      expect(le.message).not.toContain(secretVal);
    }
  });

  test("FunctionDatabase allows 6000+ row collect (up to 16384) and 8 MiB byte budget", () => {
    const sql = createSqlite();
    sql.exec('CREATE TABLE "items" ("_id" TEXT PRIMARY KEY, "_creationTime" REAL NOT NULL, "n" INTEGER NOT NULL)');
    sql.exec(`WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM seq WHERE x < 6000)
      INSERT INTO "items" ("_id", "_creationTime", "n") SELECT 'i' || x, x, x FROM seq`);

    const schema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "items",
          columns: [{ name: "n", sqlType: "INTEGER", optional: false, nullable: false }],
          indexes: [],
        },
      ],
    };

    const db = new FunctionDatabase(
      sql,
      (q, p) => sql.exec(q, ...p),
      schema,
      false,
      1024 * 1024,
      noopSearch,
    );

    const rows = JSON.parse(db.call(JSON.stringify({ op: "read", table: "items" }))) as unknown[];
    expect(rows).toHaveLength(6000);
    expect(db.sqlStatements).toBe(1);
  });
});

// ---------------------------------------------------------------------------
// 3. Native SQLite count() and aggregate() Query Pushdown
// ---------------------------------------------------------------------------

describe("v3 upgrade 3: native SQLite count() & aggregate() pushdown", () => {
  test("executes count() and aggregate() in 1 SQL statement, caches in ReadCache, and invalidates by predicate", () => {
    const sql = createSqlite();
    sql.exec('CREATE TABLE "orders" ("_id" TEXT PRIMARY KEY, "_creationTime" REAL NOT NULL, "room" TEXT NOT NULL, "amount" REAL NOT NULL, "label" TEXT NOT NULL)');
    sql.exec('CREATE INDEX "idx_orders_by_room" ON "orders" ("room")');
    sql.exec('INSERT INTO "orders" VALUES (\'o1\', 1, \'A\', 10, \'alpha\')');
    sql.exec('INSERT INTO "orders" VALUES (\'o2\', 2, \'A\', 20, \'beta\')');
    sql.exec('INSERT INTO "orders" VALUES (\'o3\', 3, \'A\', 30, \'gamma\')');
    sql.exec('INSERT INTO "orders" VALUES (\'o4\', 4, \'B\', 100, \'zeta\')');

    const schema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "orders",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "amount", sqlType: "REAL", optional: false, nullable: false },
            { name: "label", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [{ name: "by_room", fields: ["room"] }],
        },
      ],
    };

    const cache = new ReadCache();
    const makeDb = () =>
      new FunctionDatabase(sql, (q, p) => sql.exec(q, ...p), schema, false, 1024 * 1024, noopSearch, cache);

    const aggReqA = JSON.stringify({
      op: "aggregate",
      table: "orders",
      index: "by_room",
      range: [{ op: "eq", field: "room", value: "A" }],
      aggregate: { count: true, sum: "amount", avg: "amount", min: "amount", max: "amount" },
    });

    const db1 = makeDb();
    const aggA = JSON.parse(db1.call(aggReqA));
    expect(aggA).toEqual({ count: 3, sum: 60, avg: 20, min: 10, max: 30 });
    expect(db1.sqlStatements).toBe(1);
    expect(db1.dependencies).toEqual([
      { kind: "scan", table: "orders", clauses: [{ op: "eq", field: "room", value: "A" }] },
    ]);

    // Empty room returns count: 0 and null for sum/avg/min/max
    const emptyAgg = JSON.parse(
      db1.call(
        JSON.stringify({
          op: "aggregate",
          table: "orders",
          index: "by_room",
          range: [{ op: "eq", field: "room", value: "EMPTY" }],
          aggregate: { count: true, sum: "amount", avg: "amount", min: "label", max: "label" },
        }),
      ),
    );
    expect(emptyAgg).toEqual({ count: 0, sum: null, avg: null, min: null, max: null });

    // Second call hits ReadCache (0 SQL statements!)
    const db2 = makeDb();
    expect(JSON.parse(db2.call(aggReqA))).toEqual({ count: 3, sum: 60, avg: 20, min: 10, max: 30 });
    expect(db2.sqlStatements).toBe(0);

    // Unrelated room B change does NOT invalidate room A cache
    cache.invalidateChanges([
      { table: "orders", id: "o5", op: "insert", before: null, after: { _id: "o5", room: "B", amount: 50, label: "x" } },
    ]);
    const db3 = makeDb();
    expect(JSON.parse(db3.call(aggReqA))).toEqual({ count: 3, sum: 60, avg: 20, min: 10, max: 30 });
    expect(db3.sqlStatements).toBe(0);

    // Room A change invalidates room A cache
    sql.exec('INSERT INTO "orders" VALUES (\'o6\', 6, \'A\', 40, \'delta\')');
    cache.invalidateChanges([
      { table: "orders", id: "o6", op: "insert", before: null, after: { _id: "o6", room: "A", amount: 40, label: "delta" } },
    ]);
    const db4 = makeDb();
    expect(JSON.parse(db4.call(aggReqA))).toEqual({ count: 4, sum: 100, avg: 25, min: 10, max: 40 });
    expect(db4.sqlStatements).toBe(1);

    // Rejects unknown column or non-numeric sum
    expect(() =>
      db4.call(JSON.stringify({ op: "aggregate", table: "orders", aggregate: { sum: "label" } })),
    ).toThrow(LiveError);
    expect(() =>
      db4.call(JSON.stringify({ op: "aggregate", table: "orders", aggregate: { sum: "nonexistent; DROP TABLE orders" } })),
    ).toThrow(LiveError);
  });
});

// ---------------------------------------------------------------------------
// 4. Bundle-Time Declarative Fast-Path Execution (Zero Isolate Hop!)
// ---------------------------------------------------------------------------

describe("v3 upgrade 4: zero-isolate-hop fast plans in HostedFunctions", () => {
  test("executes query take+projection, collect().length->COUNT(*), insert, and 32x concurrent RMW with ZERO isolate.run calls", async () => {
    let isolateRunCalls = 0;
    let plansCalls = 0;

    const plansPayload = {
      "bench:listRecent": {
        kind: "query",
        args: {
          token: { type: "string" },
          room: { type: "string" },
          limit: { type: "number", optional: true },
        },
        guards: [{ kind: "argEq", arg: "token", literal: "secret-tok", errorKind: "error" }],
        table: "messages",
        index: "by_room_seq",
        clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
        order: "desc",
        terminal: "take",
        limit: { kind: "arg", name: "limit", defaultValue: 50 },
        projection: [
          { outKey: "_id", sourceField: "_id" },
          { outKey: "seq", sourceField: "seq" },
          { outKey: "body", sourceField: "body" },
        ],
      },
      "bench:countRoom": {
        kind: "query",
        args: {
          token: { type: "string" },
          room: { type: "string" },
        },
        guards: [{ kind: "argEq", arg: "token", literal: "secret-tok", errorKind: "error" }],
        table: "messages",
        index: "by_room_seq",
        clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
        terminal: "count",
        countFromCollect: true,
      },
      "bench:send": {
        kind: "mutation",
        op: "insert",
        args: {
          token: { type: "string" },
          room: { type: "string" },
          seq: { type: "number" },
          author: { type: "string" },
          body: { type: "string" },
        },
        guards: [{ kind: "argEq", arg: "token", literal: "secret-tok", errorKind: "error" }],
        table: "messages",
        fields: {
          room: { kind: "arg", name: "room" },
          seq: { kind: "arg", name: "seq" },
          author: { kind: "arg", name: "author" },
          body: { kind: "arg", name: "body" },
        },
        returnValue: { kind: "arg", name: "seq" },
      },
      "bench:inc": {
        kind: "mutation",
        op: "rmw_patch",
        args: {
          token: { type: "string" },
          key: { type: "string" },
          delta: { type: "number", optional: true },
        },
        guards: [{ kind: "argEq", arg: "token", literal: "secret-tok", errorKind: "error" }],
        table: "counters",
        lookup: {
          kind: "indexFirst",
          index: "by_key",
          clauses: [{ op: "eq", field: "key", value: { kind: "arg", name: "key" } }],
        },
        onMissing: {
          kind: "insert",
          fields: {
            key: { kind: "arg", name: "key" },
            value: { kind: "arg", name: "delta", defaultValue: 1 },
          },
          returnValue: { kind: "arg", name: "delta", defaultValue: 1 },
        },
        patches: {
          value: { kind: "add", field: "value", delta: { kind: "arg", name: "delta", defaultValue: 1 } },
        },
        returnValue: { kind: "rowField", field: "value" },
      },
    };

    const entrypoint: MockEntrypoint = {
      describe: async () =>
        JSON.stringify([
          ["bench:listRecent", "query", "public"],
          ["bench:countRoom", "query", "public"],
          ["bench:send", "mutation", "public"],
          ["bench:inc", "mutation", "public"],
        ]),
      plans: async () => {
        plansCalls++;
        return JSON.stringify(plansPayload);
      },
      run: async () => {
        isolateRunCalls++;
        return JSON.stringify({ value: "fallback-ran" });
      },
    };

    const h = createHostedHarness({
      schema: benchSchema,
      entrypoint,
      manifest: {
        queries: [
          { path: "bench:listRecent", kind: "query", visibility: "public" },
          { path: "bench:countRoom", kind: "query", visibility: "public" },
        ],
        mutations: [
          { path: "bench:send", kind: "mutation", visibility: "public" },
          { path: "bench:inc", kind: "mutation", visibility: "public" },
        ],
        actions: [],
      },
    });
    await h.deploy();
    expect(plansCalls).toBe(1);

    // 1. Insert 3 messages via fast plan (0 isolate hops!)
    for (let i = 1; i <= 3; i++) {
      const r = await h.hosted.invoke(
        "mutation",
        { path: "bench:send", args: { token: "secret-tok", room: "r1", seq: i, author: "alice", body: `msg-${i}` } },
        null,
        false,
        "",
        makeTrace(),
      );
      expect(r.value).toBe(i);
    }

    // 2. listRecent fast plan returns projected desc rows + deltaSpec for Wave 2
    const listRes = (await h.hosted.invoke(
      "query",
      { path: "bench:listRecent", args: { token: "secret-tok", room: "r1", limit: 2 } },
      null,
      false,
      "",
      makeTrace(),
    )) as { value: Array<Record<string, unknown>>; deltaSpec?: Record<string, unknown> };
    expect(listRes.value).toHaveLength(2);
    expect(listRes.value[0]).toMatchObject({ seq: 3, body: "msg-3" });
    expect(listRes.value[0]!.author).toBeUndefined(); // projected out!
    expect(listRes.value[1]).toMatchObject({ seq: 2, body: "msg-2" });
    expect(listRes.deltaSpec).toMatchObject({
      table: "messages",
      order: { field: "seq", dir: "desc" },
      limit: 2,
      projection: ["_id", "seq", "body"],
      eligible: true,
    });

    // 3. countRoom fast plan executes native SQLite COUNT(*)
    const countTrace = makeTrace();
    const countRes = await h.hosted.invoke(
      "query",
      { path: "bench:countRoom", args: { token: "secret-tok", room: "r1" } },
      null,
      false,
      "",
      countTrace,
    );
    expect(countRes.value).toBe(3);
    expect(countTrace.sqlStatements).toBe(1);

    // 4. 32 concurrent RMWs on the EXACT SAME counter -> 0 conflicts, 0 retries, 0 isolate hops!
    const rmwTraces = Array.from({ length: 32 }, () => makeTrace());
    const rmwRes = await Promise.all(
      rmwTraces.map((tr) =>
        h.hosted.invoke("mutation", { path: "bench:inc", args: { token: "secret-tok", key: "same" } }, null, false, "", tr),
      ),
    );
    expect(rmwRes.map((r) => r.value as number).sort((a, b) => a - b)).toEqual(
      Array.from({ length: 32 }, (_, i) => i + 1),
    );
    expect(rmwTraces.every((t) => t.retries === 0)).toBe(true);

    // 5. Wrong token fails guard without isolate hop!
    await expect(
      h.hosted.invoke("query", { path: "bench:countRoom", args: { token: "wrong", room: "r1" } }, null, false, "", makeTrace()),
    ).rejects.toThrow("Function failed. Check arguments, permissions and deployment.");

    expect(isolateRunCalls).toBe(0);
    expect(plansCalls).toBe(1); // Cached per release!

    // 6. Invalid arg type cleanly falls back to isolate.run without double-charging attempts
    const beforeAttempts = h.getAttemptsCharged();
    const fb = await h.hosted.invoke(
      "query",
      { path: "bench:countRoom", args: { token: "secret-tok", room: 12345 } },
      null,
      false,
      "",
      makeTrace(),
    );
    expect(fb.value).toBe("fallback-ran");
    expect(isolateRunCalls).toBe(1);
    expect(h.getAttemptsCharged() - beforeAttempts).toBe(1);
  });
});

describe("Track 1 hardening: fast-path schema validation, requireUser 401, IS NULL cache/OCC, deltaSpec & clustered idIndex: false", () => {
  test("Bug 2: fast-path insert & rmw_patch enforce strict table schema validators (union, literal, id, nested object/array, optional vs nullable)", async () => {
    const strictSchema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "tickets",
          columns: [
            {
              name: "status",
              kind: "union",
              sqlType: "TEXT",
              optional: false,
              nullable: false,
              jsonSchema: { anyOf: [{ const: "open" }, { const: "closed" }] },
            },
            {
              name: "ownerId",
              kind: "id",
              refTable: "users",
              sqlType: "TEXT",
              optional: false,
              nullable: false,
              jsonSchema: { type: "string", minLength: 1, "x-andromedus-id": "users" },
            },
            {
              name: "note",
              kind: "optional",
              sqlType: "TEXT",
              optional: true,
              nullable: false,
              jsonSchema: { type: "string" },
            },
            {
              name: "meta",
              kind: "optional",
              sqlType: "JSON",
              optional: true,
              nullable: false,
              jsonSchema: {
                type: "object",
                properties: {
                  priority: { type: "integer" },
                  tags: { type: "array", items: { type: "string" } },
                },
                required: ["priority"],
                additionalProperties: false,
              },
            },
          ],
          indexes: [{ name: "by_owner", fields: ["ownerId"] }],
        },
      ],
    };

    const plansPayload = {
      "tickets:create": {
        kind: "mutation",
        op: "insert",
        args: {
          status: { type: "string" },
          ownerId: { type: "string" },
          note: { type: "string", optional: true },
        },
        table: "tickets",
        fields: {
          status: { kind: "arg", name: "status" },
          ownerId: { kind: "arg", name: "ownerId" },
          note: { kind: "arg", name: "note" },
        },
        returnValue: { kind: "id" },
      },
      "tickets:setStatus": {
        kind: "mutation",
        op: "rmw_patch",
        args: {
          id: { type: "id" },
          status: { type: "string" },
        },
        table: "tickets",
        lookup: { kind: "get", id: { kind: "arg", name: "id" } },
        onMissing: { kind: "returnNull" },
        patches: {
          status: { kind: "set", value: { kind: "arg", name: "status" } },
        },
        returnValue: { kind: "rowField", field: "status" },
      },
      "tickets:nullOutOptionalNote": {
        kind: "mutation",
        op: "rmw_patch",
        args: { id: { type: "id" } },
        table: "tickets",
        lookup: { kind: "get", id: { kind: "arg", name: "id" } },
        onMissing: { kind: "returnNull" },
        patches: {
          note: { kind: "set", value: { kind: "literal", value: null } },
        },
        returnValue: { kind: "rowField", field: "status" },
      },
    };

    let isolateRuns = 0;
    const entrypoint: MockEntrypoint = {
      describe: async () =>
        JSON.stringify([
          ["tickets:create", "mutation", "public"],
          ["tickets:setStatus", "mutation", "public"],
          ["tickets:nullOutOptionalNote", "mutation", "public"],
        ]),
      plans: async () => JSON.stringify(plansPayload),
      run: async () => {
        isolateRuns++;
        return JSON.stringify({ value: "should-not-run" });
      },
    };

    const h = createHostedHarness({
      schema: strictSchema,
      entrypoint,
      manifest: {
        queries: [],
        mutations: [
          { path: "tickets:create", kind: "mutation", visibility: "public" },
          { path: "tickets:setStatus", kind: "mutation", visibility: "public" },
          { path: "tickets:nullOutOptionalNote", kind: "mutation", visibility: "public" },
        ],
        actions: [],
      },
    });
    await h.deploy();

    // Valid insert succeeds via fast path
    const created = await h.hosted.invoke(
      "mutation",
      { path: "tickets:create", args: { status: "open", ownerId: "u1" } },
      null,
      false,
      "",
      makeTrace(),
    );
    const ticketId = created.value as string;
    expect(typeof ticketId).toBe("string");

    // Invalid union value on insert is rejected directly without writing to SQLite
    await expect(
      h.hosted.invoke(
        "mutation",
        { path: "tickets:create", args: { status: "invalid_status", ownerId: "u1" } },
        null,
        false,
        "",
        makeTrace(),
      ),
    ).rejects.toThrow("Function failed. Check arguments, permissions and deployment.");

    // Empty v.id string on insert is rejected
    await expect(
      h.hosted.invoke(
        "mutation",
        { path: "tickets:create", args: { status: "open", ownerId: "" } },
        null,
        false,
        "",
        makeTrace(),
      ),
    ).rejects.toThrow("Function failed. Check arguments, permissions and deployment.");

    // Invalid union value on RMW patch is rejected
    await expect(
      h.hosted.invoke(
        "mutation",
        { path: "tickets:setStatus", args: { id: ticketId, status: "archived" } },
        null,
        false,
        "",
        makeTrace(),
      ),
    ).rejects.toThrow("Function failed. Check arguments, permissions and deployment.");

    // Setting null on optional non-nullable column on RMW patch is rejected
    await expect(
      h.hosted.invoke(
        "mutation",
        { path: "tickets:nullOutOptionalNote", args: { id: ticketId } },
        null,
        false,
        "",
        makeTrace(),
      ),
    ).rejects.toThrow("Function failed. Check arguments, permissions and deployment.");

    // Direct FunctionDatabase rejects invalid nested object / array in JSON column
    const directDb = new FunctionDatabase(h.sql, (q, p) => h.sql.exec(q, ...p), strictSchema, true, 1024 * 1024, noopSearch);
    expect(() =>
      directDb.exec({ op: "insert", table: "tickets", value: { status: "open", ownerId: "u1", meta: { tags: ["a"] } } }),
    ).toThrow(LiveError); // missing required meta.priority
    expect(() =>
      directDb.exec({ op: "insert", table: "tickets", value: { status: "open", ownerId: "u1", meta: { priority: 1, tags: [123] } } }),
    ).toThrow(LiveError); // non-string in tags array

    // Valid patch succeeds and zero isolate hops occurred
    const patched = await h.hosted.invoke(
      "mutation",
      { path: "tickets:setStatus", args: { id: ticketId, status: "closed" } },
      null,
      false,
      "",
      makeTrace(),
    );
    expect(patched.value).toBe("closed");
    expect(isolateRuns).toBe(0);
    expect(h.sql.exec('SELECT * FROM "tickets"')).toHaveLength(1);
  });

  test("Bug 4: unauthorized AppError from requireUser() produces HTTP 401 LiveError with canonical envelope", async () => {
    const entrypoint: MockEntrypoint = {
      describe: async () => JSON.stringify([["auth:whoami", "query", "public"]]),
      run: async (input) => {
        if (!input.user) {
          return JSON.stringify({
            appError: { message: "Authentication required.", code: "unauthorized" },
          });
        }
        return JSON.stringify({ value: input.user });
      },
    };
    const h = createHostedHarness({
      schema: benchSchema,
      entrypoint,
      manifest: {
        queries: [{ path: "auth:whoami", kind: "query", visibility: "public" }],
        mutations: [],
        actions: [],
      },
    });
    await h.deploy();

    try {
      await h.hosted.invoke("query", { path: "auth:whoami", args: {} }, null, false, "", makeTrace());
      expect.unreachable();
    } catch (err) {
      expect(err).toBeInstanceOf(LiveError);
      const le = err as LiveError;
      expect(le.code).toBe("unauthorized");
      expect(le.status).toBe(401);
      expect(le.message).toBe("Authentication required.");
    }
  });

  test("Bug 5: optional non-nullable column queried with IS NULL invalidates QueryResultCache, ReadCache, and triggers OCC", async () => {
    const optSchema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "tasks",
          columns: [
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
            { name: "deletedAt", sqlType: "REAL", optional: true, nullable: false },
          ],
          indexes: [{ name: "by_deleted", fields: ["deletedAt"] }],
        },
      ],
    };

    let queryRuns = 0;
    const entrypoint: MockEntrypoint = {
      describe: async () =>
        JSON.stringify([
          ["tasks:active", "query", "public"],
          ["tasks:add", "mutation", "public"],
        ]),
      run: async (input, database) => {
        if (input.path === "tasks:active") {
          queryRuns++;
          const rows = JSON.parse(
            database(JSON.stringify({ op: "read", table: "tasks", where: { deletedAt: null } })),
          );
          return JSON.stringify({ value: rows, cacheable: true });
        }
        const id = JSON.parse(
          database(JSON.stringify({ op: "insert", table: "tasks", value: { title: (input.args as any).title } })),
        );
        return JSON.stringify({ value: id });
      },
    };

    const h = createHostedHarness({
      schema: optSchema,
      entrypoint,
      manifest: {
        queries: [{ path: "tasks:active", kind: "query", visibility: "public" }],
        mutations: [{ path: "tasks:add", kind: "mutation", visibility: "public" }],
        actions: [],
      },
    });
    await h.deploy();

    const r1 = await h.hosted.invoke("query", { path: "tasks:active", args: {} }, null, false, "", makeTrace());
    expect(r1.value).toEqual([]);
    expect(queryRuns).toBe(1);

    // Cache hit
    const r2 = await h.hosted.invoke("query", { path: "tasks:active", args: {} }, null, false, "", makeTrace());
    expect(r2.value).toEqual([]);
    expect(queryRuns).toBe(1);

    // Insert row omitting optional `deletedAt` -> MUST invalidate IS NULL cache!
    await h.hosted.invoke("mutation", { path: "tasks:add", args: { title: "First" } }, null, false, "", makeTrace());

    const r3 = await h.hosted.invoke("query", { path: "tasks:active", args: {} }, null, false, "", makeTrace());
    expect((r3.value as Array<{ title: string }>).map((x) => x.title)).toEqual(["First"]);
    expect(queryRuns).toBe(2);
  });

  test("Bugs 6a/b & 7b/c: single-col index deltaSpec uses _creationTime, omitted sort projection is ineligible, pre/post RMW & ternary vs nullish", async () => {
    const schema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "items",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "val", sqlType: "INTEGER", optional: false, nullable: true },
            { name: "label", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [{ name: "by_room", fields: ["room"] }],
        },
      ],
    };

    const plansPayload = {
      "items:byRoom": {
        kind: "query",
        args: { room: { type: "string" } },
        table: "items",
        index: "by_room",
        clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
        order: "desc",
        terminal: "take",
        limit: { kind: "literal", value: 10 },
      },
      "items:byRoomProjectedNoSort": {
        kind: "query",
        args: { room: { type: "string" } },
        table: "items",
        index: "by_room",
        clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
        order: "desc",
        terminal: "take",
        limit: { kind: "literal", value: 10 },
        projection: [
          { outKey: "_id", sourceField: "_id" },
          { outKey: "label", sourceField: "label" },
        ],
      },
      "items:getNullish": {
        kind: "query",
        args: { id: { type: "id" } },
        table: "items",
        where: { _id: { kind: "arg", name: "id" } },
        terminal: "first",
        fieldExtract: { field: "val", defaultValue: 99, mode: "nullish" },
      },
      "items:getTernary": {
        kind: "query",
        args: { id: { type: "id" } },
        table: "items",
        where: { _id: { kind: "arg", name: "id" } },
        terminal: "first",
        fieldExtract: { field: "val", defaultValue: 99, mode: "rowExists" },
      },
      "items:incBoth": {
        kind: "mutation",
        op: "rmw_patch",
        args: { id: { type: "id" } },
        table: "items",
        lookup: { kind: "get", id: { kind: "arg", name: "id" } },
        onMissing: { kind: "returnNull" },
        patches: { val: { kind: "add", field: "val", delta: { kind: "literal", value: 5 } } },
        returnValue: {
          kind: "object",
          fields: {
            prev: { kind: "preRowField", field: "val" },
            next: { kind: "rowField", field: "val" },
          },
        },
      },
    };

    const entrypoint: MockEntrypoint = {
      describe: async () =>
        JSON.stringify([
          ["items:byRoom", "query", "public"],
          ["items:byRoomProjectedNoSort", "query", "public"],
          ["items:getNullish", "query", "public"],
          ["items:getTernary", "query", "public"],
          ["items:incBoth", "mutation", "public"],
        ]),
      plans: async () => JSON.stringify(plansPayload),
      run: async () => JSON.stringify({ value: "fallback" }),
    };

    const h = createHostedHarness({
      schema,
      entrypoint,
      manifest: {
        queries: [
          { path: "items:byRoom", kind: "query", visibility: "public" },
          { path: "items:byRoomProjectedNoSort", kind: "query", visibility: "public" },
          { path: "items:getNullish", kind: "query", visibility: "public" },
          { path: "items:getTernary", kind: "query", visibility: "public" },
        ],
        mutations: [{ path: "items:incBoth", kind: "mutation", visibility: "public" }],
        actions: [],
      },
    });
    await h.deploy();

    h.sql.exec('INSERT INTO "items" VALUES (\'i_null\', 1, \'r1\', NULL, \'null-val\')');
    h.sql.exec('INSERT INTO "items" VALUES (\'i_zero\', 2, \'r1\', 0, \'zero-val\')');
    h.sql.exec('INSERT INTO "items" VALUES (\'i_ten\', 3, \'r1\', 10, \'ten-val\')');

    // 6a: single-col index equality query orders by `_creationTime`, NOT constant `room`
    const byRoom = await h.hosted.invoke("query", { path: "items:byRoom", args: { room: "r1" } }, null, false, "", makeTrace());
    expect((byRoom as any).deltaSpec.order).toEqual({ field: "_creationTime", dir: "desc" });
    expect((byRoom as any).deltaSpec.eligible).toBe(true);

    // 6b: projection omitting `_creationTime` marks deltaSpec ineligible
    const projNoSort = await h.hosted.invoke(
      "query",
      { path: "items:byRoomProjectedNoSort", args: { room: "r1" } },
      null,
      false,
      "",
      makeTrace(),
    );
    expect((projNoSort as any).deltaSpec.eligible).toBe(false);

    // 7c: nullish vs ternary on null, 0, and missing row
    expect((await h.hosted.invoke("query", { path: "items:getNullish", args: { id: "i_null" } }, null, false, "", makeTrace())).value).toBe(99);
    expect((await h.hosted.invoke("query", { path: "items:getTernary", args: { id: "i_null" } }, null, false, "", makeTrace())).value).toBe(null);
    expect((await h.hosted.invoke("query", { path: "items:getNullish", args: { id: "i_zero" } }, null, false, "", makeTrace())).value).toBe(0);
    expect((await h.hosted.invoke("query", { path: "items:getTernary", args: { id: "i_zero" } }, null, false, "", makeTrace())).value).toBe(0);
    expect((await h.hosted.invoke("query", { path: "items:getTernary", args: { id: "missing" } }, null, false, "", makeTrace())).value).toBe(99);

    // 7b: RMW pre-patch vs post-patch return values
    const incRes = await h.hosted.invoke("mutation", { path: "items:incBoth", args: { id: "i_ten" } }, null, false, "", makeTrace());
    expect(incRes.value).toEqual({ prev: 10, next: 15 });
  });

  test("Bug 8a: clustered idIndex: false table guards against duplicate explicit _id inserts and ambiguous _id-only patch/delete", () => {
    const sql = createSqlite();
    sql.exec(
      'CREATE TABLE "events" ("_id" TEXT NOT NULL, "_creationTime" REAL NOT NULL, "room" TEXT NOT NULL, "seq" INTEGER NOT NULL, "body" TEXT NOT NULL, PRIMARY KEY ("room", "seq", "_id")) WITHOUT ROWID',
    );
    const clusteredSchema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "events",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "body", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [],
          clustered: { fields: ["room", "seq"], idIndex: false },
        },
      ],
    };

    const makeDb = () =>
      new FunctionDatabase(sql, (q, p) => sql.exec(q, ...p), clusteredSchema, true, 1024 * 1024, noopSearch);

    // 1. Insert with explicit _id succeeds once, duplicate explicit _id across partitions is rejected
    const db1 = makeDb();
    db1.exec({ op: "insert", table: "events", id: "e_dup", value: { room: "r1", seq: 1, body: "one" } });
    db1.apply();

    const db2 = makeDb();
    expect(() =>
      db2.exec({ op: "insert", table: "events", id: "e_dup", value: { room: "r2", seq: 1, body: "two" } }),
    ).toThrow(/Duplicate _id/);

    // 2. If duplicate _id rows exist (e.g. from raw SQL), _id-only patch/replace and delete MUST reject instead of mutating multiple rows!
    sql.exec('INSERT INTO "events" ("_id", "_creationTime", "room", "seq", "body") VALUES (\'e_dup\', 2, \'r2\', 1, \'raw-dup\')');

    const dbPatch = makeDb();
    expect(() =>
      dbPatch.exec({ op: "replace", table: "events", id: "e_dup", value: { room: "r1", seq: 1, body: "mutated" } }),
    ).toThrow(/Ambiguous _id/);

    const dbDel = makeDb();
    expect(() => dbDel.exec({ op: "delete", table: "events", id: "e_dup" })).toThrow(/Ambiguous _id/);

    // Verify neither row was corrupted or deleted!
    expect(sql.exec('SELECT * FROM "events" WHERE "_id" = ?', "e_dup")).toHaveLength(2);

    // 3. Unique _id row can still be patched and deleted normally
    const dbUnique = makeDb();
    const uid = dbUnique.exec({ op: "insert", table: "events", value: { room: "r3", seq: 1, body: "unique" } }) as string;
    dbUnique.apply();

    const dbUpd = makeDb();
    dbUpd.exec({ op: "replace", table: "events", id: uid, value: { room: "r3", seq: 1, body: "updated" } });
    dbUpd.apply();
    expect(sql.exec<{ body: string }>('SELECT body FROM "events" WHERE "_id" = ?', uid)[0]!.body).toBe("updated");

    const dbRm = makeDb();
    expect(dbRm.exec({ op: "delete", table: "events", id: uid })).toBe(true);
    dbRm.apply();
    expect(sql.exec('SELECT * FROM "events" WHERE "_id" = ?', uid)).toHaveLength(0);
  });

  test("Pillar 2: FastQueryPlan shares QueryResultCache across users (warm & cold load) while non-FastPlan stays principal-isolated", async () => {
    const schema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "posts",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [{ name: "by_room", fields: ["room"] }],
        },
      ],
    };

    let isolateQueryRuns = 0;
    let planLoads = 0;
    const plansPayload = {
      "posts:listPublic": {
        kind: "query",
        args: { room: { type: "string" } },
        table: "posts",
        index: "by_room",
        clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
        terminal: "collect",
      },
      "posts:listInternal": {
        kind: "query",
        args: { room: { type: "string" } },
        table: "posts",
        index: "by_room",
        clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
        terminal: "collect",
      },
    };

    const entrypoint: MockEntrypoint = {
      describe: async () =>
        JSON.stringify([
          ["posts:listPublic", "query", "public"],
          ["posts:listInternal", "query", "internal"],
          ["posts:whoami", "query", "public"],
        ]),
      plans: async () => {
        planLoads += 1;
        return JSON.stringify(plansPayload);
      },
      run: async (input, database) => {
        isolateQueryRuns += 1;
        const rows = JSON.parse(database(JSON.stringify({ op: "read", table: "posts" })));
        return JSON.stringify({
          value: { user: (input.user as { id: string } | null)?.id ?? null, count: rows.length },
          cacheable: true,
        });
      },
    };

    const h = createHostedHarness({
      schema,
      entrypoint,
      manifest: {
        queries: [
          { path: "posts:listPublic", kind: "query", visibility: "public" },
          { path: "posts:listInternal", kind: "query", visibility: "internal" },
          { path: "posts:whoami", kind: "query", visibility: "public" },
        ],
        mutations: [],
        actions: [],
      },
    });
    await h.deploy();
    h.sql.exec('INSERT INTO "posts" VALUES (\'p1\', 10, \'general\', \'Hello\')');

    const userA1 = { id: "uA", claims: { sub: "uA", iat: 100, exp: 200, jti: "j1", role: "member" } };
    const userA2 = { id: "uA", claims: { role: "member", sub: "uA", iat: 150, exp: 250, jti: "j2" } };
    const userB = { id: "uB", claims: { sub: "uB", iat: 100, exp: 200, jti: "j3", role: "member" } };

    // 1. Warm cachedPlans: User A populates shared `*` cache; User B and anon hit with 0 SQL statements!
    const tA = makeTrace();
    const resA = await h.hosted.invoke("query", { path: "posts:listPublic", args: { room: "general" } }, userA1, false, "", tA);
    expect(tA.sqlStatements).toBe(1);
    expect((resA as { principalIndependent?: boolean }).principalIndependent).toBe(true);

    const tB = makeTrace();
    const resB = await h.hosted.invoke("query", { path: "posts:listPublic", args: { room: "general" } }, userB, false, "", tB);
    expect(tB.sqlStatements).toBe(0);
    expect(resB.value).toEqual(resA.value);
    expect((resB as { principalIndependent?: boolean }).principalIndependent).toBe(true);

    const tAnon = makeTrace();
    const resAnon = await h.hosted.invoke("query", { path: "posts:listPublic", args: { room: "general" } }, null, false, "", tAnon);
    expect(tAnon.sqlStatements).toBe(0);
    expect(resAnon.value).toEqual(resA.value);

    // 2. Internal FastQueryPlan still enforces visibility check before touching shared cache!
    const resInternalServer = await h.hosted.invoke(
      "query",
      { path: "posts:listInternal", args: { room: "general" } },
      null,
      true,
      "",
      makeTrace(),
    );
    expect(resInternalServer.value).toHaveLength(1);
    await expect(
      h.hosted.invoke("query", { path: "posts:listInternal", args: { room: "general" } }, userB, false, "", makeTrace()),
    ).rejects.toThrow(/Function not found/);

    // 3. Cold-load path: after invalidateMetadata() + changed(), cold getFastPlansSyncOrLoad still populates & shares `*` cache
    h.hosted.changed(false);
    h.hosted.invalidateMetadata();
    const loadsBefore = planLoads;
    const tColdA = makeTrace();
    await h.hosted.invoke("query", { path: "posts:listPublic", args: { room: "general" } }, userA1, false, "", tColdA);
    expect(planLoads).toBe(loadsBefore + 1);
    expect(tColdA.sqlStatements).toBe(1);

    const tColdB = makeTrace();
    await h.hosted.invoke("query", { path: "posts:listPublic", args: { room: "general" } }, userB, false, "", tColdB);
    expect(tColdB.sqlStatements).toBe(0);

    // 4. Non-FastPlan isolate query stays strictly principal-isolated, while volatile JWT claim refresh still hits same user's cache
    const wA1 = await h.hosted.invoke("query", { path: "posts:whoami", args: {} }, userA1, false, "", makeTrace());
    expect(wA1.value).toEqual({ user: "uA", count: 1 });
    expect((wA1 as { principalIndependent?: boolean }).principalIndependent).toBeUndefined();
    expect(isolateQueryRuns).toBe(1);

    // Same user with refreshed iat/exp/jti & reordered claim keys -> cache HIT!
    const wA2 = await h.hosted.invoke("query", { path: "posts:whoami", args: {} }, userA2, false, "", makeTrace());
    expect(wA2.value).toEqual({ user: "uA", count: 1 });
    expect(isolateQueryRuns).toBe(1);

    // Different user -> cache MISS (isolated!)
    const wB = await h.hosted.invoke("query", { path: "posts:whoami", args: {} }, userB, false, "", makeTrace());
    expect(wB.value).toEqual({ user: "uB", count: 1 });
    expect(isolateQueryRuns).toBe(2);
  });

  test("Pillar 4: FunctionDatabase.preview filters writes by table & pointId, pagination avoids MULTI-INDEX OR, FastPlan projects columns & partial updates", async () => {
    const rawDb = new Database(":memory:");
    const executedSql: string[] = [];
    let txCount = 0;
    const sql: LiveSql = {
      exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
        executedSql.push(query);
        const stmt = rawDb.query(query);
        if (stmt.columnNames.length > 0) return stmt.all(...(params as never[])) as T[];
        stmt.run(...(params as never[]));
        return [];
      },
      transactionSync<T>(fn: () => T): T {
        txCount += 1;
        return rawDb.transaction(fn)();
      },
    };

    const schema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "alpha",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "note", sqlType: "TEXT", optional: true, nullable: false },
            { name: "heavy", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [{ name: "by_room_seq", fields: ["room", "seq"] }],
        },
        {
          name: "beta",
          columns: [{ name: "label", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
        },
      ],
    };
    rawDb.run('CREATE TABLE "alpha" ("_id" TEXT PRIMARY KEY NOT NULL, "_creationTime" REAL NOT NULL, "room" TEXT NOT NULL, "seq" INTEGER NOT NULL, "note" TEXT, "heavy" TEXT NOT NULL)');
    rawDb.run('CREATE INDEX "idx_alpha_by_room_seq" ON "alpha" ("room", "seq")');
    rawDb.run('CREATE TABLE "beta" ("_id" TEXT PRIMARY KEY NOT NULL, "_creationTime" REAL NOT NULL, "label" TEXT NOT NULL)');
    rawDb.run('INSERT INTO "alpha" VALUES (\'a1\', 100, \'r1\', 1, \'orig\', \'big1\')');
    rawDb.run('INSERT INTO "alpha" VALUES (\'a2\', 101, \'r1\', 2, \'keep\', \'big2\')');
    rawDb.run('INSERT INTO "alpha" VALUES (\'a3\', 102, \'r1\', 2, \'tie\', \'big3\')');
    rawDb.run('INSERT INTO "alpha" VALUES (\'a4\', 103, \'r1\', 3, \'top\', \'big4\')');
    rawDb.run('INSERT INTO "beta" VALUES (\'b1\', 100, \'hello\')');

    const db = new FunctionDatabase(sql, (q, p) => sql.exec(q, ...p), schema, true, 1024 * 1024, noopSearch);

    // 1. preview() skips transaction/replay when reading untouched table OR untouched pointId
    db.exec({ op: "insert", table: "beta", id: "b2", value: { label: "staged" } });
    txCount = 0;
    // Read table alpha -> 0 writes on alpha -> skips transactionSync completely!
    const alphaRows = db.exec({ op: "read", table: "alpha", where: { _id: "a1" } }) as Array<{ _id: string }>;
    expect(alphaRows[0]!._id).toBe("a1");
    expect(txCount).toBe(0);

    // Point read beta id="b1" while only "b2" is staged -> skips transactionSync completely!
    const b1Rows = db.exec({ op: "read", table: "beta", where: { _id: "b1" } }) as Array<{ label: string }>;
    expect(b1Rows[0]!.label).toBe("hello");
    expect(txCount).toBe(0);

    // Point read beta id="b2" -> replays ONLY beta's staged write and sees uncommitted row!
    const b2Rows = db.exec({ op: "read", table: "beta", where: { _id: "b2" } }) as Array<{ label: string }>;
    expect(b2Rows[0]!.label).toBe("staged");
    expect(txCount).toBe(1);

    // 2. Pagination cursor SQL: ASC+tieBreak has no OR & strips equality prefix; DESC+tieBreak prepends <= & avoids MULTI-INDEX OR
    const roDb = new FunctionDatabase(sql, (q, p) => sql.exec(q, ...p), schema, false, 1024 * 1024, noopSearch);

    // ASC pagination on by_room_seq with room="r1"
    const pAsc1 = roDb.exec({
      op: "page",
      table: "alpha",
      index: "by_room_seq",
      where: { room: "r1" },
      order: "asc",
      limit: 2,
    }) as { items: Array<{ _id: string }>; nextCursor: string | null; isDone: boolean };
    expect(pAsc1.items.map((x) => x._id)).toEqual(["a1", "a2"]);
    expect(pAsc1.isDone).toBe(false);

    executedSql.length = 0;
    const pAsc2 = roDb.exec({
      op: "page",
      table: "alpha",
      index: "by_room_seq",
      where: { room: "r1" },
      order: "asc",
      limit: 2,
      cursor: pAsc1.nextCursor,
    }) as { items: Array<{ _id: string }>; nextCursor: string | null; isDone: boolean };
    expect(pAsc2.items.map((x) => x._id)).toEqual(["a3", "a4"]);
    expect(pAsc2.isDone).toBe(true);
    const ascSql = executedSql[executedSql.length - 1]!;
    expect(ascSql).not.toContain(" OR ");
    expect(ascSql).toContain('("seq","_creationTime","_id") > (?,?,?)');

    // DESC pagination on by_room_seq with room="r1" (including tie on seq=2 between a2 and a3 -> _id ASC tiebreaker!)
    const pDesc1 = roDb.exec({
      op: "page",
      table: "alpha",
      index: "by_room_seq",
      where: { room: "r1" },
      order: "desc",
      limit: 2,
    }) as { items: Array<{ _id: string }>; nextCursor: string | null; isDone: boolean };
    expect(pDesc1.items.map((x) => x._id)).toEqual(["a4", "a3"]);
    expect(pDesc1.isDone).toBe(false);

    executedSql.length = 0;
    const pDesc2 = roDb.exec({
      op: "page",
      table: "alpha",
      index: "by_room_seq",
      where: { room: "r1" },
      order: "desc",
      limit: 2,
      cursor: pDesc1.nextCursor,
    }) as { items: Array<{ _id: string }>; nextCursor: string | null; isDone: boolean };
    expect(pDesc2.items.map((x) => x._id)).toEqual(["a2", "a1"]);
    expect(pDesc2.isDone).toBe(true);
    const descSql = executedSql[executedSql.length - 1]!;
    expect(descSql).toContain('("seq","_creationTime") <= (?,?)');
    // Verify SQLite EXPLAIN QUERY PLAN does NOT use MULTI-INDEX OR
    const planRows = rawDb.query(`EXPLAIN QUERY PLAN ${descSql}`).all("r1", 2, 102, 2, 102, 2, 102, "a3", 3) as Array<{ detail: string }>;
    const planText = planRows.map((r) => r.detail).join(" | ");
    expect(planText).not.toContain("MULTI-INDEX OR");

    // 3. FastPlan SQL projection pushdown (projection + fieldExtract) & partial UPDATE (including undefined -> NULL)
    const plansPayload = {
      "alpha:titles": {
        kind: "query",
        args: { room: { type: "string" } },
        table: "alpha",
        index: "by_room_seq",
        clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
        terminal: "collect",
        projection: [
          { outKey: "id", sourceField: "_id" },
          { outKey: "s", sourceField: "seq" },
        ],
      },
      "alpha:getSeq": {
        kind: "query",
        args: { id: { type: "id" } },
        table: "alpha",
        where: { _id: { kind: "arg", name: "id" } },
        terminal: "first",
        fieldExtract: { field: "seq", defaultValue: -1, mode: "nullish" },
      },
      "alpha:bumpAndClearNote": {
        kind: "mutation",
        op: "rmw_patch",
        args: { id: { type: "id" } },
        table: "alpha",
        lookup: { kind: "get", id: { kind: "arg", name: "id" } },
        onMissing: { kind: "returnNull" },
        patches: {
          seq: { kind: "add", field: "seq", delta: { kind: "literal", value: 10 } },
          note: { kind: "arg", name: "missingOptional" } as never,
        },
        returnValue: { kind: "rowField", field: "seq" },
      },
    };
    // Fix patch shape to valid FastPatchFieldOp (`{ kind: "set", value: { kind: "arg", name: "missingOptional" } }`)
    (plansPayload["alpha:bumpAndClearNote"].patches as Record<string, unknown>).note = {
      kind: "set",
      value: { kind: "arg", name: "missingOptional" },
    };
    (plansPayload["alpha:bumpAndClearNote"].args as Record<string, unknown>).missingOptional = {
      type: "string",
      optional: true,
    };

    let lastCommittedChanges: RowChange[] = [];
    const hostedSqlQueries: string[] = [];
    const manifestObj = {
      queries: [
        { path: "alpha:titles", kind: "query", visibility: "public" },
        { path: "alpha:getSeq", kind: "query", visibility: "public" },
      ],
      mutations: [{ path: "alpha:bumpAndClearNote", kind: "mutation", visibility: "public" }],
      actions: [],
    };
    const entrypoint: MockEntrypoint = {
      describe: async () =>
        JSON.stringify([
          ["alpha:titles", "query", "public"],
          ["alpha:getSeq", "query", "public"],
          ["alpha:bumpAndClearNote", "mutation", "public"],
        ]),
      plans: async () => JSON.stringify(plansPayload),
      run: async () => JSON.stringify({ value: "unexpected-isolate" }),
    };

    const hh = createHostedHarness({
      schema,
      entrypoint,
      manifest: manifestObj,
      onSql: (query) => {
        hostedSqlQueries.push(query);
      },
      onCommit: (changes) => {
        lastCommittedChanges = changes;
      },
    });
    await hh.deploy();
    hh.sql.exec('INSERT INTO "alpha" VALUES (\'a1\', 100, \'r1\', 1, \'orig\', \'big1\')');
    hh.sql.exec('INSERT INTO "alpha" VALUES (\'a2\', 101, \'r1\', 2, \'keep\', \'big2\')');
    hh.sql.exec('INSERT INTO "alpha" VALUES (\'a3\', 102, \'r1\', 2, \'tie\', \'big3\')');
    hh.sql.exec('INSERT INTO "alpha" VALUES (\'a4\', 103, \'r1\', 3, \'top\', \'big4\')');

    // Projection pushdown emits SELECT "_id", "seq" (not SELECT *)
    hostedSqlQueries.length = 0;
    const projRes = await hh.hosted.invoke("query", { path: "alpha:titles", args: { room: "r1" } }, null, false, "", makeTrace());
    expect(projRes.value).toEqual([
      { id: "a1", s: 1 },
      { id: "a2", s: 2 },
      { id: "a3", s: 2 },
      { id: "a4", s: 3 },
    ]);
    expect(hostedSqlQueries.some((q) => q.startsWith('SELECT "_id", "seq" FROM "alpha"'))).toBe(true);
    expect(hostedSqlQueries.some((q) => q.includes("SELECT *"))).toBe(false);

    // fieldExtract pushdown emits SELECT "seq" (not SELECT *)
    hostedSqlQueries.length = 0;
    const extRes = await hh.hosted.invoke("query", { path: "alpha:getSeq", args: { id: "a1" } }, null, false, "", makeTrace());
    expect(extRes.value).toBe(1);
    expect(hostedSqlQueries.some((q) => q.startsWith('SELECT "seq" FROM "alpha"'))).toBe(true);
    expect(hostedSqlQueries.some((q) => q.includes("SELECT *"))).toBe(false);

    // FastRmwPatchPlan emits partial UPDATE touching ONLY "seq" and "note" (NOT "room" or "heavy"), clears optional "note" -> NULL, and emits full afterDoc!
    hostedSqlQueries.length = 0;
    const patchRes = await hh.hosted.invoke(
      "mutation",
      { path: "alpha:bumpAndClearNote", args: { id: "a1" } },
      null,
      false,
      "",
      makeTrace(),
    );
    expect(patchRes.value).toBe(11);
    const updateSql = hostedSqlQueries.find((q) => q.startsWith('UPDATE "alpha"'))!;
    expect(updateSql).toBe('UPDATE "alpha" SET "seq" = ?,"note" = ? WHERE "_id" = ?');
    expect(updateSql).not.toContain('"heavy"');
    expect(updateSql).not.toContain('"room"');
    expect(lastCommittedChanges).toHaveLength(1);
    expect(lastCommittedChanges[0]!.after).toEqual({
      _id: "a1",
      _creationTime: 100,
      room: "r1",
      seq: 11,
      heavy: "big1",
    });
    expect(hh.sql.exec('SELECT note, heavy, seq FROM "alpha" WHERE "_id" = \'a1\'')[0]).toEqual({
      note: null,
      heavy: "big1",
      seq: 11,
    });
  });

  test("Pillar 4: Binary Float32Array BLOB vector storage in FunctionDatabase round-trips Uint8Array, ArrayBuffer, and already-decoded arrays", () => {
    const rawDb = new Database(":memory:");
    const sql: LiveSql = {
      exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
        const stmt = rawDb.query(query);
        if (stmt.columnNames.length > 0) return stmt.all(...(params as never[])) as T[];
        stmt.run(...(params as never[]));
        return [];
      },
      transactionSync: <T>(fn: () => T) => rawDb.transaction(fn)(),
    };
    const vecSchema: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "docs",
          columns: [
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
            { name: "embedding", sqlType: "JSON", optional: false, nullable: false },
          ],
          indexes: [],
          vectorIndexes: [{ name: "by_emb", vectorField: "embedding", dimensions: 3 }],
        },
      ],
    };
    rawDb.run('CREATE TABLE "docs" ("_id" TEXT PRIMARY KEY NOT NULL, "_creationTime" REAL NOT NULL, "title" TEXT NOT NULL, "embedding" TEXT NOT NULL)');

    const db = new FunctionDatabase(sql, (q, p) => sql.exec(q, ...p), vecSchema, true, 1024 * 1024, {
      search: () => ({ items: [], engine: "token" }),
      vector: () => ({
        hits: [
          {
            _id: "d1",
            _score: 1,
            // Already-decoded array (as returned by dbVectorSearchInner)
            doc: { _id: "d1", _creationTime: 1, title: "hello", embedding: [0.5, -0.25, 1] },
          },
        ],
      }),
    });

    const id = db.exec({
      op: "insert",
      table: "docs",
      id: "d1",
      value: { title: "hello", embedding: [0.5, -0.25, 1] },
    }) as string;
    db.apply();

    // Stored in SQLite as raw 12-byte Float32 BLOB (Uint8Array in bun:sqlite)
    const rawRow = rawDb.query('SELECT embedding FROM "docs" WHERE "_id" = ?').get(id) as { embedding: unknown };
    expect(rawRow.embedding instanceof Uint8Array).toBe(true);
    expect((rawRow.embedding as Uint8Array).byteLength).toBe(12);

    // FunctionDatabase read decodes BLOB back to number[]
    const dbRead = new FunctionDatabase(sql, (q, p) => sql.exec(q, ...p), vecSchema, false, 1024 * 1024, {
      search: () => ({ items: [], engine: "token" }),
      vector: () => ({
        hits: [
          {
            _id: "d1",
            _score: 1,
            // Already-decoded array (as returned by dbVectorSearchInner)
            doc: { _id: "d1", _creationTime: 1, title: "hello", embedding: [0.5, -0.25, 1] },
          },
        ],
      }),
    });
    const readRows = dbRead.exec({ op: "read", table: "docs", where: { _id: id } }) as Array<{ embedding: number[] }>;
    expect(readRows[0]!.embedding).toEqual([0.5, -0.25, 1]);

    // FunctionDatabase vector op handles already-decoded arrays cleanly without JSON.parse crash
    const vecHits = dbRead.exec({
      op: "vector",
      table: "docs",
      indexName: "by_emb",
      vector: [0.5, -0.25, 1],
    }) as Array<{ _id: string; doc: { embedding: number[] } }>;
    expect(vecHits[0]!.doc.embedding).toEqual([0.5, -0.25, 1]);
  });
});

describe("function update writes", () => {
  function game() {
    const sql = createSqlite();
    sql.exec("CREATE TABLE laps (_id TEXT PRIMARY KEY, _creationTime REAL, player TEXT, course TEXT, run INTEGER, open INTEGER, extra TEXT, note TEXT, UNIQUE(player,course))");
    sql.exec("INSERT INTO laps VALUES ('a', 10, 'ada', 'city', 1, 1, '[1,2]', 'first'), ('b', 20, 'bea', 'city', 3, 1, '[]', NULL)");
    // SQLite fires UPDATE OF for columns named in SET even when the value is identical.
    sql.exec("CREATE TABLE touched (id TEXT)");
    sql.exec("CREATE TRIGGER watch AFTER UPDATE OF player,course,open,extra ON laps BEGIN INSERT INTO touched VALUES(new._id); END");
    const schema: SchemaSnapshot = { version: 1, tables: [{
      name: "laps",
      columns: [
        { name: "player", sqlType: "TEXT", nullable: false, optional: false },
        { name: "course", sqlType: "TEXT", nullable: false, optional: false },
        { name: "run", sqlType: "INTEGER", nullable: false, optional: false },
        { name: "open", sqlType: "BOOLEAN", nullable: false, optional: false },
        { name: "extra", sqlType: "JSON", nullable: false, optional: false },
        { name: "note", sqlType: "TEXT", nullable: false, optional: true },
      ],
      indexes: [{ name: "by_player_course", fields: ["player", "course"], unique: true }],
    }] };
    const db = new FunctionDatabase(sql, (q, p) => sql.exec(q, ...p), schema, true, 1024 * 1024, noopSearch);
    return { db, sql };
  }

  const replace = { op: "replace", table: "laps", id: "a" };
  const fields = { player: "ada", course: "city", run: 2, open: true, extra: [1, 2] };

  test("old bundles can replace a whole document without touching unchanged indexes", () => {
    const { db, sql } = game();
    db.exec({ ...replace, value: fields });
    const [change] = db.apply();
    expect(db.sqlStatements).toBe(2); // existing before-image read and one UPDATE
    expect(db.rowsWritten).toBe(1);
    expect(change!.before).toMatchObject({ note: "first", run: 1 });
    expect(change!.after).toEqual({ ...fields, _id: "a", _creationTime: 10 });
    expect(sql.exec("SELECT run, note FROM laps WHERE _id='a'")).toEqual([{ run: 2, note: null }]);
    expect(sql.exec("SELECT * FROM touched")).toEqual([]);
  });

  test("compare each write against its predecessor, including identical patches and replacements", () => {
    const { db, sql } = game();
    db.exec({ ...replace, value: fields });
    db.exec({ ...replace, op: "patch", patch: { open: true, run: 2 } });
    db.exec({ ...replace, value: fields });
    db.exec({ ...replace, value: { ...fields, run: 1, open: false } });
    const changes = db.apply();
    expect(changes.map(c => [c.before?.run, c.after?.run])).toEqual([[1, 2], [2, 2], [2, 2], [2, 1]]);
    expect(db.rowsWritten).toBe(2);
    expect(sql.exec("SELECT * FROM touched")).toEqual([{ id: "a" }]);
    expect(sql.exec("SELECT run, open FROM laps WHERE _id='a'")).toEqual([{ run: 1, open: 0 }]);
  });

  test("changed unique keys still enforce constraints and roll back earlier writes", () => {
    const { db, sql } = game();
    db.exec({ ...replace, value: fields });
    db.exec({ ...replace, value: { ...fields, player: "bea" } });
    expect(() => sql.transactionSync!(() => db.apply())).toThrow(/UNIQUE/);
    expect(sql.exec("SELECT run FROM laps WHERE _id='a'")).toEqual([{ run: 1 }]);
  });
});

test("new receipt stores use a single primary tree and retain replay and conflict checks", async () => {
  let calls = 0;
  const h = createHostedHarness({
    schema: benchSchema,
    entrypoint: {
      describe: async () => JSON.stringify([["counter:next", "mutation", "public"]]),
      run: async () => JSON.stringify({ value: ++calls }),
    },
    manifest: {
      queries: [], actions: [],
      mutations: [{ path: "counter:next", kind: "mutation", visibility: "public" }],
    },
  });
  await h.deploy();
  expect(h.sql.exec<{sql:string}>("SELECT sql FROM sqlite_master WHERE name='_live_fn_receipts'")[0]?.sql)
    .toContain("WITHOUT ROWID");
  const invoke = (n: number) => h.hosted.invoke("mutation", {
    path: "counter:next", args: { n }, idempotencyKey: "same-op",
  }, null, false, "", makeTrace());
  expect((await invoke(1)).value).toBe(1);
  h.hosted.init();
  expect((await invoke(1)).value).toBe(1);
  await expect(invoke(2)).rejects.toThrow(/different mutation/);
  expect(calls).toBe(1);
});
