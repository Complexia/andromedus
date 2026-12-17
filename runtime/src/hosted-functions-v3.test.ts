import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { FunctionDatabase, ReadCache, type SearchOperations } from "./function-db";
import {
  extractLockKeys,
  HostedFunctions,
  KeyLockManager,
  type FunctionTrace,
} from "./hosted-functions";
import type { LiveSql } from "./hub-core";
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
}) {
  const sql = createSqlite();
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
    now: () => Date.now(),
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
        save();
        return applied;
      });
      commitSeq++;
      const touched = new Set(changes.map((c) => c.table));
      for (const t of touched) dirtySeq.set(t, commitSeq);
      if (changes.length > 0) {
        hosted.changed(false, changes);
      }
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

// ---------------------------------------------------------------------------
// 1. Predicate-Level OCC + Per-Key Micro-Mutex Queuing
// ---------------------------------------------------------------------------

describe("v3 upgrade 1: predicate-level OCC & KeyLockManager", () => {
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
});
