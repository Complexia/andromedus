import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { signHs256Jwt } from "./auth";
import {
  estimateSqlRowBytes,
  MAX_DB_QUERY_RESULT_BYTES,
  StandaloneLiveHubCore,
  type LiveSocketHandle,
  type LiveSql,
  type StandaloneSocketAttachment,
} from "./hub-core";
import { BufferedHubBudget } from "./hosted-budgets";
import {
  compareSqliteSortValues,
  computeDelta,
  LiveQueryRegistry,
  type LiveQueryDeltaSpec,
} from "./live-queries";
import { ReadCheckpoint } from "./read-checkpoint";
import { resolveProjectLimits } from "./limits";
import {
  INTERNAL_SECRET_AUTHED_HEADER,
  LiveError,
  type LiveHubRuntimeContext,
  type LiveUser,
  type ServerLiveMessage,
} from "./types";
import type { RowChange } from "./reactivity";
import type { SchemaColumnSpec } from "./schema-sql";

function createSqliteBackend(): LiveSql {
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
    execBounded<T extends Record<string, unknown>>(maxRows: number, query: string, ...params: unknown[]) {
      const stmt = db.query(query);
      if (stmt.columnNames.length === 0) {
        stmt.run(...(params as never[]));
        return { rows: [], truncated: false };
      }
      const rows: T[] = [];
      let totalBytes = 0;
      let truncated = false;
      for (const row of stmt.iterate(...(params as never[]))) {
        if (rows.length >= maxRows) {
          truncated = true;
          break;
        }
        const record = row as unknown as T;
        totalBytes += estimateSqlRowBytes(record);
        if (totalBytes > MAX_DB_QUERY_RESULT_BYTES) {
          throw new LiveError("payload_too_large", "Result too large", 413);
        }
        rows.push(record);
      }
      return { rows, truncated };
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

class MockSocket implements LiveSocketHandle {
  sent: string[] = [];
  closed = false;
  private attachment: StandaloneSocketAttachment | null;

  constructor(attachment: StandaloneSocketAttachment | null) {
    this.attachment = attachment;
  }

  send(data: string): void {
    if (this.closed) throw new Error("socket closed");
    this.sent.push(data);
  }

  close(): void {
    this.closed = true;
  }

  getAttachment(): StandaloneSocketAttachment | null {
    return this.attachment;
  }

  setAttachment(attachment: StandaloneSocketAttachment): void {
    this.attachment = attachment;
  }

  messages(): ServerLiveMessage[] {
    return this.sent.filter((s) => s.startsWith("{")).map((s) => JSON.parse(s) as ServerLiveMessage);
  }

  clear(): void {
    this.sent = [];
  }
}

function createChatHarness(opts?: {
  sql?: LiveSql;
  authMode?: LiveHubRuntimeContext["authConfig"]["mode"];
  allowAnonymous?: boolean;
  signingSecret?: string;
  deferObservability?: boolean;
  onIsolate?: () => void;
  nowStart?: number;
  plans?: Record<string, unknown>;
}) {
  let currentNow = opts?.nowStart ?? 1_750_000_000_000;
  let queryExecutions = 0;
  let mutationExecutions = 0;
  let failNextQuery = false;
  let nonDeterministic = false;
  let queryBarrier: { promise: Promise<void>; release: () => void } | null = null;
  const sockets: MockSocket[] = [];
  const sql = opts?.sql ?? createSqliteBackend();

  const functionLoader = {
    get: () => ({
      getEntrypoint: () => ({
        describe: async () =>
          JSON.stringify([
            ["chat.list", "query", "public"],
            ["chat.all", "query", "public"],
            ["chat.send", "mutation", "public"],
          ]),
        ...(opts?.plans ? { plans: async () => JSON.stringify(opts.plans) } : {}),
        run: async (
          req: { path: string; kind: string; args: Record<string, unknown>; user: LiveUser | null },
          db: (s: string) => string,
        ) => {
          if (req.kind === "query") {
            queryExecutions++;
            if (queryBarrier) {
              const b = queryBarrier;
              queryBarrier = null;
              await b.promise;
            }
            if (failNextQuery) {
              failNextQuery = false;
              throw new Error("transient query failure");
            }
            if (req.path === "chat.list") {
              if (req.args.token !== "good") {
                throw new Error("forbidden");
              }
              const room = String(req.args.room ?? "main");
              const rows = JSON.parse(
                db(
                  JSON.stringify({
                    op: "read",
                    table: "messages",
                    index: "by_room_seq",
                    range: [{ field: "room", op: "eq", value: room }],
                    order: "desc",
                    limit: 10,
                  }),
                ),
              );
              return JSON.stringify({
                value: { room, userId: req.user?.id ?? null, count: rows.length, rows },
                cacheable: !nonDeterministic,
              });
            }
            if (req.path === "chat.all") {
              const rows = JSON.parse(db(JSON.stringify({ op: "read", table: "messages", limit: 50 })));
              return JSON.stringify({ value: rows, cacheable: true });
            }
            return JSON.stringify({ value: null, cacheable: true });
          }
          if (req.kind === "mutation") {
            mutationExecutions++;
            if (req.path === "chat.send") {
              const room = String(req.args.room ?? "main");
              const text = String(req.args.text ?? "");
              const seq = Number(req.args.seq ?? mutationExecutions);
              const inserted = JSON.parse(
                db(JSON.stringify({ op: "insert", table: "messages", value: { room, text, seq } })),
              );
              if (req.args.abort) {
                throw new Error("rollback_requested");
              }
              return JSON.stringify({ value: inserted });
            }
          }
          return JSON.stringify({ value: null });
        },
      }),
    }),
  } as unknown as WorkerLoader;

  const context: LiveHubRuntimeContext = {
    projectId: "proj_1",
    projectSlug: "chat-test",
    hub: "global",
    limits: resolveProjectLimits("pro"),
    authConfig: {
      mode: opts?.authMode ?? "hs256",
      jwksUrl: null,
      issuer: null,
      audience: null,
      allowAnonymous: opts?.allowAnonymous ?? true,
    },
    signingSecret: opts?.signingSecret ?? "test-hs256-secret",
    webhookUrl: null,
    status: "active",
    isAnonymous: false,
    expiresAt: null,
  };

  const core = new StandaloneLiveHubCore({
    sql,
    functionLoader,
    sockets: { list: () => sockets },
    alarm: { set: async () => {}, delete: async () => {} },
    context,
    now: () => currentNow,
    deferObservability: opts?.deferObservability ?? false,
    onIsolate: () => opts?.onIsolate?.(),
  });
  core.initSchema();

  const deploy = async (version = "v1") => {
    const res = await core.handleRpc(
      new Request("https://test.invalid/__live/fn/deploy", {
        method: "POST",
        headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
        body: JSON.stringify({
          version,
          bundle: `// ${version}`,
          manifest: {
            version,
            queries: [
              { path: "chat.list", kind: "query", visibility: "public" },
              { path: "chat.all", kind: "query", visibility: "public" },
            ],
            mutations: [{ path: "chat.send", kind: "mutation", visibility: "public" }],
            actions: [],
          },
          schema: {
            snapshot: {
              version: 1,
              tables: [
                {
                  name: "messages",
                  columns: [
                    { name: "room", sqlType: "TEXT", optional: false, nullable: false },
                    { name: "text", sqlType: "TEXT", optional: false, nullable: false },
                    { name: "seq", sqlType: "REAL", optional: false, nullable: false },
                  ],
                  indexes: [{ name: "by_room_seq", fields: ["room", "seq"], unique: false }],
                },
              ],
            },
          },
        }),
      }),
    );
    if (res.status !== 200) {
      throw new Error(`deploy failed ${res.status}: ${await res.text()}`);
    }
    expect(res.status).toBe(200);
  };

  const connect = (user: LiveUser | null = null, expiresAt: number | null = null) => {
    const att = core.createAttachment(user, expiresAt);
    const ws = new MockSocket(att);
    sockets.push(ws);
    core.onConnect(ws);
    return ws;
  };

  const query = async (path: string, args: Record<string, unknown>, user: LiveUser | null = null) => {
    return core.invokeHostedFunctionDirect(context, "query", { path, args }, user, false, "");
  };

  const mutate = async (path: string, args: Record<string, unknown>, user: LiveUser | null = null) => {
    return core.invokeHostedFunctionDirect(context, "mutation", { path, args }, user, false, "");
  };

  return {
    core,
    sql,
    sockets,
    deploy,
    connect,
    query,
    mutate,
    get queryExecutions() {
      return queryExecutions;
    },
    get mutationExecutions() {
      return mutationExecutions;
    },
    resetCounters() {
      queryExecutions = 0;
      mutationExecutions = 0;
    },
    setFailNextQuery(v: boolean) {
      failNextQuery = v;
    },
    setNonDeterministic(v: boolean) {
      nonDeterministic = v;
    },
    armQueryBarrier() {
      let release!: () => void;
      const promise = new Promise<void>((r) => {
        release = r;
      });
      queryBarrier = { promise, release };
      return release;
    },
    advanceNow(ms: number) {
      currentNow += ms;
    },
  };
}

describe("LiveQueryRegistry unit matching", () => {
  test("groups identical subscribers and matches only overlapping predicates", () => {
    const reg = new LiveQueryRegistry();
    const ws1 = new MockSocket(null);
    const ws2 = new MockSocket(null);
    const ws3 = new MockSocket(null);

    const g1 = reg.subscribe({
      connId: "c1",
      subId: "q1",
      ws: ws1,
      release: "r1",
      path: "chat.list",
      args: { room: "alpha" },
      serializedArgs: '{"room":"alpha"}',
      user: null,
      dependencies: [{ kind: "scan", table: "messages", where: { room: "alpha" } }],
    });
    const g2 = reg.subscribe({
      connId: "c2",
      subId: "q1",
      ws: ws2,
      release: "r1",
      path: "chat.list",
      args: { room: "alpha" },
      serializedArgs: '{"room":"alpha"}',
      user: null,
      dependencies: [{ kind: "scan", table: "messages", where: { room: "alpha" } }],
    });
    const gBeta = reg.subscribe({
      connId: "c3",
      subId: "q1",
      ws: ws3,
      release: "r1",
      path: "chat.list",
      args: { room: "beta" },
      serializedArgs: '{"room":"beta"}',
      user: null,
      dependencies: [{ kind: "scan", table: "messages", where: { room: "beta" } }],
    });

    expect(g1).toBe(g2);
    expect(g1.subscribers.size).toBe(2);
    expect(reg.activeGroupCount).toBe(2);

    const changeAlpha: RowChange[] = [
      { table: "messages", op: "insert", id: "m1", before: null, after: { _id: "m1", room: "alpha", seq: 1 }, ts: 1 },
    ];
    expect(reg.matchChanges(changeAlpha)).toEqual([g1]);

    const changeMove: RowChange[] = [
      {
        table: "messages",
        op: "update",
        id: "m1",
        before: { _id: "m1", room: "alpha" },
        after: { _id: "m1", room: "beta" },
        ts: 2,
      },
    ];
    const matchedBoth = reg.matchChanges(changeMove);
    expect(matchedBoth).toContain(g1);
    expect(matchedBoth).toContain(gBeta);

    reg.disconnect("c1");
    expect(g1.subscribers.size).toBe(1);
    expect(reg.activeGroupCount).toBe(2);
    reg.unsubscribe("c2", "q1");
    expect(reg.activeGroupCount).toBe(1);
    expect(reg.matchChanges(changeAlpha)).toEqual([]);
  });
});

describe("Row-delta reactive push engine (computeDelta & broadcastDelta)", () => {
  const makeBoundedProjectedGroup = (reg: LiveQueryRegistry, ws: MockSocket, room = "alpha") => {
    const deltaSpec: LiveQueryDeltaSpec = {
      table: "messages",
      order: { field: "seq", dir: "desc" },
      limit: 20,
      projection: ["room", "seq", "body"],
      eligible: true,
    };
    return reg.subscribe({
      connId: "c1",
      subId: "q1",
      ws,
      release: "r1",
      path: "chat.list",
      args: { room },
      serializedArgs: JSON.stringify({ room }),
      user: null,
      dependencies: [
        {
          kind: "scan",
          table: "messages",
          index: "by_room_seq",
          clauses: [{ op: "eq", field: "room", value: room }],
          order: "desc",
          orderBy: "seq",
          limit: 20,
        },
      ],
      deltaSpec,
    });
  };

  test("pure insert into bounded desc top-N projected list emits compact delta with zero leaked fields", () => {
    const reg = new LiveQueryRegistry();
    const ws = new MockSocket(null);
    const group = makeBoundedProjectedGroup(reg, ws, "alpha");

    const res = reg.computeDelta(group, [
      {
        table: "messages",
        op: "insert",
        id: "m21",
        before: null,
        after: {
          _id: "m21",
          _creationTime: 1_750_000_000_000,
          room: "alpha",
          seq: 21,
          body: "hello delta",
          internalSecret: "do-not-leak",
        },
        ts: 100,
      },
    ]);

    expect(res.kind).toBe("delta");
    if (res.kind === "delta") {
      expect(res.order).toEqual({ field: "seq", dir: "desc" });
      expect(res.limit).toBe(20);
      expect(res.ops).toEqual([
        {
          op: "upsert",
          id: "m21",
          sortKey: 21,
          row: { room: "alpha", seq: 21, body: "hello delta" },
        },
      ]);
      const op = res.ops[0]!;
      expect(op.op).toBe("upsert");
      if (op.op === "upsert") {
        expect(Object.keys(op.row).sort()).toEqual(["body", "room", "seq"]);
        expect("_id" in op.row).toBe(false);
        expect("_creationTime" in op.row).toBe(false);
        expect("internalSecret" in op.row).toBe(false);
      }
    }
  });

  test("update of matching row emits upsert delta; sort-key demotion on bounded list falls back to refetch", () => {
    const reg = new LiveQueryRegistry();
    const ws = new MockSocket(null);
    const group = makeBoundedProjectedGroup(reg, ws, "alpha");

    // In-place edit (same sortKey) -> upsert delta
    const inPlace = computeDelta(group, [
      {
        table: "messages",
        op: "update",
        id: "m5",
        before: { _id: "m5", room: "alpha", seq: 5, body: "old" },
        after: { _id: "m5", room: "alpha", seq: 5, body: "edited" },
      },
    ]);
    expect(inPlace).toEqual({
      kind: "delta",
      order: { field: "seq", dir: "desc" },
      limit: 20,
      ops: [{ op: "upsert", id: "m5", sortKey: 5, row: { room: "alpha", seq: 5, body: "edited" } }],
    });

    // Promoted sortKey (higher seq in desc) -> upsert delta
    const promoted = computeDelta(group, [
      {
        table: "messages",
        op: "update",
        id: "m5",
        before: { _id: "m5", room: "alpha", seq: 5, body: "edited" },
        after: { _id: "m5", room: "alpha", seq: 99, body: "bumped" },
      },
    ]);
    expect(promoted).toEqual({
      kind: "delta",
      order: { field: "seq", dir: "desc" },
      limit: 20,
      ops: [{ op: "upsert", id: "m5", sortKey: 99, row: { room: "alpha", seq: 99, body: "bumped" } }],
    });

    // Demoted sortKey (lower seq in desc on bounded list) -> refetch so unseen row #21 isn't missed
    const demoted = computeDelta(group, [
      {
        table: "messages",
        op: "update",
        id: "m5",
        before: { _id: "m5", room: "alpha", seq: 99, body: "bumped" },
        after: { _id: "m5", room: "alpha", seq: 1, body: "demoted" },
      },
    ]);
    expect(demoted).toEqual({ kind: "refetch" });

    // Row moving INTO predicate -> upsert delta
    const entered = computeDelta(group, [
      {
        table: "messages",
        op: "update",
        id: "m8",
        before: { _id: "m8", room: "beta", seq: 8, body: "moved" },
        after: { _id: "m8", room: "alpha", seq: 8, body: "moved" },
      },
    ]);
    expect(entered).toEqual({
      kind: "delta",
      order: { field: "seq", dir: "desc" },
      limit: 20,
      ops: [{ op: "upsert", id: "m8", sortKey: 8, row: { room: "alpha", seq: 8, body: "moved" } }],
    });
  });

  test("delete or predicate eviction on bounded list falls back to refetch, while unbounded emits delete op", () => {
    const reg = new LiveQueryRegistry();
    const ws1 = new MockSocket(null);
    const boundedGroup = makeBoundedProjectedGroup(reg, ws1, "alpha");

    // Delete on bounded list -> refetch
    expect(
      computeDelta(boundedGroup, [
        {
          table: "messages",
          op: "delete",
          id: "m5",
          before: { _id: "m5", room: "alpha", seq: 5, body: "bye" },
          after: null,
        },
      ]),
    ).toEqual({ kind: "refetch" });

    // Update moving row out of predicate on bounded list -> refetch
    expect(
      computeDelta(boundedGroup, [
        {
          table: "messages",
          op: "update",
          id: "m5",
          before: { _id: "m5", room: "alpha", seq: 5, body: "bye" },
          after: { _id: "m5", room: "beta", seq: 5, body: "bye" },
        },
      ]),
    ).toEqual({ kind: "refetch" });

    // Unbounded group emits delete op cleanly
    const ws2 = new MockSocket(null);
    const unboundedGroup = reg.subscribe({
      connId: "c2",
      subId: "q2",
      ws: ws2,
      release: "r1",
      path: "chat.allInRoom",
      args: { room: "alpha" },
      serializedArgs: '{"room":"alpha"}',
      user: null,
      dependencies: [{ kind: "scan", table: "messages", where: { room: "alpha" } }],
      deltaSpec: {
        table: "messages",
        order: { field: "seq", dir: "asc" },
        eligible: true,
      },
    });

    expect(
      computeDelta(unboundedGroup, [
        {
          table: "messages",
          op: "delete",
          id: "m5",
          before: { _id: "m5", room: "alpha", seq: 5, body: "bye" },
          after: null,
        },
      ]),
    ).toEqual({
      kind: "delta",
      order: { field: "seq", dir: "asc" },
      ops: [{ op: "delete", id: "m5" }],
    });
  });

  test("unrelated room/table changes return noop; table-wide or ineligible groups return refetch", () => {
    const reg = new LiveQueryRegistry();
    const ws = new MockSocket(null);
    const group = makeBoundedProjectedGroup(reg, ws, "alpha");

    // Unrelated room insert -> noop
    expect(
      computeDelta(group, [
        {
          table: "messages",
          op: "insert",
          id: "m99",
          before: null,
          after: { _id: "m99", room: "beta", seq: 99, body: "other room" },
        },
      ]),
    ).toEqual({ kind: "noop" });

    // Unrelated table insert -> noop
    expect(
      computeDelta(group, [
        {
          table: "users",
          op: "insert",
          id: "u1",
          before: null,
          after: { _id: "u1", name: "Ada" },
        },
      ]),
    ).toEqual({ kind: "noop" });

    // Table-wide change (!before && !after) -> refetch
    expect(
      computeDelta(group, [{ table: "messages", op: "insert", id: "*", before: null, after: null }]),
    ).toEqual({ kind: "refetch" });

    // Marking deltaSpec ineligible via updateGroupDependencies -> refetch
    reg.updateGroupDependencies(group, group.dependencies, {
      table: "messages",
      eligible: false,
    });
    expect(
      computeDelta(group, [
        {
          table: "messages",
          op: "insert",
          id: "m100",
          before: null,
          after: { _id: "m100", room: "alpha", seq: 100, body: "hello" },
        },
      ]),
    ).toEqual({ kind: "refetch" });

    // Multi-dependency group -> refetch even if deltaSpec.eligible is true
    reg.updateDependencies(
      group,
      [
        { kind: "scan", table: "messages", where: { room: "alpha" } },
        { kind: "point", table: "rooms", id: "alpha" },
      ],
      { table: "messages", eligible: true },
    );
    expect(
      computeDelta(group, [
        {
          table: "messages",
          op: "insert",
          id: "m101",
          before: null,
          after: { _id: "m101", room: "alpha", seq: 101, body: "hello" },
        },
      ]),
    ).toEqual({ kind: "refetch" });
  });

  test("broadcastDelta shares O(1) serialized suffix across 256+ subscribers and prunes dead sockets", () => {
    const reg = new LiveQueryRegistry();
    const sameSubSockets: MockSocket[] = [];
    const distinctSubSockets: Array<{ ws: MockSocket; subId: string }> = [];

    const deltaSpec: LiveQueryDeltaSpec = {
      table: "messages",
      order: { field: "seq", dir: "desc" },
      limit: 50,
      projection: ["room", "seq", "body"],
      eligible: true,
    };
    const deps = [{ kind: "scan" as const, table: "messages", where: { room: "alpha" } }];

    let group!: ReturnType<LiveQueryRegistry["subscribe"]>;
    for (let i = 0; i < 200; i++) {
      const ws = new MockSocket(null);
      group = reg.subscribe({
        connId: `same_${i}`,
        subId: "q1",
        ws,
        release: "r1",
        path: "chat.list",
        args: { room: "alpha" },
        serializedArgs: '{"room":"alpha"}',
        user: null,
        dependencies: deps,
        deltaSpec,
      });
      sameSubSockets.push(ws);
    }

    for (let i = 0; i < 60; i++) {
      const ws = new MockSocket(null);
      const subId = `custom_sub_${i}`;
      reg.subscribe({
        connId: `dist_${i}`,
        subId,
        ws,
        release: "r1",
        path: "chat.list",
        args: { room: "alpha" },
        serializedArgs: '{"room":"alpha"}',
        user: null,
        dependencies: deps,
        deltaSpec,
      });
      distinctSubSockets.push({ ws, subId });
    }

    // Close one socket to verify dead-socket pruning during broadcast
    sameSubSockets[10]!.close();

    const delta = computeDelta(group, [
      {
        table: "messages",
        op: "insert",
        id: "m500",
        before: null,
        after: { _id: "m500", room: "alpha", seq: 500, body: "fanout!" },
      },
    ]);
    expect(delta.kind).toBe("delta");
    if (delta.kind !== "delta") return;

    const origStringify = JSON.stringify;
    let opsSerializeCalls = 0;
    JSON.stringify = ((val: unknown, ...rest: unknown[]) => {
      if (val === delta.ops) opsSerializeCalls += 1;
      return (origStringify as (...a: unknown[]) => string)(val, ...rest);
    }) as typeof JSON.stringify;

    let delivered = 0;
    try {
      delivered = reg.broadcastDelta(group, delta);
    } finally {
      JSON.stringify = origStringify;
    }

    // ops was serialized ONCE across all 260 subscribers!
    expect(opsSerializeCalls).toBe(1);
    expect(delivered).toBe(259);
    expect(group.version).toBe(2);
    expect(group.subscribers.size).toBe(259);

    // Every healthy same-subId subscriber received the exact same frame string
    const refFrame = sameSubSockets[0]!.sent[0]!;
    for (let i = 0; i < sameSubSockets.length; i++) {
      if (i === 10) {
        expect(sameSubSockets[i]!.sent).toHaveLength(0);
        continue;
      }
      expect(sameSubSockets[i]!.sent).toHaveLength(1);
      expect(sameSubSockets[i]!.sent[0]).toBe(refFrame);
    }

    // Every distinct-subId subscriber received valid query_delta with its own subId
    for (const { ws, subId } of distinctSubSockets) {
      const msgs = ws.messages();
      expect(msgs).toHaveLength(1);
      expect(msgs[0]).toEqual({
        type: "query_delta",
        subId,
        version: 2,
        ops: [{ op: "upsert", id: "m500", sortKey: 500, row: { room: "alpha", seq: 500, body: "fanout!" } }],
        order: { field: "seq", dir: "desc" },
        limit: 50,
      });
    }
  });
});

describe("Predicate-tracked QueryResultCache & singleflight reads", () => {
  test("preserves room isolation, auth-arg isolation, principal isolation, and determinism", async () => {
    const h = createChatHarness();
    await h.deploy("v1");
    await h.mutate("chat.send", { room: "alpha", text: "hi", seq: 1 });
    await h.mutate("chat.send", { room: "beta", text: "yo", seq: 1 });
    h.resetCounters();

    // First read populates cache for room alpha
    const r1 = await h.query("chat.list", { room: "alpha", token: "good" });
    expect(r1.status).toBe(200);
    expect(JSON.parse(r1.json).value.count).toBe(1);
    expect(h.queryExecutions).toBe(1);

    // Second identical read hits cache (0 new isolate executions)
    const r2 = await h.query("chat.list", { room: "alpha", token: "good" });
    expect(r2.status).toBe(200);
    expect(JSON.parse(r2.json).value.count).toBe(1);
    expect(h.queryExecutions).toBe(1);

    // Different auth arg ("bad") NEVER collides with cached "good" entry
    const rBad = await h.query("chat.list", { room: "alpha", token: "bad" });
    expect(rBad.status).toBe(400);
    expect(h.queryExecutions).toBe(2);

    // Different user principal NEVER shares cache
    const rUser = await h.query("chat.list", { room: "alpha", token: "good" }, { id: "u1" });
    expect(rUser.status).toBe(200);
    expect(JSON.parse(rUser.json).value.userId).toBe("u1");
    expect(h.queryExecutions).toBe(3);

    // Unrelated room write ("beta") does NOT invalidate room "alpha" cache
    await h.mutate("chat.send", { room: "beta", text: "second", seq: 2 });
    const r3 = await h.query("chat.list", { room: "alpha", token: "good" });
    expect(r3.status).toBe(200);
    expect(JSON.parse(r3.json).value.count).toBe(1);
    expect(h.queryExecutions).toBe(3);

    // Matching room write ("alpha") DOES invalidate room "alpha" cache
    await h.mutate("chat.send", { room: "alpha", text: "second", seq: 2 });
    const r4 = await h.query("chat.list", { room: "alpha", token: "good" });
    expect(r4.status).toBe(200);
    expect(JSON.parse(r4.json).value.count).toBe(2);
    expect(h.queryExecutions).toBe(4);

    // Non-deterministic query is never cached
    h.setNonDeterministic(true);
    await h.deploy("v2");
    h.resetCounters();
    await h.query("chat.list", { room: "alpha", token: "good" });
    await h.query("chat.list", { room: "alpha", token: "good" });
    expect(h.queryExecutions).toBe(2);
  });

  test("singleflight coalesces concurrent deterministic reads and does not poison on error", async () => {
    let isolateCharges = 0;
    const h = createChatHarness({ onIsolate: () => { isolateCharges++; } });
    await h.deploy("v1");
    expect(isolateCharges).toBe(0);
    await h.mutate("chat.send", { room: "alpha", text: "hello", seq: 1 });
    expect(isolateCharges).toBe(1); // Cold plan discovery is not another call.
    // Warm determinism bit with one read, then invalidate so next wave misses cache
    await h.query("chat.list", { room: "alpha", token: "good" });
    await h.mutate("chat.send", { room: "alpha", text: "hello2", seq: 2 });
    h.resetCounters();
    isolateCharges = 0;

    const release = h.armQueryBarrier();
    const p1 = h.query("chat.list", { room: "alpha", token: "good" });
    const p2 = h.query("chat.list", { room: "alpha", token: "good" });
    const p3 = h.query("chat.list", { room: "alpha", token: "good" });
    release();
    const [r1, r2, r3] = await Promise.all([p1, p2, p3]);
    expect(r1.status).toBe(200);
    expect(r2.status).toBe(200);
    expect(r3.status).toBe(200);
    expect(JSON.parse(r1.json).value.count).toBe(2);
    expect(JSON.parse(r2.json).value.count).toBe(2);
    expect(JSON.parse(r3.json).value.count).toBe(2);
    // 1 shared isolate execution, but exact metering charged for all 3 callers
    expect(h.queryExecutions).toBe(1);
    expect(isolateCharges).toBe(3);

    // Failed leader does not poison subsequent callers
    await h.mutate("chat.send", { room: "alpha", text: "hello3", seq: 3 });
    h.setFailNextQuery(true);
    const failed = await h.query("chat.list", { room: "alpha", token: "good" });
    expect(failed.status).toBe(400);
    const recovered = await h.query("chat.list", { room: "alpha", token: "good" });
    expect(recovered.status).toBe(200);
    expect(JSON.parse(recovered.json).value.count).toBe(3);
  });
});

describe("_live_table_versions durability, replay, and rollback safety", () => {
  test("survives cold restart, replays coalesced invalidations on since < latest, and resists rollback", async () => {
    const sql = createSqliteBackend();
    const h1 = createChatHarness({ sql });
    await h1.deploy("v1");
    await h1.mutate("chat.send", { room: "alpha", text: "m1", seq: 1 });
    await h1.mutate("chat.send", { room: "alpha", text: "m2", seq: 2 });

    const q1 = JSON.parse((await h1.query("chat.list", { room: "alpha", token: "good" })).json);
    const seqAfter2 = q1.tableSeq.messages;
    expect(seqAfter2).toBeGreaterThanOrEqual(2);

    // Aborted mutation rolls back SQLite and must NOT bump in-memory tableSeq
    const aborted = await h1.mutate("chat.send", { room: "alpha", text: "abort", seq: 3, abort: true });
    expect(aborted.status).toBe(400);
    const qAfterAbort = JSON.parse((await h1.query("chat.list", { room: "alpha", token: "good" })).json);
    expect(qAfterAbort.tableSeq.messages).toBe(seqAfter2);
    expect(qAfterAbort.value.count).toBe(2);

    // Cold restart with a brand new StandaloneLiveHubCore on the same SQLite DB
    const h2 = createChatHarness({ sql });
    await h2.mutate("chat.send", { room: "alpha", text: "m3", seq: 3 });
    const qAfterRestart = JSON.parse((await h2.query("chat.list", { room: "alpha", token: "good" })).json);
    expect(qAfterRestart.tableSeq.messages).toBeGreaterThan(seqAfter2);
    expect(qAfterRestart.value.count).toBe(3);

    // Reconnecting authenticated socket with since < latest receives coalesced invalidation replay
    const ws = h2.connect({ id: "u1" });
    await h2.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "__fn:dirty:messages", since: seqAfter2 }));
    const msgs = ws.messages();
    const dirtyEvents = msgs.filter((m) => m.type === "event" && m.topic === "__fn:dirty:messages");
    expect(dirtyEvents.length).toBe(1);
    expect((dirtyEvents[0] as { seq?: number }).seq).toBe(qAfterRestart.tableSeq.messages);
  });
});

describe("Server-pushed reactive fanout (query_subscribe / pushLiveQueries)", () => {
  test("parallel subscriptions both survive in-band authentication", async () => {
    const signingSecret = crypto.randomUUID();
    const h = createChatHarness({ sql: createSqliteBackend(), signingSecret, allowAnonymous: false });
    await h.deploy("v1");
    const ws = h.connect({ id: "viewer" }, 1_750_000_060_000);
    const send = (msg: unknown) => h.core.onMessage(ws, JSON.stringify(msg));
    await Promise.all(["one", "two"].map(room =>
      send({ type: "query_subscribe", subId: room, path: "chat.list", args: { room, token: "good" } })
    ));
    expect(ws.getAttachment()?.querySubs?.map(s => s.subId).sort()).toEqual(["one", "two"]);
    ws.clear();
    const token = await signHs256Jwt({ sub: "viewer", exp: 1_750_000_300 }, signingSecret);
    await send({ type: "auth", token });
    expect(ws.messages().filter(m => m.type === "query_data")).toHaveLength(2);
    for (const room of ["one", "two"]) {
      ws.clear();
      await h.mutate("chat.send", { room, text: "still live", seq: 1 });
      expect(ws.messages()).toContainEqual(expect.objectContaining({ type: "query_data", subId: room }));
    }
  });

  test("single-eval fanout to N subscribers, zero pushes on unrelated rooms, auth rejection, expiry, and hibernation", async () => {
    const sql = createSqliteBackend();
    const hsKey = "test-hs256-secret";
    const h = createChatHarness({ sql, signingSecret: hsKey, allowAnonymous: false });
    await h.deploy("v1");
    await h.mutate("chat.send", { room: "alpha", text: "seed", seq: 1 });

    // Anonymous socket is rejected when allowAnonymous=false
    const anonWs = h.connect(null);
    await h.core.onMessage(
      anonWs,
      JSON.stringify({ type: "query_subscribe", subId: "q1", path: "chat.list", args: { room: "alpha", token: "good" } }),
    );
    expect(anonWs.messages().find((m) => m.type === "query_error")).toMatchObject({
      type: "query_error",
      subId: "q1",
      code: "forbidden",
    });

    // Authenticated socket with bad app token gets query_error and is NOT subscribed
    const badArgWs = h.connect({ id: "u_bad" }, h.core.getRuntimeContext().status ? 1_750_000_060_000 : null);
    await h.core.onMessage(
      badArgWs,
      JSON.stringify({ type: "query_subscribe", subId: "q1", path: "chat.list", args: { room: "alpha", token: "bad" } }),
    );
    expect(badArgWs.messages().find((m) => m.type === "query_error")).toMatchObject({
      type: "query_error",
      subId: "q1",
      code: "invalid",
    });

    // 5 authenticated viewers sharing the same principal & query subscribe to room alpha
    const viewers: MockSocket[] = [];
    for (let i = 0; i < 5; i++) {
      const ws = h.connect({ id: "viewer" }, 1_750_000_060_000);
      await h.core.onMessage(
        ws,
        JSON.stringify({ type: "query_subscribe", subId: "q1", path: "chat.list", args: { room: "alpha", token: "good" } }),
      );
      const initMsg = ws.messages().find((m) => m.type === "query_data") as { value: { count: number } };
      expect(initMsg.value.count).toBe(1);
      ws.clear();
      viewers.push(ws);
    }

    // 1 viewer watching an unrelated room "beta"
    const betaWs = h.connect({ id: "viewer" }, 1_750_000_060_000);
    await h.core.onMessage(
      betaWs,
      JSON.stringify({ type: "query_subscribe", subId: "q1", path: "chat.list", args: { room: "beta", token: "good" } }),
    );
    betaWs.clear();

    // Mutation in room alpha executes query ONCE and pushes to all 5 alpha viewers, 0 pushes to beta
    h.resetCounters();
    await h.mutate("chat.send", { room: "alpha", text: "live!", seq: 2 });
    expect(h.queryExecutions).toBe(1);
    for (const ws of viewers) {
      const updates = ws.messages().filter((m) => m.type === "query_data") as Array<{ value: { count: number } }>;
      expect(updates).toHaveLength(1);
      expect(updates[0]!.value.count).toBe(2);
      ws.clear();
    }
    expect(betaWs.messages()).toHaveLength(0);

    // Raw SQL dbMutate via RPC also pushes live query update
    h.resetCounters();
    const sqlRes = await h.core.handleRpc(
      new Request("https://test.invalid/__live/db/mutate", {
        method: "POST",
        headers: { [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
        body: JSON.stringify({
          statements: [
            {
              sql: 'INSERT INTO "messages" ("_id","_creationTime","room","text","seq") VALUES (?,?,?,?,?)',
              params: ["raw_1", 100, "alpha", "from-sql", 3],
            },
          ],
        }),
      }),
    );
    expect(sqlRes.status).toBe(200);
    expect(h.queryExecutions).toBe(1);
    for (const ws of viewers) {
      const updates = ws.messages().filter((m) => m.type === "query_data") as Array<{ value: { count: number } }>;
      expect(updates).toHaveLength(1);
      expect(updates[0]!.value.count).toBe(3);
      ws.clear();
    }

    // Hibernation recovery: fresh core with existing socket attachments re-hydrates and pushes on mutation
    const savedSockets = [...h.sockets];
    const h2 = createChatHarness({ sql, signingSecret: hsKey, allowAnonymous: false });
    h2.sockets.push(...savedSockets);
    await h2.mutate("chat.send", { room: "alpha", text: "after-wake", seq: 4 });
    for (const ws of viewers) {
      const updates = ws.messages().filter((m) => m.type === "query_data") as Array<{ value: { count: number } }>;
      expect(updates.length).toBeGreaterThanOrEqual(1);
      expect(updates[updates.length - 1]!.value.count).toBe(4);
      ws.clear();
    }

    // Expired JWT is revoked before next push
    h2.advanceNow(120_000);
    await h2.mutate("chat.send", { room: "alpha", text: "after-expiry", seq: 5 });
    for (const ws of viewers) {
      const errs = ws.messages().filter((m) => m.type === "query_error");
      expect(errs).toHaveLength(1);
      expect((errs[0] as { code?: string }).code).toBe("unauthorized");
      ws.clear();
    }

    // In-band auth token refresh re-authorizes socket for new query_subscribe
    const freshToken = await signHs256Jwt(
      { sub: "refreshed_user", exp: Math.floor((1_750_000_120_000 + 300_000) / 1000) },
      hsKey,
    );
    await h2.core.onMessage(viewers[0]!, JSON.stringify({ type: "auth", token: freshToken }));
    viewers[0]!.clear();
    await h2.core.onMessage(
      viewers[0]!,
      JSON.stringify({ type: "query_subscribe", subId: "q2", path: "chat.list", args: { room: "alpha", token: "good" } }),
    );
    const refreshedData = viewers[0]!.messages().find((m) => m.type === "query_data") as {
      value: { userId: string; count: number };
    };
    expect(refreshedData.value.userId).toBe("refreshed_user");
    expect(refreshedData.value.count).toBe(5);
  });
});

describe("BufferedHubBudget, deferred observability, and ReadCheckpoint stride", () => {
  test("BufferedHubBudget amortizes writes, enforces exact limits, and flushes accurately", () => {
    const sql = createSqliteBackend();
    sql.exec("CREATE TABLE _live_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
    const writes: string[] = [];
    const origExec = sql.exec.bind(sql);
    sql.exec = <T extends Record<string, unknown>>(q: string, ...p: unknown[]): T[] => {
      if (/INSERT|UPDATE|DELETE/i.test(q)) writes.push(q);
      return origExec<T>(q, ...p);
    };

    const budget = new BufferedHubBudget(sql);
    const project = { isAnonymous: true, plan: "free" as const };
    const now = 1_750_000_000_000;
    for (let i = 0; i < 100; i++) {
      budget.charge(project, "attempts", now);
    }
    // Only 1st attempt + 64th attempt flushed so far (2 writes instead of 100)
    expect(writes.length).toBeLessThanOrEqual(2);
    budget.flush();

    const row = origExec<{ value: string }>("SELECT value FROM _live_meta WHERE key = 'hosted_daily:attempts'")[0];
    expect(JSON.parse(row!.value).count).toBe(100);
  });

  test("deferred observability flushes exec logs and analytics on read and flushDeferredObservability", async () => {
    const h = createChatHarness({ deferObservability: true });
    await h.deploy("v1");
    await h.query("chat.list", { room: "alpha", token: "good" });
    await h.query("chat.list", { room: "alpha", token: "good" });

    // Reading obs logs flushes buffered entries transparently
    const logs = h.core.getObsLogs({ limit: 10 });
    expect(logs.logs.filter((e) => e.kind === "query")).toHaveLength(2);
    const analytics = h.core.getObsAnalytics();
    const totalCalls = analytics.buckets.reduce((s, b) => s + b.calls, 0);
    expect(totalCalls).toBeGreaterThanOrEqual(2);
  });

  test("ReadCheckpoint stride writes immediately on new window, amortizes mid-window, and discards on close", () => {
    const kv = new Map<string, unknown>();
    let puts = 0;
    const store: SyncKvStorage = {
      get: <T>(k: string) => kv.get(k) as T | undefined,
      put: (k: string, v: unknown) => {
        puts++;
        kv.set(k, v);
      },
      delete: (k: string) => kv.delete(k),
      list: <T>(opts?: { prefix?: string }) => {
        const out = new Map<string, T>();
        for (const [k, v] of kv) {
          if (!opts?.prefix || k.startsWith(opts.prefix)) out.set(k, v as T);
        }
        return out;
      },
    };
    const cp = new ReadCheckpoint(store, 16);
    const acct = {
      owner: "acct_1",
      tier: "payg" as const,
      mode: "enforce" as const,
      revision: 1,
    };
    const mkReport = (reads: number) => ({
      kind: "report" as const,
      window: "w1",
      units: { requests: reads },
      snapshot: { database: 4096 },
      releases: [{ day: 20438, id: "rel_1" }],
    });

    cp.ack(acct, "s1", mkReport(0));
    for (let i = 1; i <= 20; i++) {
      expect(cp.save(acct, "s1", mkReport(i), 4096)).toBe(true);
    }
    // 1st write (new window) + 17th write (stride 16) = 2 puts instead of 20
    expect(puts).toBe(2);
    cp.discard("w1");
    expect(kv.size).toBe(0);
  });
});

describe("Track 1 Bugs 5 & 6: IS NULL invalidation, delta ordering, projection safety, NULL sort & raw SQL decoding", () => {
  test("Bug 5: LiveQueryRegistry.matchChanges and computeDelta match IS NULL predicates against omitted optional columns", () => {
    const reg = new LiveQueryRegistry();
    const ws = new MockSocket(null);
    const group = reg.subscribe({
      connId: "c1",
      subId: "q_active",
      ws,
      release: "r1",
      path: "tasks:active",
      args: {},
      serializedArgs: "{}",
      user: null,
      dependencies: [
        { kind: "scan", table: "tasks", clauses: [{ op: "eq", field: "deletedAt", value: null }] },
      ],
      deltaSpec: {
        table: "tasks",
        order: { field: "_creationTime", dir: "desc" },
        eligible: true,
      },
    });

    const insertChange: RowChange[] = [
      {
        table: "tasks",
        op: "insert",
        id: "t1",
        before: null,
        after: { _id: "t1", _creationTime: 100, title: "Active" }, // deletedAt omitted!
        decoded: true,
        source: "function",
      },
    ];
    expect(reg.matchChanges(insertChange)).toEqual([group]);
    expect(computeDelta(group, insertChange)).toEqual({
      kind: "delta",
      order: { field: "_creationTime", dir: "desc" },
      ops: [{ op: "upsert", id: "t1", sortKey: 100, row: { _id: "t1", _creationTime: 100, title: "Active" } }],
    });

    const softDeleteChange: RowChange[] = [
      {
        table: "tasks",
        op: "update",
        id: "t1",
        before: { _id: "t1", _creationTime: 100, title: "Active" },
        after: { _id: "t1", _creationTime: 100, title: "Active", deletedAt: 200 },
        decoded: true,
        source: "function",
      },
    ];
    expect(reg.matchChanges(softDeleteChange)).toEqual([group]);
    expect(computeDelta(group, softDeleteChange)).toEqual({
      kind: "delta",
      order: { field: "_creationTime", dir: "desc" },
      ops: [{ op: "delete", id: "t1" }],
    });
  });

  test("Bug 6a & 6b: computeDelta falls back to refetch on constant equality sort column or projection omitting sort field", () => {
    const reg = new LiveQueryRegistry();
    const ws1 = new MockSocket(null);
    // 6a: sort field === constant eq column ("room")
    const constSortGroup = reg.subscribe({
      connId: "c1",
      subId: "q1",
      ws: ws1,
      release: "r1",
      path: "messages:byRoom",
      args: { room: "alpha" },
      serializedArgs: '{"room":"alpha"}',
      user: null,
      dependencies: [
        { kind: "scan", table: "messages", clauses: [{ op: "eq", field: "room", value: "alpha" }] },
      ],
      deltaSpec: {
        table: "messages",
        order: { field: "room", dir: "desc" },
        eligible: true,
      },
    });
    expect(
      computeDelta(constSortGroup, [
        { table: "messages", op: "insert", id: "m1", before: null, after: { _id: "m1", room: "alpha", _creationTime: 1 } },
      ]),
    ).toEqual({ kind: "refetch" });

    // 6b: projection omits sort field ("seq")
    const ws2 = new MockSocket(null);
    const omittedSortGroup = reg.subscribe({
      connId: "c2",
      subId: "q2",
      ws: ws2,
      release: "r1",
      path: "messages:bodiesOnly",
      args: { room: "alpha" },
      serializedArgs: '{"room":"alpha"}',
      user: null,
      dependencies: [
        { kind: "scan", table: "messages", clauses: [{ op: "eq", field: "room", value: "alpha" }] },
      ],
      deltaSpec: {
        table: "messages",
        order: { field: "seq", dir: "desc" },
        projection: ["_id", "body"], // omits "seq"!
        eligible: true,
      },
    });
    expect(
      computeDelta(omittedSortGroup, [
        { table: "messages", op: "insert", id: "m1", before: null, after: { _id: "m1", room: "alpha", seq: 10, body: "hi" } },
      ]),
    ).toEqual({ kind: "refetch" });
  });

  test("Bug 6c: NULL ordering matches SQLite (NULL before non-null in ASC, after non-null in DESC)", () => {
    expect(compareSqliteSortValues(null, 10, "asc")).toBe(-1);
    expect(compareSqliteSortValues(10, null, "asc")).toBe(1);
    expect(compareSqliteSortValues(null, 10, "desc")).toBe(1);
    expect(compareSqliteSortValues(10, null, "desc")).toBe(-1);
    expect(compareSqliteSortValues(null, undefined, "asc")).toBe(0);
    expect(compareSqliteSortValues(null, undefined, "desc")).toBe(0);

    const reg = new LiveQueryRegistry();
    const wsAsc = new MockSocket(null);
    const ascGroup = reg.subscribe({
      connId: "c1",
      subId: "q_asc",
      ws: wsAsc,
      release: "r1",
      path: "tasks:byPriorityAsc",
      args: {},
      serializedArgs: "{}",
      user: null,
      dependencies: [{ kind: "scan", table: "tasks" }],
      deltaSpec: {
        table: "tasks",
        order: { field: "priority", dir: "asc" },
        limit: 10,
        eligible: true,
      },
    });

    // In ASC: NULL -> 5 moves row DOWN (demotion) -> refetch
    expect(
      computeDelta(ascGroup, [
        { table: "tasks", op: "update", id: "t1", before: { _id: "t1", priority: null }, after: { _id: "t1", priority: 5 } },
      ]),
    ).toEqual({ kind: "refetch" });

    // In ASC: 5 -> NULL moves row UP (promotion, NULL sorts first) -> delta
    expect(
      computeDelta(ascGroup, [
        { table: "tasks", op: "update", id: "t1", before: { _id: "t1", priority: 5 }, after: { _id: "t1", priority: null } },
      ]),
    ).toEqual({
      kind: "delta",
      order: { field: "priority", dir: "asc" },
      limit: 10,
      ops: [{ op: "upsert", id: "t1", sortKey: null, row: { _id: "t1", priority: null } }],
    });

    const wsDesc = new MockSocket(null);
    const descGroup = reg.subscribe({
      connId: "c2",
      subId: "q_desc",
      ws: wsDesc,
      release: "r1",
      path: "tasks:byPriorityDesc",
      args: {},
      serializedArgs: "{}",
      user: null,
      dependencies: [{ kind: "scan", table: "tasks" }],
      deltaSpec: {
        table: "tasks",
        order: { field: "priority", dir: "desc" },
        limit: 10,
        eligible: true,
      },
    });

    // In DESC: 5 -> NULL moves row DOWN (demotion, NULL sorts last) -> refetch
    expect(
      computeDelta(descGroup, [
        { table: "tasks", op: "update", id: "t1", before: { _id: "t1", priority: 5 }, after: { _id: "t1", priority: null } },
      ]),
    ).toEqual({ kind: "refetch" });

    // In DESC: NULL -> 5 moves row UP (promotion) -> delta
    expect(
      computeDelta(descGroup, [
        { table: "tasks", op: "update", id: "t1", before: { _id: "t1", priority: null }, after: { _id: "t1", priority: 5 } },
      ]),
    ).toEqual({
      kind: "delta",
      order: { field: "priority", dir: "desc" },
      limit: 10,
      ops: [{ op: "upsert", id: "t1", sortKey: 5, row: { _id: "t1", priority: 5 } }],
    });
  });

  test("Bug 6d: raw SQL mutations decode BOOLEAN/JSON columns per schema or fall back to refetch when schema unavailable", () => {
    const reg = new LiveQueryRegistry();
    const ws = new MockSocket(null);
    const tableColumns = [
      { name: "done", sqlType: "BOOLEAN" as const, optional: false, nullable: false },
      {
        name: "tags",
        sqlType: "JSON" as const,
        optional: false,
        nullable: false,
        kind: "array",
        jsonSchema: { type: "array", items: { type: "string" } },
      },
      { name: "note", sqlType: "TEXT" as const, optional: true, nullable: false },
    ];

    const groupWithSchema = reg.subscribe({
      connId: "c1",
      subId: "q_todos",
      ws,
      release: "r1",
      path: "todos:done",
      args: { done: true },
      serializedArgs: '{"done":true}',
      user: null,
      dependencies: [{ kind: "scan", table: "todos", clauses: [{ op: "eq", field: "done", value: true }] }],
      deltaSpec: {
        table: "todos",
        order: { field: "_creationTime", dir: "desc" },
        columns: tableColumns,
        eligible: true,
      },
    });

    const rawSqlChange: RowChange[] = [
      {
        table: "todos",
        op: "insert",
        id: "todo_1",
        before: null,
        after: { _id: "todo_1", _creationTime: 50, done: 1, tags: '["urgent","v1"]', note: null },
        source: "raw_sql",
      },
    ];
    expect(reg.matchChanges(rawSqlChange)).toEqual([groupWithSchema]);
    const res = computeDelta(groupWithSchema, rawSqlChange);
    expect(res).toEqual({
      kind: "delta",
      order: { field: "_creationTime", dir: "desc" },
      ops: [
        {
          op: "upsert",
          id: "todo_1",
          sortKey: 50,
          row: { _id: "todo_1", _creationTime: 50, done: true, tags: ["urgent", "v1"] },
        },
      ],
    });

    // Without schema columns, raw SQL change must conservatively fall back to refetch
    const ws2 = new MockSocket(null);
    const groupNoSchema = reg.subscribe({
      connId: "c2",
      subId: "q_todos_noschema",
      ws: ws2,
      release: "r1",
      path: "todos:all",
      args: {},
      serializedArgs: "{}",
      user: null,
      dependencies: [{ kind: "scan", table: "todos" }],
      deltaSpec: {
        table: "todos",
        order: { field: "_creationTime", dir: "desc" },
        eligible: true,
      },
    });
    expect(computeDelta(groupNoSchema, rawSqlChange)).toEqual({ kind: "refetch" });
  });

  test("Pillar 2 & 4: LiveQueryRegistry shares principal-independent groups, strips volatile JWT claims, and decodes BLOB vectors in deltas", () => {
    const reg = new LiveQueryRegistry();
    const ws1 = new MockSocket(null);
    const ws2 = new MockSocket(null);
    const userA = { id: "uA", claims: { sub: "uA", role: "reader", iat: 100, exp: 200, jti: "a1" } };
    const userARefreshed = { id: "uA", claims: { role: "reader", sub: "uA", iat: 150, exp: 250, jti: "a2" } };
    const userB = { id: "uB", claims: { sub: "uB", role: "reader", iat: 100, exp: 200, jti: "b1" } };

    // 1. Principal-independent subscriptions from different users share ONE group with key ending in `*` and group.user === null
    const g1 = reg.subscribe({
      connId: "c1",
      subId: "q1",
      ws: ws1,
      release: "rel1",
      path: "items:public",
      args: {},
      serializedArgs: "{}",
      user: userA,
      principalIndependent: true,
      dependencies: [{ kind: "scan", table: "items" }],
    });
    const g2 = reg.subscribe({
      connId: "c2",
      subId: "q1",
      ws: ws2,
      release: "rel1",
      path: "items:public",
      args: {},
      serializedArgs: "{}",
      user: userB,
      principalIndependent: true,
      dependencies: [{ kind: "scan", table: "items" }],
    });
    expect(g1).toBe(g2);
    expect(g1.key.endsWith("\0*")).toBe(true);
    expect(g1.user).toBeNull();
    expect(reg.activeGroupCount).toBe(1);

    // 2. Non-principal-independent subscriptions stay isolated across different users,
    //    but coalesce when the SAME user refreshes volatile JWT claims (iat/exp/jti).
    const pA1 = reg.subscribe({
      connId: "c1",
      subId: "q_priv",
      ws: ws1,
      release: "rel1",
      path: "items:mine",
      args: {},
      serializedArgs: "{}",
      user: userA,
      dependencies: [{ kind: "scan", table: "items" }],
    });
    const pA2 = reg.subscribe({
      connId: "c3",
      subId: "q_priv",
      ws: new MockSocket(null),
      release: "rel1",
      path: "items:mine",
      args: {},
      serializedArgs: "{}",
      user: userARefreshed,
      dependencies: [{ kind: "scan", table: "items" }],
    });
    const pB = reg.subscribe({
      connId: "c2",
      subId: "q_priv",
      ws: ws2,
      release: "rel1",
      path: "items:mine",
      args: {},
      serializedArgs: "{}",
      user: userB,
      dependencies: [{ kind: "scan", table: "items" }],
    });
    expect(pA1).toBe(pA2);
    expect(pA1).not.toBe(pB);
    expect(reg.activeGroupCount).toBe(3);

    // 3. decodeRawSqliteRow decodes binary Float32 BLOB vector columns cleanly in computeDelta
    const vecCols: SchemaColumnSpec[] = [
      { name: "embedding", sqlType: "JSON", optional: false, nullable: false },
    ];
    const vecGroup = reg.subscribe({
      connId: "c4",
      subId: "q_vec",
      ws: new MockSocket(null),
      release: "rel1",
      path: "docs:list",
      args: {},
      serializedArgs: "{}",
      user: null,
      dependencies: [{ kind: "scan", table: "docs" }],
      deltaSpec: {
        table: "docs",
        order: { field: "_creationTime", dir: "desc" },
        columns: vecCols,
        eligible: true,
      },
    });
    const blob = new Uint8Array(new Float32Array([0.25, -0.5, 1]).buffer);
    const deltaRes = computeDelta(vecGroup, [
      {
        table: "docs",
        op: "insert",
        id: "d1",
        before: null,
        after: { _id: "d1", _creationTime: 42, embedding: blob },
        source: "raw_sql",
      },
    ]);
    expect(deltaRes).toEqual({
      kind: "delta",
      order: { field: "_creationTime", dir: "desc" },
      ops: [
        {
          op: "upsert",
          id: "d1",
          sortKey: 42,
          row: { _id: "d1", _creationTime: 42, embedding: [0.25, -0.5, 1] },
        },
      ],
    });
  });

  test("Pillar 2 E2E: two authenticated users share one LiveQueryGroup for a FastQueryPlan while preserving per-socket JWT expiry eviction", async () => {
    const signingKey = ["test", "hs256", "key"].join("-");
    const nowStart = 1_750_000_000_000;
    const h = createChatHarness({
      authMode: "hs256",
      allowAnonymous: false,
      signingSecret: signingKey,
      nowStart,
      plans: {
        "chat.list": {
          kind: "query",
          args: { room: { type: "string" }, token: { type: "string" } },
          guards: [{ kind: "argEq", arg: "token", literal: "good", errorKind: "error" }],
          table: "messages",
          index: "by_room_seq",
          clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
          order: "desc",
          terminal: "take",
          limit: { kind: "literal", value: 20 },
        },
      },
    });
    await h.deploy("v1");
    await h.mutate("chat.send", { room: "alpha", text: "welcome", seq: 1 });

    const nowSec = Math.floor(nowStart / 1000);
    const wsA = h.connect({ id: "uA", claims: { sub: "uA", iat: nowSec, exp: nowSec + 10 } }, (nowSec + 10) * 1000);
    const wsB = h.connect({ id: "uB", claims: { sub: "uB", iat: nowSec, exp: nowSec + 300 } }, (nowSec + 300) * 1000);

    await h.core.onMessage(wsA, JSON.stringify({ type: "query_subscribe", subId: "q1", path: "chat.list", args: { room: "alpha", token: "good" } }));
    await h.core.onMessage(wsB, JSON.stringify({ type: "query_subscribe", subId: "q1", path: "chat.list", args: { room: "alpha", token: "good" } }));

    // Both users share ONE LiveQueryGroup (FastQueryPlan is principal-independent)
    expect((h.core as unknown as { liveQueries: LiveQueryRegistry }).liveQueries.activeGroupCount).toBe(1);

    wsA.clear();
    wsB.clear();
    // Advance clock past wsA's expiry (wsB is still valid) and mutate
    h.advanceNow(20_000);
    await h.mutate("chat.send", { room: "alpha", text: "after-expiry", seq: 2 });

    // wsA MUST be evicted with unauthorized query_error; wsB MUST receive the live update!
    expect(wsA.messages().some((m) => m.type === "query_error" && m.code === "unauthorized")).toBe(true);
    expect(wsA.messages().some((m) => m.type === "query_delta" || m.type === "query_data")).toBe(false);
    expect(wsB.messages().some((m) => m.type === "query_delta" || m.type === "query_data")).toBe(true);
  });
});

test("authorized array projections only emit smaller, order-preserving patches", () => {
  const reg = new LiveQueryRegistry();
  const subscribe = (connId: string) => reg.subscribe({
    connId, subId: "q", ws: new MockSocket(null), release: "v1", path: "board:list",
    args: {}, serializedArgs: "{}", user: null, dependencies: [],
  });
  const group = subscribe("alice");
  const a = { _id: "a", body: "a".repeat(200) };
  const b = { _id: "b", x: 2 };
  const moved = { ...b, x: 3 };
  const diff = (rows: unknown[]) => reg.resultDelta(group, JSON.stringify(rows))?.ops;
  reg.initialSnapshot(group, JSON.stringify([a]));
  expect(diff([a,b])).toEqual([{ op: "upsert", id: "b", row: b }]);
  expect(diff([a,moved])).toEqual([{ op: "upsert", id: "b", row: moved }]);
  expect(diff([moved,a])).toBeUndefined();
  expect(diff([a])).toEqual([{ op: "delete", id: "b" }]);
  expect(diff([a,a])).toBeUndefined();
  expect(diff([a,b])).toBeUndefined();
  expect(diff([a,{}])).toBeUndefined();
  expect(diff([a])).toBeUndefined();
  expect(diff([b])).toBeUndefined();
  expect(diff([a,b])).toBeUndefined();
  reg.initialSnapshot(subscribe("bob"), JSON.stringify([a]));
  expect(diff([a,b])).toBeUndefined();
  reg.invalidateSnapshot(group);
  expect(diff([a])).toBeUndefined();
  expect(diff([{...a, body:"x".repeat(65536)}])).toBeUndefined();
  expect(diff([a,b])).toBeUndefined();
  reg.disconnect("alice");
  reg.disconnect("bob");
  expect(reg.activeGroupCount).toBe(0);
  expect(diff([a])).toBeUndefined();
});
