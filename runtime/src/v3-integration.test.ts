import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { sha256Hex, signHs256Jwt } from "./auth";
import { invalidateProjectConfig } from "./config-store";
import {
  estimateSqlRowBytes,
  MAX_DB_QUERY_RESULT_BYTES,
  StandaloneLiveHubCore,
  type ExportedDeployment,
  type LiveSocketHandle,
  type LiveSql,
  type StandaloneSocketAttachment,
} from "./hub-core";
import { resolveProjectLimits } from "./limits";
import { handleWorkerFetch, resetProjectRateLimits, resetRouterEdgeState } from "./router";
import {
  INTERNAL_CONTEXT_HEADER,
  INTERNAL_SECRET_AUTHED_HEADER,
  INTERNAL_USER_HEADER,
  LiveError,
  type LiveEnv,
  type LiveHubRuntimeContext,
  type LiveProjectConfig,
  type LiveUser,
} from "./types";

// ---------------------------------------------------------------------------
// Shared test helpers (SQLite backend, mock sockets, fast-plan isolate loader)
// ---------------------------------------------------------------------------

function createSqliteBackend(onExec?: (sql: string) => void): LiveSql {
  const db = new Database(":memory:");
  return {
    exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
      onExec?.(query);
      const stmt = db.query(query);
      if (stmt.columnNames.length > 0) {
        return stmt.all(...(params as never[])) as T[];
      }
      stmt.run(...(params as never[]));
      return [];
    },
    execBounded<T extends Record<string, unknown>>(maxRows: number, query: string, ...params: unknown[]) {
      onExec?.(query);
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
  closeCode?: number;
  closeReason?: string;
  private att: StandaloneSocketAttachment | null;

  constructor(att: StandaloneSocketAttachment | null) {
    this.att = att;
  }

  send(data: string): void {
    if (this.closed) throw new Error("socket closed");
    this.sent.push(data);
  }

  close(code?: number, reason?: string): void {
    this.closed = true;
    this.closeCode = code;
    this.closeReason = reason;
  }

  getAttachment(): StandaloneSocketAttachment | null {
    return this.att;
  }

  setAttachment(attachment: StandaloneSocketAttachment): void {
    this.att = attachment;
  }

  messages(): Array<Record<string, unknown>> {
    return this.sent.map((s) => JSON.parse(s) as Record<string, unknown>);
  }

  clear(): void {
    this.sent.length = 0;
  }
}

const MESSAGES_SCHEMA = {
  version: 1,
  tables: [
    {
      name: "messages",
      columns: [
        { name: "room", sqlType: "TEXT", optional: false, nullable: false },
        { name: "text", sqlType: "TEXT", optional: false, nullable: false },
        { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
      ],
      indexes: [
        { name: "by_room_seq", fields: ["room", "seq"], unique: false },
      ],
    },
  ],
};

function buildManifest(version = "v1") {
  return {
    version,
    queries: [
      { path: "chat.list", kind: "query", visibility: "public" },
      { path: "chat.fastList", kind: "query", visibility: "public" },
      { path: "chat.version", kind: "query", visibility: "public" },
      { path: "chat.boom", kind: "query", visibility: "public" },
    ],
    mutations: [
      { path: "chat.send", kind: "mutation", visibility: "public" },
      { path: "chat.edit", kind: "mutation", visibility: "public" },
      { path: "chat.sendFast", kind: "mutation", visibility: "public" },
    ],
    actions: [
      { path: "chat.ping", kind: "action", visibility: "public" },
    ],
  };
}

const FAST_PLANS = {
  "chat.fastList": {
    kind: "query",
    table: "messages",
    index: "by_room_seq",
    args: { room: { type: "string" }, limit: { type: "integer", optional: true } },
    clauses: [{ op: "eq", field: "room", value: { kind: "arg", name: "room" } }],
    order: "desc",
    orderField: "seq",
    terminal: "take",
    limit: { kind: "arg", name: "limit", defaultValue: 5 },
  },
  "chat.sendFast": {
    kind: "mutation",
    op: "insert",
    table: "messages",
    args: {
      room: { type: "string" },
      text: { type: "string" },
      seq: { type: "integer" },
    },
    fields: {
      room: { kind: "arg", name: "room" },
      text: { kind: "arg", name: "text" },
      seq: { kind: "arg", name: "seq" },
    },
    returnValue: { kind: "id" },
  },
};

function createV3IsolateLoader(opts?: {
  enablePlans?: boolean;
  onQueryRun?: (path: string) => void;
  onMutationRun?: (path: string) => void;
}) {
  const enablePlans = opts?.enablePlans ?? true;
  const loader = {
    get(_id: string, factory: () => { modules?: Record<string, string> }) {
      const spec = factory();
      const source = String(spec.modules?.["handlers.js"] ?? "");
      const versionTag = /VERSION:([A-Za-z0-9_.-]+)/.exec(source)?.[1] ?? "v1";
      return {
        getEntrypoint() {
          return {
            async describe() {
              const m = buildManifest(versionTag);
              const handlers = [
                ...m.queries.map((q) => [q.path, q.kind, q.visibility]),
                ...m.mutations.map((mt) => [mt.path, mt.kind, mt.visibility]),
                ...m.actions.map((a) => [a.path, a.kind, a.visibility]),
              ];
              return JSON.stringify(handlers);
            },
            ...(enablePlans
              ? {
                  async plans() {
                    return JSON.stringify(FAST_PLANS);
                  },
                }
              : {}),
            async run(
              input: {
                kind: string;
                path: string;
                args: Record<string, unknown>;
                user: LiveUser | null;
                server: boolean;
                env: Record<string, string>;
              },
              database: (req: string) => string,
            ) {
              if (input.kind === "query" && input.path === "chat.list") {
                opts?.onQueryRun?.(input.path);
                const room = String(input.args.room ?? "alpha");
                const rows = JSON.parse(
                  database(
                    JSON.stringify({
                      op: "read",
                      table: "messages",
                      index: "by_room_seq",
                      range: [{ op: "eq", field: "room", value: room }],
                      order: "desc",
                      limit: 20,
                    }),
                  ),
                ) as Array<Record<string, unknown>>;
                return JSON.stringify({
                  value: {
                    room,
                    version: versionTag,
                    count: rows.length,
                    rows,
                    userId: input.user?.id ?? null,
                    server: input.server,
                  },
                  cacheable: true,
                });
              }
              if (input.kind === "query" && input.path === "chat.fastList") {
                opts?.onQueryRun?.(input.path);
                const room = String(input.args.room ?? "alpha");
                const limit = typeof input.args.limit === "number" ? input.args.limit : 5;
                const rows = JSON.parse(
                  database(
                    JSON.stringify({
                      op: "read",
                      table: "messages",
                      index: "by_room_seq",
                      range: [{ op: "eq", field: "room", value: room }],
                      order: "desc",
                      limit,
                    }),
                  ),
                );
                return JSON.stringify({ value: rows, cacheable: true });
              }
              if (input.kind === "query" && input.path === "chat.version") {
                opts?.onQueryRun?.(input.path);
                return JSON.stringify({
                  value: { version: versionTag, secretPresent: Boolean(input.env.API_SECRET) },
                  cacheable: true,
                });
              }
              if (input.kind === "query" && input.path === "chat.boom") {
                opts?.onQueryRun?.(input.path);
                const secret = input.env.API_SECRET ?? "none";
                return JSON.stringify({
                  appError: {
                    code: "forbidden",
                    message: `Access denied for secret=${secret}`,
                    data: { reason: "custom_policy", leaked: secret, field: "room" },
                  },
                });
              }
              if (input.kind === "mutation" && input.path === "chat.send") {
                opts?.onMutationRun?.(input.path);
                const room = String(input.args.room ?? "alpha");
                const text = String(input.args.text ?? "");
                const seq = Number(input.args.seq ?? 1);
                const id = JSON.parse(
                  database(
                    JSON.stringify({
                      op: "insert",
                      table: "messages",
                      value: { room, text, seq },
                    }),
                  ),
                ) as string;
                if (input.args.abort === true) {
                  throw new Error("Aborting mutation to test rollback");
                }
                return JSON.stringify({ value: { id, room, text, seq } });
              }
              if (input.kind === "mutation" && input.path === "chat.edit") {
                opts?.onMutationRun?.(input.path);
                const id = String(input.args.id ?? "");
                const room = String(input.args.room ?? "alpha");
                const text = String(input.args.text ?? "");
                const seq = Number(input.args.seq ?? 1);
                database(
                  JSON.stringify({
                    op: "replace",
                    table: "messages",
                    id,
                    value: { room, text, seq },
                  }),
                );
                return JSON.stringify({ value: { id, text, seq } });
              }
              if (input.kind === "action" && input.path === "chat.ping") {
                return JSON.stringify({
                  value: { pong: true, echo: input.args.echo ?? null, userId: input.user?.id ?? null },
                });
              }
              throw new Error(`Unhandled ${input.kind}:${input.path}`);
            },
          };
        },
      } as unknown as WorkerStub;
    },
  } as unknown as WorkerLoader;
  return loader;
}

function createCoreHarness(opts?: {
  sql?: LiveSql;
  deferObservability?: boolean;
  allowAnonymous?: boolean;
  signingSecret?: string;
  enablePlans?: boolean;
  now?: number;
}) {
  let nowMs = opts?.now ?? 1_750_000_000_000;
  const sql = opts?.sql ?? createSqliteBackend();
  const sockets: MockSocket[] = [];
  let isolateQueryRuns = 0;
  let isolateMutationRuns = 0;
  const signingSecret = opts?.signingSecret ?? "v3-test-secret-key";
  const context: LiveHubRuntimeContext = {
    projectId: "proj_v3",
    projectSlug: "v3app",
    hub: "global",
    tier: "pro",
    status: "active",
    limits: resolveProjectLimits("pro"),
    authConfig: {
      mode: "hs256",
      allowAnonymous: opts?.allowAnonymous ?? true,
    },
    signingSecret,
  };
  const core = new StandaloneLiveHubCore({
    sql,
    sockets: { list: () => sockets },
    alarm: { set: async () => {}, delete: async () => {} },
    now: () => nowMs,
    context,
    deferObservability: opts?.deferObservability ?? false,
    functionLoader: createV3IsolateLoader({
      enablePlans: opts?.enablePlans ?? true,
      onQueryRun: () => {
        isolateQueryRuns++;
      },
      onMutationRun: () => {
        isolateMutationRuns++;
      },
    }),
  });
  core.initSchema();

  const deploy = async (version = "v1", envVars: Record<string, string> = { API_MARKER: ["unit", "marker", "999"].join("-") }) => {
    const res = await core.handleRpc(
      new Request("https://test.invalid/__live/fn/deploy", {
        method: "POST",
        headers: {
          [INTERNAL_CONTEXT_HEADER]: JSON.stringify(context),
          [INTERNAL_SECRET_AUTHED_HEADER]: "1",
        },
        body: JSON.stringify({
          version,
          bundle: `// VERSION:${version}`,
          manifest: buildManifest(version),
          schema: MESSAGES_SCHEMA,
          env: envVars,
        }),
      }),
    );
    expect(res.status).toBe(200);
    return (await res.json()) as { ok: true; version: string; release: string };
  };

  const connect = (user: LiveUser | null = null, expiresAt: number | null = null): MockSocket => {
    const att = core.createAttachment(user, expiresAt);
    const ws = new MockSocket(att);
    sockets.push(ws);
    core.onConnect(ws);
    return ws;
  };

  return {
    core,
    sql,
    context,
    sockets,
    signingSecret,
    deploy,
    connect,
    getNow: () => nowMs,
    advanceNow: (ms: number) => {
      nowMs += ms;
    },
    getIsolateQueryRuns: () => isolateQueryRuns,
    getIsolateMutationRuns: () => isolateMutationRuns,
    resetCounters: () => {
      isolateQueryRuns = 0;
      isolateMutationRuns = 0;
    },
  };
}

// ---------------------------------------------------------------------------
// Router + Multi-Shard + Edge L1 Cache Harness (implements full HubRpcStub)
// ---------------------------------------------------------------------------

async function createRouterHarness(opts?: {
  maxShards?: number;
  now?: number;
  queryDelayMs?: () => number;
}) {
  let nowMs = opts?.now ?? 1_750_000_000_000;
  const pubKey = "pk_v3_test_key";
  const serverKey = "sk_v3_test_key";
  const controlSecret = ["ctrl", "v3", "test"].join("_");
  const signingSecret = ["v3", "router", "hs256", "test"].join("-");
  const maxShards = opts?.maxShards ?? 8;

  const project: LiveProjectConfig = {
    id: "proj_v3_router",
    slug: "v3router",
    status: "active",
    tier: "pro",
    limits: { ...resolveProjectLimits("pro"), maxShards },
    allowedOrigins: [],
    authConfig: { mode: "hs256", allowAnonymous: true },
    signingSecret,
    shardConfig: { strategy: "manual", shardCount: maxShards },
    apiKeys: [
      { id: "k_pub", role: "publishable", keyHash: await sha256Hex(pubKey) },
      { id: "k_srv", role: "server", keyHash: await sha256Hex(serverKey) },
    ],
    account: {
      owner: "acct_v3",
      tier: "pro",
      mode: "enforce",
      revision: 1,
    },
  };

  interface HubNode {
    name: string;
    core: StandaloneLiveHubCore;
    sockets: MockSocket[];
    fnInvokeCount: number;
    edgeHitsRecorded: number;
    edgeHitFlushes: number;
    exportCount: number;
    syncCount: number;
    billedCalls: number;
    billedRequests: number;
  }

  const hubs = new Map<string, HubNode>();
  let usageSummaryCalls = 0;
  let totalSettledCalls = 0;
  let totalSettledRequests = 0;

  const getHubNode = (name: string): HubNode => {
    let node = hubs.get(name);
    if (!node) {
      const sockets: MockSocket[] = [];
      const sql = createSqliteBackend();
      const core = new StandaloneLiveHubCore({
        sql,
        sockets: { list: () => sockets },
        alarm: { set: async () => {}, delete: async () => {} },
        now: () => nowMs,
        deferObservability: true,
        functionLoader: createV3IsolateLoader({ enablePlans: true }),
      });
      core.initSchema();
      node = {
        name,
        core,
        sockets,
        fnInvokeCount: 0,
        edgeHitsRecorded: 0,
        edgeHitFlushes: 0,
        exportCount: 0,
        syncCount: 0,
        billedCalls: 0,
        billedRequests: 0,
      };
      hubs.set(name, node);
    }
    return node;
  };

  const liveHubNamespace = {
    idFromName(name: string) {
      return { name } as unknown as DurableObjectId;
    },
    get(id: DurableObjectId) {
      const name = (id as unknown as { name: string }).name;
      return {
        async fnInvokeRpc(
          context: LiveHubRuntimeContext,
          kind: "query" | "mutation" | "action",
          call: Record<string, unknown>,
          user: LiveUser | null,
          server: boolean,
          baseUrl: string,
        ) {
          const node = getHubNode(name);
          node.fnInvokeCount++;
          if (kind === "query" && opts?.queryDelayMs) {
            const delay = opts.queryDelayMs();
            if (delay > 0) {
              await new Promise((r) => setTimeout(r, delay));
            }
          }
          const res = await node.core.invokeHostedFunctionDirect(context, kind, call, user, server, baseUrl);
          node.billedCalls += 1;
          node.billedRequests += 1;
          totalSettledCalls += 1;
          totalSettledRequests += 1;
          return {
            status: res.status,
            json: res.json,
            ...(res.cacheable !== undefined ? { cacheable: res.cacheable } : {}),
            ...(res.tables !== undefined ? { tables: res.tables } : {}),
            ...(res.release !== undefined ? { release: res.release } : {}),
            ...(res.commitSeq !== undefined ? { commitSeq: res.commitSeq } : {}),
            wsActive: node.sockets.some((s) => !s.closed),
          };
        },
        async recordEdgeHitsRpc(context: LiveHubRuntimeContext, count: number, flush = false) {
          const node = getHubNode(name);
          if (count > 0) {
            node.edgeHitsRecorded += count;
            node.billedCalls += count;
            node.billedRequests += count;
            totalSettledCalls += count;
            totalSettledRequests += count;
            node.core.recordEdgeCacheHits(count, context);
          }
          if (flush) {
            node.edgeHitFlushes += 1;
          }
        },
        async exportDeploymentRpc(context: LiveHubRuntimeContext): Promise<ExportedDeployment | null> {
          const node = getHubNode(name);
          node.exportCount++;
          node.core.applyRuntimeContextForRpc(context);
          return node.core.exportDeployment();
        },
        async syncDeploymentRpc(context: LiveHubRuntimeContext, payload: ExportedDeployment) {
          const node = getHubNode(name);
          node.syncCount++;
          node.core.applyRuntimeContextForRpc(context);
          return node.core.syncDeployment(payload);
        },
        async fetch(request: Request): Promise<Response> {
          const node = getHubNode(name);
          const url = new URL(request.url);
          if (url.pathname === "/__live/ws") {
            node.core.applyContextFromRequest(request);
            const rawUser = request.headers.get(INTERNAL_USER_HEADER);
            const parsedUser = rawUser
              ? (JSON.parse(rawUser) as { user: LiveUser | null; expiresAt: number | null })
              : { user: null, expiresAt: null };
            const ws = new MockSocket(node.core.createAttachment(parsedUser.user, parsedUser.expiresAt));
            node.sockets.push(ws);
            node.core.onConnect(ws);
            return Response.json({
              doName: name,
              connId: ws.getAttachment()!.connId,
              hello: ws.messages()[0],
            });
          }
          return node.core.handleRpc(request);
        },
      };
    },
  } as unknown as DurableObjectNamespace;

  const liveUsageNamespace = {
    idFromName(name: string) {
      return { name } as unknown as DurableObjectId;
    },
    get() {
      return {
        async fetch() {
          usageSummaryCalls++;
          return Response.json({
            calls: totalSettledCalls,
            requests: totalSettledRequests,
          });
        },
      };
    },
  } as unknown as DurableObjectNamespace;

  const env: LiveEnv = {
    LIVE_HUB: liveHubNamespace,
    LIVE_USAGE: liveUsageNamespace,
    LIVE_DOMAIN: "api.andromedus.dev",
    DURANGO_LIVE_CONTROL_SECRET: controlSecret,
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([project]),
  };

  const request = (subpath: string, init?: RequestInit) =>
    handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/${project.slug}${subpath}`, init),
      env,
      { now: () => nowMs },
    );

  const deploy = async (version = "v1", envVars: Record<string, string> = { API_SECRET: "shard-secret" }) => {
    const res = await request("/fn/deploy", {
      method: "POST",
      headers: {
        authorization: `Bearer ${serverKey}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({
        version,
        bundle: `// VERSION:${version}`,
        manifest: buildManifest(version),
        schema: MESSAGES_SCHEMA,
        env: envVars,
      }),
    });
    expect(res.status).toBe(200);
    return (await res.json()) as { ok: true; version: string; release: string };
  };

  const query = (path: string, args: Record<string, unknown> = {}, optsReq?: {
    hub?: string;
    shardKey?: string;
    token?: string;
    server?: boolean;
    expectedVersion?: string;
  }) => {
    const headers: Record<string, string> = { "content-type": "application/json" };
    if (optsReq?.server) {
      headers.authorization = `Bearer ${serverKey}`;
    } else {
      headers["x-andromedus-publishable-key"] = pubKey;
      if (optsReq?.token) headers.authorization = `Bearer ${optsReq.token}`;
    }
    return request("/fn/query", {
      method: "POST",
      headers,
      body: JSON.stringify({
        path,
        args,
        ...(optsReq?.hub ? { hub: optsReq.hub } : {}),
        ...(optsReq?.shardKey ? { shardKey: optsReq.shardKey } : {}),
        ...(optsReq?.expectedVersion !== undefined ? { expectedVersion: optsReq.expectedVersion } : {}),
      }),
    });
  };

  const mutate = (path: string, args: Record<string, unknown> = {}, optsReq?: {
    hub?: string;
    shardKey?: string;
    server?: boolean;
  }) => {
    const headers: Record<string, string> = { "content-type": "application/json" };
    if (optsReq?.server) {
      headers.authorization = `Bearer ${serverKey}`;
    } else {
      headers["x-andromedus-publishable-key"] = pubKey;
    }
    return request("/fn/mutation", {
      method: "POST",
      headers,
      body: JSON.stringify({
        path,
        args,
        ...(optsReq?.hub ? { hub: optsReq.hub } : {}),
        ...(optsReq?.shardKey ? { shardKey: optsReq.shardKey } : {}),
      }),
    });
  };

  const fetchUsageSummary = () =>
    handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/usage", {
        method: "POST",
        headers: {
          authorization: `Bearer ${controlSecret}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          account: project.account,
          op: { kind: "summary" },
        }),
      }),
      env,
      { now: () => nowMs },
    );

  return {
    env,
    project,
    pubKey,
    serverKey,
    signingSecret,
    hubs,
    request,
    deploy,
    query,
    mutate,
    fetchUsageSummary,
    getNow: () => nowMs,
    advanceNow: (ms: number) => {
      nowMs += ms;
    },
    getTotals: () => ({
      settledCalls: totalSettledCalls,
      settledRequests: totalSettledRequests,
      usageSummaryCalls,
    }),
  };
}

afterEach(() => {
  resetProjectRateLimits();
  resetRouterEdgeState();
  invalidateProjectConfig();
});

// ---------------------------------------------------------------------------
// 1. WebSocket RPC (rpc_req / rpc_res) & hello.rpc capability discovery
// ---------------------------------------------------------------------------

describe("V3 Integration: WebSocket RPC (rpc_req / rpc_res)", () => {
  test("advertises rpc: true on hello, handles query/mutation/action RPC, idempotency, auth, validation, and scrubbed AppError details", async () => {
    const h = createCoreHarness({ allowAnonymous: false });
    const redactedEnvVal = ["top", "val", "xyz", "123"].join("-");
    await h.deploy("v1", { API_SECRET: redactedEnvVal });

    // 1. Connect anonymously: hello carries rpc: true
    const anonWs = h.connect(null, null);
    expect(anonWs.messages()[0]).toMatchObject({
      type: "hello",
      project: "v3app",
      hub: "global",
      rpc: true,
    });
    anonWs.clear();

    // Anonymous rpc_req rejected with 403 forbidden when allowAnonymous=false
    await h.core.onMessage(
      anonWs,
      JSON.stringify({ type: "rpc_req", id: "r_anon", kind: "query", path: "chat.list", args: { room: "alpha" } }),
    );
    expect(anonWs.messages()[0]).toMatchObject({
      type: "rpc_res",
      id: "r_anon",
      ok: false,
      code: "forbidden",
      status: 403,
    });

    // 2. Authenticated socket with valid JWT expiry
    const ws = h.connect({ id: "u_alice" }, h.getNow() + 60_000);
    ws.clear();

    // Validation errors
    await h.core.onMessage(ws, JSON.stringify({ type: "rpc_req", id: "", kind: "query", path: "chat.list" }));
    expect(ws.messages()[0]).toMatchObject({ type: "rpc_res", ok: false, code: "invalid", status: 400 });
    ws.clear();

    await h.core.onMessage(ws, JSON.stringify({ type: "rpc_req", id: "r_bad_args", kind: "query", path: "chat.list", args: [1, 2] }));
    expect(ws.messages()[0]).toMatchObject({ type: "rpc_res", id: "r_bad_args", ok: false, code: "invalid", status: 400 });
    ws.clear();

    // Mutation via WS RPC with idempotencyKey
    await h.core.onMessage(
      ws,
      JSON.stringify({
        type: "rpc_req",
        id: "r_mut_1",
        kind: "mutation",
        path: "chat.send",
        args: { room: "alpha", text: "from-ws-rpc", seq: 1 },
        idempotencyKey: "idem-ws-1",
      }),
    );
    const mutRes1 = ws.messages()[0]!;
    expect(mutRes1).toMatchObject({
      type: "rpc_res",
      id: "r_mut_1",
      ok: true,
      value: { room: "alpha", text: "from-ws-rpc", seq: 1 },
    });
    expect(typeof mutRes1.traceId).toBe("string");
    expect(typeof mutRes1.commitSeq).toBe("number");
    ws.clear();

    // Replay same idempotencyKey -> deduplicated: true
    await h.core.onMessage(
      ws,
      JSON.stringify({
        type: "rpc_req",
        id: "r_mut_1_dup",
        kind: "mutation",
        path: "chat.send",
        args: { room: "alpha", text: "from-ws-rpc", seq: 1 },
        idempotencyKey: "idem-ws-1",
      }),
    );
    expect(ws.messages()[0]).toMatchObject({
      type: "rpc_res",
      id: "r_mut_1_dup",
      ok: true,
      deduplicated: true,
    });
    ws.clear();

    // Query via WS RPC returns pre-serialized compact result with tables & tableSeq
    await h.core.onMessage(
      ws,
      JSON.stringify({
        type: "rpc_req",
        id: "r_q_1",
        kind: "query",
        path: "chat.list",
        args: { room: "alpha" },
      }),
    );
    const qRes = ws.messages()[0]!;
    expect(qRes).toMatchObject({
      type: "rpc_res",
      id: "r_q_1",
      ok: true,
      tables: ["messages"],
      value: { room: "alpha", count: 1, userId: "u_alice", server: false },
    });
    expect((qRes.tableSeq as Record<string, number>).messages).toBeGreaterThanOrEqual(1);
    ws.clear();

    // Action via WS RPC
    await h.core.onMessage(
      ws,
      JSON.stringify({
        type: "rpc_req",
        id: "r_act_1",
        kind: "action",
        path: "chat.ping",
        args: { echo: "hi" },
      }),
    );
    expect(ws.messages()[0]).toMatchObject({
      type: "rpc_res",
      id: "r_act_1",
      ok: true,
      value: { pong: true, echo: "hi", userId: "u_alice" },
    });
    ws.clear();

    // AppError propagation with secret scrubbing in message AND details
    await h.core.onMessage(
      ws,
      JSON.stringify({
        type: "rpc_req",
        id: "r_err_1",
        kind: "query",
        path: "chat.boom",
        args: {},
      }),
    );
    const errRes = ws.messages()[0]!;
    expect(errRes).toMatchObject({
      type: "rpc_res",
      id: "r_err_1",
      ok: false,
      code: "forbidden",
      status: 403,
      details: {
        data: { reason: "custom_policy", leaked: "[REDACTED]", field: "room" },
      },
    });
    expect(String(errRes.message)).toContain("[REDACTED]");
    expect(String(errRes.message)).not.toContain(redactedEnvVal);
    ws.clear();

    // Expired JWT rejected with 401 unauthorized
    h.advanceNow(120_000);
    await h.core.onMessage(
      ws,
      JSON.stringify({
        type: "rpc_req",
        id: "r_exp",
        kind: "query",
        path: "chat.list",
        args: { room: "alpha" },
      }),
    );
    expect(ws.messages()[0]).toMatchObject({
      type: "rpc_res",
      id: "r_exp",
      ok: false,
      code: "unauthorized",
      status: 401,
    });
  });
});

// ---------------------------------------------------------------------------
// 2. Row-Delta Push over WebSocket (query_delta)
// ---------------------------------------------------------------------------

describe("V3 Integration: Row-Delta Push over WebSocket", () => {
  test("pushes query_delta with zero isolate/SQLite re-query, enforces auth expiry, and falls back to query_data on raw SQL", async () => {
    const h = createCoreHarness({ allowAnonymous: false, enablePlans: true });
    await h.deploy("v1");

    // Seed 1 message in room alpha
    await h.core.invokeHostedFunctionDirect(
      h.context,
      "mutation",
      { path: "chat.sendFast", args: { room: "alpha", text: "first", seq: 1 } },
      { id: "u_writer" },
      false,
      "",
    );

    // Connect 3 viewers to room alpha (fast-plan delta-eligible query) + 1 viewer to room beta + 1 viewer with short TTL
    const alphaViewers = [
      h.connect({ id: "u_viewer" }, h.getNow() + 60_000),
      h.connect({ id: "u_viewer" }, h.getNow() + 60_000),
    ];
    const expiringViewer = h.connect({ id: "u_viewer" }, h.getNow() + 5_000);
    const betaViewer = h.connect({ id: "u_viewer" }, h.getNow() + 60_000);

    for (const ws of [...alphaViewers, expiringViewer]) {
      ws.clear();
      await h.core.onMessage(
        ws,
        JSON.stringify({ type: "query_subscribe", subId: "sub_fast", path: "chat.fastList", args: { room: "alpha", limit: 5 } }),
      );
      const init = ws.messages()[0]!;
      expect(init.type).toBe("query_data");
      expect((init.value as unknown[]).length).toBe(1);
      ws.clear();
    }

    betaViewer.clear();
    await h.core.onMessage(
      betaViewer,
      JSON.stringify({ type: "query_subscribe", subId: "sub_fast", path: "chat.fastList", args: { room: "beta", limit: 5 } }),
    );
    betaViewer.clear();

    // Insert via WS rpc_req -> MUST push query_delta with ZERO isolate query runs!
    h.resetCounters();
    const writerWs = h.connect({ id: "u_writer" }, h.getNow() + 60_000);
    writerWs.clear();
    await h.core.onMessage(
      writerWs,
      JSON.stringify({
        type: "rpc_req",
        id: "rpc_insert",
        kind: "mutation",
        path: "chat.sendFast",
        args: { room: "alpha", text: "delta-msg", seq: 2 },
      }),
    );
    expect(writerWs.messages()[0]).toMatchObject({ type: "rpc_res", id: "rpc_insert", ok: true });
    expect(h.getIsolateQueryRuns()).toBe(0);

    for (const ws of [...alphaViewers, expiringViewer]) {
      const msgs = ws.messages();
      expect(msgs).toHaveLength(1);
      expect(msgs[0]).toMatchObject({
        type: "query_delta",
        subId: "sub_fast",
        version: 2,
        order: { field: "seq", dir: "desc" },
        limit: 5,
      });
      const ops = msgs[0]!.ops as Array<{ op: string; sortKey?: number; row?: Record<string, unknown> }>;
      expect(ops).toHaveLength(1);
      expect(ops[0]).toMatchObject({
        op: "upsert",
        sortKey: 2,
        row: { room: "alpha", text: "delta-msg", seq: 2 },
      });
      ws.clear();
    }
    expect(betaViewer.messages()).toHaveLength(0);

    // Expire expiringViewer, then mutate again -> expiringViewer MUST receive query_error (NOT query_delta!)
    h.advanceNow(10_000);
    await h.core.invokeHostedFunctionDirect(
      h.context,
      "mutation",
      { path: "chat.sendFast", args: { room: "alpha", text: "after-exp", seq: 3 } },
      { id: "u_writer" },
      false,
      "",
    );
    expect(h.getIsolateQueryRuns()).toBe(0);
    for (const ws of alphaViewers) {
      expect(ws.messages()).toHaveLength(1);
      expect(ws.messages()[0]!.type).toBe("query_delta");
      ws.clear();
    }
    expect(expiringViewer.messages()).toHaveLength(1);
    expect(expiringViewer.messages()[0]).toMatchObject({
      type: "query_error",
      subId: "sub_fast",
      code: "unauthorized",
    });

    // Raw SQL DELETE on a bounded top-N query (limit: 5) cleanly falls back to full query_data push
    const rawRes = await h.core.handleRpc(
      new Request("https://test.invalid/__live/db/mutate", {
        method: "POST",
        headers: {
          [INTERNAL_CONTEXT_HEADER]: JSON.stringify(h.context),
          [INTERNAL_SECRET_AUTHED_HEADER]: "1",
        },
        body: JSON.stringify({
          statements: [
            {
              sql: 'DELETE FROM "messages" WHERE "room" = ? AND "seq" = ?',
              params: ["alpha", 1],
            },
          ],
        }),
      }),
    );
    expect(rawRes.status).toBe(200);
    for (const ws of alphaViewers) {
      expect(ws.messages()).toHaveLength(1);
      expect(ws.messages()[0]!.type).toBe("query_data");
      expect((ws.messages()[0]!.value as unknown[]).length).toBe(2);
      ws.clear();
    }
  });
});

// ---------------------------------------------------------------------------
// 3. Deferred _live_table_versions persistence + rollback safety + crash recovery
// ---------------------------------------------------------------------------

describe("V3 Integration: Deferred _live_table_versions persistence", () => {
  test("eliminates per-commit SQLite writes, preserves rollback safety, flushes on threshold/demand, and recovers safely after abrupt crash", async () => {
    let tableVersionWrites = 0;
    const sql = createSqliteBackend((q) => {
      if (/INSERT\s+INTO\s+_live_table_versions/i.test(q)) {
        tableVersionWrites++;
      }
    });

    const h1 = createCoreHarness({ sql, deferObservability: true });
    await h1.deploy("v1");
    tableVersionWrites = 0;

    // 10 mutations with deferObservability=true -> ZERO SQLite writes to _live_table_versions!
    for (let i = 1; i <= 10; i++) {
      const res = await h1.core.invokeHostedFunctionDirect(
        h1.context,
        "mutation",
        { path: "chat.sendFast", args: { room: "alpha", text: `m${i}`, seq: i } },
        null,
        false,
        "",
      );
      expect(res.status).toBe(200);
    }
    expect(tableVersionWrites).toBe(0);
    expect(h1.core.hasDirtyTableVersions()).toBe(true);

    const q1 = JSON.parse(
      (await h1.core.invokeHostedFunctionDirect(h1.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    );
    expect(q1.tableSeq.messages).toBe(10);

    // Aborted mutation rolls back SQLite and must NOT bump in-memory tableSeq!
    const aborted = await h1.core.invokeHostedFunctionDirect(
      h1.context,
      "mutation",
      { path: "chat.send", args: { room: "alpha", text: "boom", seq: 11, abort: true } },
      null,
      false,
      "",
    );
    expect(aborted.status).toBe(400);
    const qAfterAbort = JSON.parse(
      (await h1.core.invokeHostedFunctionDirect(h1.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    );
    expect(qAfterAbort.tableSeq.messages).toBe(10);
    expect(qAfterAbort.value.count).toBe(10);

    // Simulate abrupt crash BEFORE flush: new core boots cold on the same SQLite DB
    const crashedCore = createCoreHarness({ sql, deferObservability: true });
    const qAfterCrash = JSON.parse(
      (
        await crashedCore.core.invokeHostedFunctionDirect(
          crashedCore.context,
          "query",
          { path: "chat.list", args: { room: "alpha" } },
          null,
          false,
          "",
        )
      ).json,
    );
    // Cold hydration noticed app rows exist without a _live_table_versions row and bumped seq >= 1
    expect(qAfterCrash.tableSeq.messages).toBeGreaterThanOrEqual(1);
    expect(qAfterCrash.value.count).toBe(10);

    // Explicit flushDeferredObservability() writes _live_table_versions in 1 batch
    h1.core.flushDeferredObservability();
    expect(tableVersionWrites).toBe(1);
    expect(h1.core.hasDirtyTableVersions()).toBe(false);

    const persistedRow = sql.exec<{ seq: number; commit_seq: number }>(
      `SELECT seq, commit_seq FROM _live_table_versions WHERE table_name = 'messages'`,
    )[0];
    expect(persistedRow?.seq).toBe(10);
    expect(persistedRow?.commit_seq).toBe(10);

    // Automatic flush every 64 writes
    tableVersionWrites = 0;
    for (let i = 11; i <= 74; i++) {
      const res = await h1.core.invokeHostedFunctionDirect(
        h1.context,
        "mutation",
        { path: "chat.sendFast", args: { room: "alpha", text: `m${i}`, seq: i } },
        null,
        false,
        "",
      );
      expect(res.status).toBe(200);
    }
    expect(tableVersionWrites).toBe(1);
    expect(h1.core.hasDirtyTableVersions()).toBe(false);
    const persistedAfter64 = sql.exec<{ seq: number }>(
      `SELECT seq FROM _live_table_versions WHERE table_name = 'messages'`,
    )[0];
    expect(persistedAfter64?.seq).toBe(74);
  });
});

// ---------------------------------------------------------------------------
// 4. Router-Level Singleflight + Linearizable Edge L1 Read Cache + Exact Billing
// ---------------------------------------------------------------------------

describe("V3 Integration: Router Singleflight, Linearizable Edge L1 Cache, and Exact Billing", () => {
  test("coalesces concurrent identical reads, serves L1 hits with 0 DO hops, settles exact calls on /v1/internal/usage, and enforces linearizability", async () => {
    let delayOnce = 0;
    const h = await createRouterHarness({
      queryDelayMs: () => {
        const d = delayOnce;
        delayOnce = 0;
        return d;
      },
    });
    await h.deploy("v1");
    await h.mutate("chat.sendFast", { room: "alpha", text: "seed-1", seq: 1 });

    const globalName = `proj:${h.project.id}:hub:global`;
    const globalHub = h.hubs.get(globalName)!;
    const beforeCalls = h.getTotals().settledCalls;
    const beforeInvokes = globalHub.fnInvokeCount;

    // 1. Prime L1 cache with 1 query, then 20 concurrent + 50 sequential cached reads -> 0 additional DO RPCs!
    const primeRes = await h.query("chat.list", { room: "alpha" });
    expect(primeRes.status).toBe(200);
    expect(((await primeRes.json()) as { value: { count: number } }).value.count).toBe(1);
    expect(globalHub.fnInvokeCount - beforeInvokes).toBe(1);

    const concurrentResponses = await Promise.all(
      Array.from({ length: 20 }, () => h.query("chat.list", { room: "alpha" })),
    );
    for (const res of concurrentResponses) {
      expect(res.status).toBe(200);
      const body = (await res.json()) as { value: { count: number } };
      expect(body.value.count).toBe(1);
    }
    expect(globalHub.fnInvokeCount - beforeInvokes).toBe(1);

    // 2. 50 sequential cached reads within TTL (250ms) -> 0 additional DO fnInvokeRpc calls!
    for (let i = 0; i < 50; i++) {
      const res = await h.query("chat.list", { room: "alpha" });
      expect(res.status).toBe(200);
      const body = (await res.json()) as { value: { count: number } };
      expect(body.value.count).toBe(1);
    }
    expect(globalHub.fnInvokeCount - beforeInvokes).toBe(1);

    // 3. Exact billing settlement on /v1/internal/usage -> 0 short calls! (1 prime + 20 + 50 = 71 calls)
    const usageRes = await h.fetchUsageSummary();
    expect(usageRes.status).toBe(200);
    const usage = (await usageRes.json()) as { calls: number; requests: number };
    expect(usage.calls - beforeCalls).toBe(71);
    expect(usage.requests - beforeCalls).toBe(71);
    expect(globalHub.edgeHitFlushes).toBeGreaterThanOrEqual(1);

    // 4. Per-user & server isolation: authenticated user gets separate cache entry
    const aliceToken = await signHs256Jwt(
      { sub: "alice", exp: Math.floor((h.getNow() + 60_000) / 1000) },
      h.signingSecret,
    );
    const aliceRes = await h.query("chat.list", { room: "alpha" }, { token: aliceToken });
    expect(((await aliceRes.json()) as { value: { userId: string } }).value.userId).toBe("alice");
    expect(globalHub.fnInvokeCount - beforeInvokes).toBe(2);

    // 5. Strict linearizability: mutation immediately invalidates L1 cache
    await h.mutate("chat.sendFast", { room: "alpha", text: "seed-2", seq: 2 });
    const afterMut = await h.query("chat.list", { room: "alpha" });
    expect(((await afterMut.json()) as { value: { count: number } }).value.count).toBe(2);

    // 6. Strict linearizability under concurrent read/write race:
    // A slow in-flight read started BEFORE a mutation must NOT poison the L1 cache after the mutation commits!
    h.advanceNow(300); // Expire TTL so next read hits DO
    delayOnce = 25;
    const slowReadPromise = h.query("chat.list", { room: "alpha" });
    await new Promise((r) => setTimeout(r, 5));
    const raceMutRes = await h.mutate("chat.sendFast", { room: "alpha", text: "seed-3", seq: 3 });
    expect(raceMutRes.status).toBe(200);
    await slowReadPromise;

    const postRaceRead = await h.query("chat.list", { room: "alpha" });
    expect(((await postRaceRead.json()) as { value: { count: number } }).value.count).toBe(3);

    // 7. Raw SQL /db/mutate also invalidates L1 cache immediately
    const dbMutRes = await h.request("/db/mutate", {
      method: "POST",
      headers: {
        authorization: `Bearer ${h.serverKey}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({
        statements: [
          {
            sql: 'INSERT INTO "messages" ("_id","_creationTime","room","text","seq") VALUES (?,?,?,?,?)',
            params: ["raw_l1_1", Date.now(), "alpha", "seed-4", 4],
          },
        ],
      }),
    });
    expect(dbMutRes.status).toBe(200);
    const postRawRead = await h.query("chat.list", { room: "alpha" });
    expect(((await postRawRead.json()) as { value: { count: number } }).value.count).toBe(4);

    // 8. TTL expiry (> 250ms) forces fresh DO read
    const invokesBeforeTtl = globalHub.fnInvokeCount;
    h.advanceNow(260);
    const afterTtl = await h.query("chat.list", { room: "alpha" });
    expect(afterTtl.status).toBe(200);
    expect(globalHub.fnInvokeCount).toBe(invokesBeforeTtl + 1);

    // 9. Active WebSocket suppresses Edge L1 caching until socket closes
    const wsRes = await h.request(`/ws?publishableKey=${h.pubKey}`, {
      headers: { upgrade: "websocket" },
    });
    expect(wsRes.status).toBe(200);
    const invokesWithWs = globalHub.fnInvokeCount;
    await h.query("chat.list", { room: "alpha" });
    await h.query("chat.list", { room: "alpha" });
    expect(globalHub.fnInvokeCount).toBe(invokesWithWs + 2);

    // Close socket -> next DO query observes wsActive: false -> L1 cache resumes!
    for (const sock of globalHub.sockets) sock.close();
    h.advanceNow(3_000);
    const invokesAfterClose = globalHub.fnInvokeCount;
    await h.query("chat.list", { room: "alpha" }); // miss -> populates L1 (wsActive: false)
    await h.query("chat.list", { room: "alpha" }); // L1 hit!
    await h.query("chat.list", { room: "alpha" }); // L1 hit!
    expect(globalHub.fnInvokeCount).toBe(invokesAfterClose + 1);
  });
});

// ---------------------------------------------------------------------------
// 5. Hosted Function Sharding (shardKey / hub + Lazy Deployment Sync)
// ---------------------------------------------------------------------------

describe("V3 Integration: Hosted Function Sharding & Lazy Shard Sync", () => {
  test("routes hosted functions by shardKey/hub, lazily syncs deployment without deploy quota, isolates data, and re-syncs on deploy/rollback", async () => {
    const h = await createRouterHarness({ maxShards: 8 });
    const v1 = await h.deploy("v1");

    const globalHubName = `proj:${h.project.id}:hub:global`;
    const globalHub = h.hubs.get(globalHubName)!;

    // 1. Mutate & query on explicit shard-1 and shard-2 (strict isolation!)
    const mShard1 = await h.mutate("chat.sendFast", { room: "alpha", text: "on-shard-1", seq: 1 }, { hub: "shard-1" });
    expect(mShard1.status).toBe(200);

    const mShard2a = await h.mutate("chat.sendFast", { room: "alpha", text: "on-shard-2a", seq: 1 }, { hub: "shard-2" });
    expect(mShard2a.status).toBe(200);
    const mShard2b = await h.mutate("chat.sendFast", { room: "alpha", text: "on-shard-2b", seq: 2 }, { hub: "shard-2" });
    expect(mShard2b.status).toBe(200);

    // shard-1 has 1 row, shard-2 has 2 rows, global has 0 rows!
    const qShard1 = (await (await h.query("chat.list", { room: "alpha" }, { hub: "shard-1" })).json()) as {
      value: { count: number; version: string };
    };
    const qShard2 = (await (await h.query("chat.list", { room: "alpha" }, { hub: "shard-2" })).json()) as {
      value: { count: number; version: string };
    };
    const qGlobal = (await (await h.query("chat.list", { room: "alpha" })).json()) as {
      value: { count: number; version: string };
    };
    expect(qShard1.value.count).toBe(1);
    expect(qShard1.value.version).toBe("v1");
    expect(qShard2.value.count).toBe(2);
    expect(qShard2.value.version).toBe("v1");
    expect(qGlobal.value.count).toBe(0);

    // Lazy sync exported from global ONCE and synced each shard ONCE (not on every call!)
    expect(globalHub.exportCount).toBe(1);
    const shard1Hub = h.hubs.get(`proj:${h.project.id}:hub:shard-1`)!;
    const shard2Hub = h.hubs.get(`proj:${h.project.id}:hub:shard-2`)!;
    expect(shard1Hub.syncCount).toBe(1);
    expect(shard2Hub.syncCount).toBe(1);

    // Shard sync does NOT charge deploy quota in shard's _live_meta
    const shard1DeployUsage = shard1Hub.core.getObsLogs({ limit: 50 });
    expect(shard1DeployUsage.logs.some((l) => l.kind === "deploy")).toBe(false);

    // 2. Deterministic shardKey routing + env vars propagated to shard
    const shardKeyMut = await h.mutate(
      "chat.sendFast",
      { room: "tenant", text: "hello-tenant", seq: 1 },
      { shardKey: "tenant-acme-99" },
    );
    expect(shardKeyMut.status).toBe(200);
    const shardKeyVer = (await (await h.query("chat.version", {}, { shardKey: "tenant-acme-99" })).json()) as {
      value: { version: string; secretPresent: boolean };
    };
    expect(shardKeyVer.value).toEqual({ version: "v1", secretPresent: true });

    // 3. Deploy v2 on global -> shards automatically sync to v2 on next request!
    const v2 = await h.deploy("v2");
    expect(v2.release).not.toBe(v1.release);

    const qShard1V2 = (await (await h.query("chat.version", {}, { hub: "shard-1" })).json()) as {
      value: { version: string; secretPresent: boolean };
    };
    expect(qShard1V2.value.version).toBe("v2");
    expect(shard1Hub.syncCount).toBe(2);
    // Data on shard-1 is preserved across release sync!
    const qShard1DataAfterV2 = (await (await h.query("chat.list", { room: "alpha" }, { hub: "shard-1" })).json()) as {
      value: { count: number; version: string };
    };
    expect(qShard1DataAfterV2.value.count).toBe(1);
    expect(qShard1DataAfterV2.value.version).toBe("v2");

    // 4. Rollback to v1 on global -> shard-1 automatically re-syncs back to v1!
    const rollbackRes = await h.request("/fn/rollback", {
      method: "POST",
      headers: {
        authorization: `Bearer ${h.serverKey}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ expectedRelease: v2.release }),
    });
    expect(rollbackRes.status).toBe(200);

    const qShard1RolledBack = (await (await h.query("chat.version", {}, { hub: "shard-1" })).json()) as {
      value: { version: string };
    };
    expect(qShard1RolledBack.value.version).toBe("v1");
    expect(shard1Hub.syncCount).toBe(3);

    // 5. Sharded WebSocket upgrade lazily syncs shard-5 so WS rpc_req works immediately
    const wsShardRes = await h.request(`/ws?hub=shard-5&publishableKey=${h.pubKey}`, {
      headers: { upgrade: "websocket" },
    });
    expect(wsShardRes.status).toBe(200);
    const shard5Hub = h.hubs.get(`proj:${h.project.id}:hub:shard-5`)!;
    expect(shard5Hub.syncCount).toBe(1);
    const shard5Ws = shard5Hub.sockets[0]!;
    shard5Ws.clear();
    await shard5Hub.core.onMessage(
      shard5Ws,
      JSON.stringify({ type: "rpc_req", id: "s5_q1", kind: "query", path: "chat.version", args: {} }),
    );
    expect(shard5Ws.messages()[0]).toMatchObject({
      type: "rpc_res",
      id: "s5_q1",
      ok: true,
      value: { version: "v1", secretPresent: true },
    });
  });
});
