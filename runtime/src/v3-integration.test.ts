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
  INTERNAL_BASE_URL_HEADER,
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
              storage: (req: string) => Promise<string>,
            ) {
              if (input.kind === "mutation" && input.path === "chat.send" && input.args.approval) {
                if (input.args.approval === "register") {
                  const grant = await storage(JSON.stringify({ op: "sessionGrant", path: input.path, publicKey: "A".repeat(87) }));
                  return JSON.stringify({ value: JSON.parse(grant) });
                }
                // Even a no-op submission must go through collector admission.
                await storage(JSON.stringify({ op: "sessionVerify", grants: [null, null] }));
                await storage(JSON.stringify({ op: "sessionCollect", group: "cup", slots: [{ slot: 0 }], waitMs: 25 }));
                return JSON.stringify({ value: null });
              }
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
          if (node.core.needsShardDeployment(context)) {
            return { status: 404, needsDeployment: true, json: "{}" };
          }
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
        async getDeploymentReleaseRpc(context: LiveHubRuntimeContext) {
          const node = getHubNode(name);
          node.core.applyRuntimeContextForRpc(context);
          return node.core.getDeploymentRelease();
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
            const baseUrl = request.headers.get(INTERNAL_BASE_URL_HEADER) ?? undefined;
            const ws = new MockSocket(node.core.createAttachment(parsedUser.user, parsedUser.expiresAt, baseUrl));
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
  test("signed grants and submissions require the policy and keys that authenticated the socket", async () => {
    const h = createCoreHarness({ enablePlans: false });
    await h.deploy();
    const { core } = h;
    const ws = h.connect({ id: "alice" }, h.getNow() + 60_000);
    const authenticate = async (secret: string) => {
      const token = await signHs256Jwt({ sub: "alice", exp: Math.floor(h.getNow() / 1000) + 120 }, secret);
      ws.clear();
      await core.onMessage(ws, JSON.stringify({ type: "auth", token }));
      return ws.messages()[0]!.type;
    };
    const attempt = async (approval: string) => {
      ws.clear();
      await core.onMessage(ws, JSON.stringify({
        type: "rpc_req", id: "test", kind: "mutation", path: "chat.send", args: { approval, group: "cup" },
      }));
      return ws.messages()[0]!;
    };
    const stale = { ok: false, code: "unauthorized", status: 401 };
    expect(await attempt("register")).toMatchObject(stale); // old socket with no stamp
    expect(await authenticate(h.signingSecret)).toBe("auth_ok");
    expect(await attempt("register")).toMatchObject({ ok: true, value: { actor: "alice" } });
    expect(await attempt("collect")).toMatchObject({ ok: true, value: { rejected: ["cup:0"] } });
    // A serialized attachment must survive a wake, without secrets or stamps sent to the client.
    const saved = JSON.stringify(ws.getAttachment());
    expect(saved).not.toContain(h.signingSecret);
    expect(saved).toContain("sessionStamp");
    ws.setAttachment(JSON.parse(saved));
    expect(await attempt("register")).toMatchObject({ ok: true });
    const rotated = crypto.randomUUID();
    core.setRuntimeContext({ ...h.context, signingSecret: rotated });
    expect(await attempt("register")).toMatchObject(stale);
    expect(await attempt("collect")).toMatchObject(stale);
    expect(await authenticate(h.signingSecret)).toBe("auth_error");
    expect(await attempt("collect")).toMatchObject(stale);
    expect(await authenticate(rotated)).toBe("auth_ok");
    expect(JSON.stringify(ws.messages())).not.toContain("sessionStamp");
    expect(await attempt("register")).toMatchObject({ ok: true });
    const current = core.getRuntimeContext();
    core.setRuntimeContext({ ...current, authConfig: { ...current.authConfig, allowAnonymous: false } });
    expect(await attempt("collect")).toMatchObject(stale);
    expect(await authenticate(rotated)).toBe("auth_ok");
    expect(await attempt("collect")).toMatchObject({ ok: true });
  });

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
  test("a cold router initializes an empty shard on first read or write, without replaying missing handlers", async () => {
    const h = await createRouterHarness({ maxShards: 4 });
    await h.deploy("v1");
    const global = h.hubs.get(`proj:${h.project.id}:hub:global`)!;
    resetRouterEdgeState();
    const first = await h.query("chat.list", { room: "alpha" }, { hub: "shard-0" });
    expect(first.status).toBe(200);
    expect(global.exportCount).toBe(1);
    resetRouterEdgeState();
    const firstWrite = await h.mutate("chat.sendFast", { room: "alpha", text: "once", seq: 1 }, { hub: "shard-1" });
    expect(firstWrite.status).toBe(200);
    expect(global.exportCount).toBe(2);
    const shard = h.hubs.get(`proj:${h.project.id}:hub:shard-1`)!;
    expect(shard.syncCount).toBe(1);
    resetRouterEdgeState();
    const after = await h.query("chat.list", { room: "alpha" }, { hub: "shard-1" });
    expect(await after.json()).toMatchObject({ value: { count: 1 } });
    const before = shard.fnInvokeCount;
    const missing = await h.mutate("chat.missing", {}, { hub: "shard-1" });
    expect(missing.status).toBe(404);
    expect(shard.fnInvokeCount - before).toBe(1);
    expect(global.exportCount).toBe(2);
  });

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
    expect(shard5Ws.getAttachment()?.baseUrl).toBe(`https://api.andromedus.dev/v1/projects/${h.project.slug}`);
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

// ---------------------------------------------------------------------------
// 6. Track 2 Hardening Regression Tests
// ---------------------------------------------------------------------------

describe("Track 2 Hardening: Shard Sync Security, Monotonicity, Concurrency, Crash Recovery, Kill Switches, BaseURL & Pure-Read Flush", () => {
  test("pre-claim anonymous bundle cannot escalate to owner capabilities via shard sync after claim", async () => {
    const createLoaderWithOwnerCap = () =>
      ({
        get(_id: string, factory: () => { modules?: Record<string, string> }) {
          const spec = factory();
          const source = String(spec.modules?.["handlers.js"] ?? "");
          const versionTag = /VERSION:([A-Za-z0-9_.-]+)/.exec(source)?.[1] ?? "v1";
          return {
            getEntrypoint() {
              return {
                async describe() {
                  return JSON.stringify([
                    ["jobs.scheduleOne", "mutation", "public"],
                    ["ai.run", "action", "public"],
                  ]);
                },
                async run(
                  input: { kind: string; path: string },
                  _db: (req: string) => string,
                  storage: (req: string) => Promise<string>,
                ) {
                  if (input.path === "jobs.scheduleOne") {
                    const res = await storage(
                      JSON.stringify({ op: "schedule", name: "t1", path: "jobs.scheduleOne", delayMs: 1000, args: {} }),
                    );
                    return JSON.stringify({ value: { version: versionTag, scheduled: JSON.parse(res) } });
                  }
                  if (input.path === "ai.run") {
                    const res = await storage(JSON.stringify({ op: "ai", input: { prompt: "hi" } }));
                    return JSON.stringify({ value: { version: versionTag, ai: JSON.parse(res) } });
                  }
                  throw new Error(`Unexpected ${input.path}`);
                },
              };
            },
          } as unknown as WorkerStub;
        },
      }) as unknown as WorkerLoader;

    const manifestFor = (version: string) => ({
      version,
      queries: [],
      mutations: [{ path: "jobs.scheduleOne", kind: "mutation", visibility: "public" }],
      actions: [{ path: "ai.run", kind: "action", visibility: "public" }],
    });

    const anonCtx: LiveHubRuntimeContext = {
      projectId: "proj_claim_sec",
      projectSlug: "claimsec",
      hub: "global",
      tier: "free",
      status: "active",
      isAnonymous: true,
      expiresAt: new Date(1_750_000_000_000 + 86_400_000).toISOString(),
      limits: resolveProjectLimits("free"),
      authConfig: { mode: "open", allowAnonymous: true },
      signingSecret: "anon-secret",
    };

    const globalSql = createSqliteBackend();
    const globalCore = new StandaloneLiveHubCore({
      sql: globalSql,
      sockets: { list: () => [] },
      alarm: { set: async () => {}, delete: async () => {} },
      now: () => 1_750_000_000_000,
      context: anonCtx,
      functionLoader: createLoaderWithOwnerCap(),
      provider: async () => JSON.stringify({ ok: true }),
    });
    globalCore.initSchema();

    // 1. Deploy pre-claim bundle while project is anonymous
    const depAnon = await globalCore.handleRpc(
      new Request("https://test.invalid/__live/fn/deploy", {
        method: "POST",
        headers: {
          [INTERNAL_CONTEXT_HEADER]: JSON.stringify(anonCtx),
          [INTERNAL_SECRET_AUTHED_HEADER]: "1",
        },
        body: JSON.stringify({
          version: "v1-anon",
          bundle: "// VERSION:v1-anon",
          manifest: manifestFor("v1-anon"),
          schema: MESSAGES_SCHEMA,
        }),
      }),
    );
    expect(depAnon.status).toBe(200);

    // 2. Project is now CLAIMED (isAnonymous: false, new signingSecret)
    const claimedGlobalCtx: LiveHubRuntimeContext = {
      ...anonCtx,
      isAnonymous: false,
      expiresAt: null,
      signingSecret: "owner-secret",
      configVersion: 2,
    };
    const claimedShardCtx: LiveHubRuntimeContext = {
      ...claimedGlobalCtx,
      hub: "shard-1",
    };
    globalCore.applyRuntimeContextForRpc(claimedGlobalCtx);

    // Export from claimed global MUST preserve anonymous: true for pre-claim release!
    const exportedPreClaim = globalCore.exportDeployment();
    expect(exportedPreClaim).not.toBeNull();
    expect(exportedPreClaim!.anonymous).toBe(true);

    // 3. Sync pre-claim bundle onto claimed shard-1
    const shardSql = createSqliteBackend();
    const shardCore = new StandaloneLiveHubCore({
      sql: shardSql,
      sockets: { list: () => [] },
      alarm: { set: async () => {}, delete: async () => {} },
      now: () => 1_750_000_000_000,
      context: claimedShardCtx,
      functionLoader: createLoaderWithOwnerCap(),
      provider: async () => JSON.stringify({ ok: true }),
    });
    shardCore.initSchema();

    const syncRes = await shardCore.syncDeployment(exportedPreClaim!);
    expect(syncRes.synced).toBe(true);
    const histRow = shardSql.exec<{ anonymous: number }>(`SELECT anonymous FROM _live_fn_history WHERE id = 1`)[0];
    expect(histRow?.anonymous).toBe(1);

    // Owner-only scheduling AND AI capability MUST STILL BE BLOCKED on shard-1!
    const schedBlocked = await shardCore.invokeHostedFunctionDirect(
      claimedShardCtx,
      "mutation",
      { path: "jobs.scheduleOne", args: {} },
      null,
      false,
      "",
    );
    expect(schedBlocked.status).toBe(400);

    const aiBlocked = await shardCore.invokeHostedFunctionDirect(
      claimedShardCtx,
      "action",
      { path: "ai.run", args: {} },
      null,
      false,
      "",
    );
    expect(aiBlocked.status).toBe(400);

    // 4. Fail-closed if a legacy payload omits `anonymous`
    const legacyPayload = {
      ...exportedPreClaim!,
      release: "rel-legacy-missing-anon",
      deploymentEpoch: exportedPreClaim!.deploymentEpoch + 1,
    } as Record<string, unknown>;
    delete legacyPayload.anonymous;
    await shardCore.syncDeployment(legacyPayload as unknown as ExportedDeployment);
    expect(shardSql.exec<{ anonymous: number }>(`SELECT anonymous FROM _live_fn_history WHERE id = 1`)[0]?.anonymous).toBe(1);

    // 5. Once owner redeploys on global, exported.anonymous becomes false and shard unlocks owner capabilities
    const depOwner = await globalCore.handleRpc(
      new Request("https://test.invalid/__live/fn/deploy", {
        method: "POST",
        headers: {
          [INTERNAL_CONTEXT_HEADER]: JSON.stringify(claimedGlobalCtx),
          [INTERNAL_SECRET_AUTHED_HEADER]: "1",
        },
        body: JSON.stringify({
          version: "v2-owner",
          bundle: "// VERSION:v2-owner",
          manifest: manifestFor("v2-owner"),
          schema: MESSAGES_SCHEMA,
        }),
      }),
    );
    expect(depOwner.status).toBe(200);
    const exportedOwner = globalCore.exportDeployment()!;
    expect(exportedOwner.anonymous).toBe(false);
    expect(exportedOwner.deploymentEpoch).toBeGreaterThan(exportedPreClaim!.deploymentEpoch);

    // Ensure shard epoch is behind owner redeploy before syncing
    shardSql.exec(`UPDATE _live_meta SET value = ? WHERE key = 'fn_deployment_epoch'`, String(exportedOwner.deploymentEpoch - 1));
    await shardCore.syncDeployment(exportedOwner);
    expect(shardSql.exec<{ anonymous: number }>(`SELECT anonymous FROM _live_fn_history WHERE id = 1`)[0]?.anonymous).toBe(0);

    const aiAllowed = await shardCore.invokeHostedFunctionDirect(
      claimedShardCtx,
      "action",
      { path: "ai.run", args: {} },
      null,
      false,
      "",
    );
    expect(aiAllowed.status).toBe(200);
  });

  test("multi-isolate shard sync enforces monotonic release epochs, TTL refresh, and blocks breaking schema downgrades", async () => {
    const h = await createRouterHarness({ maxShards: 8 });
    const globalHub = () => h.hubs.get(`proj:${h.project.id}:hub:global`)!;
    const shard1Hub = () => h.hubs.get(`proj:${h.project.id}:hub:shard-1`)!;

    // 1. Deploy v1 and sync shard-1
    await h.deploy("v1");
    const q1 = await h.query("chat.version", {}, { hub: "shard-1" });
    expect(((await q1.json()) as { value: { version: string } }).value.version).toBe("v1");
    const staleV1Export = globalHub().core.exportDeployment()!;
    expect(staleV1Export.deploymentEpoch).toBe(1);

    // 2. Deploy v2 with an additive column via global directly (simulating deploy hitting a DIFFERENT Worker isolate!)
    const schemaV2 = {
      version: 2,
      tables: [
        {
          ...MESSAGES_SCHEMA.tables[0]!,
          columns: [
            ...MESSAGES_SCHEMA.tables[0]!.columns,
            { name: "edited", sqlType: "INTEGER", optional: true, nullable: true },
          ],
        },
      ],
    };
    const depV2 = await globalHub().core.handleRpc(
      new Request("https://test.invalid/__live/fn/deploy", {
        method: "POST",
        headers: {
          [INTERNAL_SECRET_AUTHED_HEADER]: "1",
        },
        body: JSON.stringify({
          version: "v2",
          bundle: "// VERSION:v2",
          manifest: buildManifest("v2"),
          schema: schemaV2,
          env: { API_SECRET: "shard-secret" },
        }),
      }),
    );
    expect(depV2.status).toBe(200);
    const v2Export = globalHub().core.exportDeployment()!;
    expect(v2Export.deploymentEpoch).toBe(2);

    // Advance past router shard-sync metadata TTL (> 60000ms) -> isolate refreshes from global and upgrades shard-1!
    h.advanceNow(61_000);
    const q2 = await h.query("chat.version", {}, { hub: "shard-1" });
    expect(((await q2.json()) as { value: { version: string } }).value.version).toBe("v2");

    // 3. Stale isolate pushing v1 (epoch 1) onto upgraded shard-1 (epoch 2) MUST be rejected as stale!
    const downgradeAttempt = await shard1Hub().core.syncDeployment(staleV1Export);
    expect(downgradeAttempt.synced).toBe(false);
    expect(downgradeAttempt.stale).toBe(true);
    expect(downgradeAttempt.release).toBe(v2Export.release);
    expect(downgradeAttempt.deploymentEpoch).toBe(2);

    // shard-1 STILL runs v2 and still has the `edited` column!
    const qAfterStale = await h.query("chat.version", {}, { hub: "shard-1" });
    expect(((await qAfterStale.json()) as { value: { version: string } }).value.version).toBe("v2");
    const shardCols = shard1Hub().core.getSchema().snapshot!.tables[0]!.columns.map((c) => c.name);
    expect(shardCols).toContain("edited");

    // 4. Even a higher-epoch sync payload with a BREAKING schema migration (dropping table `messages`) is rejected!
    const breakingPayload: ExportedDeployment = {
      ...v2Export,
      release: "rel-breaking-3",
      version: "v3",
      deploymentEpoch: 3,
      schema: { version: 3, tables: [] },
    };
    await expect(shard1Hub().core.syncDeployment(breakingPayload)).rejects.toThrow(/Breaking schema migration blocked/i);
    // Shard remains cleanly on v2
    expect(shard1Hub().core.exportDeployment()?.release).toBe(v2Export.release);
  });

  test("concurrent overlapping mutations isolate commit changes and deliver live query deltas to every subscriber", async () => {
    let releaseFirstAlarm!: () => void;
    let firstAlarmEntered!: () => void;
    const firstAlarmReady = new Promise<void>((r) => {
      firstAlarmEntered = r;
    });
    const firstAlarmGate = new Promise<void>((r) => {
      releaseFirstAlarm = r;
    });
    let alarmSetCount = 0;

    const sql = createSqliteBackend();
    const sockets: MockSocket[] = [];
    const context: LiveHubRuntimeContext = {
      projectId: "proj_race",
      projectSlug: "raceapp",
      hub: "global",
      tier: "pro",
      status: "active",
      limits: resolveProjectLimits("pro"),
      authConfig: { mode: "open", allowAnonymous: true },
      signingSecret: "race-secret",
    };

    const raceLoader = {
      get() {
        return {
          getEntrypoint() {
            return {
              async describe() {
                return JSON.stringify([
                  ["chat.fastList", "query", "public"],
                  ["chat.sendWithJob", "mutation", "public"],
                ]);
              },
              async plans() {
                return JSON.stringify({ "chat.fastList": FAST_PLANS["chat.fastList"] });
              },
              async run(
                input: { kind: string; path: string; args: Record<string, unknown> },
                database: (req: string) => string,
                storage: (req: string) => Promise<string>,
              ) {
                if (input.path === "chat.sendWithJob") {
                  const room = String(input.args.room);
                  const text = String(input.args.text);
                  const seq = Number(input.args.seq);
                  const id = JSON.parse(
                    database(JSON.stringify({ op: "insert", table: "messages", value: { room, text, seq } })),
                  ) as string;
                  if (input.args.scheduleJob === true) {
                    // Staging a job forces `await this.deps.syncAlarm()` AFTER commitFunction()!
                    await storage(
                      JSON.stringify({ op: "schedule", name: "chat.sendWithJob", runAt: 1_750_000_060_000, args: {} }),
                    );
                  }
                  return JSON.stringify({ value: { id, room, text, seq } });
                }
                throw new Error(`Unexpected ${input.path}`);
              },
            };
          },
        } as unknown as WorkerStub;
      },
    } as unknown as WorkerLoader;

    const core = new StandaloneLiveHubCore({
      sql,
      sockets: { list: () => sockets },
      alarm: {
        set: async () => {
          alarmSetCount++;
          if (alarmSetCount === 1) {
            firstAlarmEntered();
            await firstAlarmGate;
          }
        },
        delete: async () => {},
      },
      now: () => 1_750_000_000_000,
      context,
      functionLoader: raceLoader,
    });
    core.initSchema();

    const depRes = await core.handleRpc(
      new Request("https://test.invalid/__live/fn/deploy", {
        method: "POST",
        headers: { [INTERNAL_CONTEXT_HEADER]: JSON.stringify(context), [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
        body: JSON.stringify({
          version: "v1",
          bundle: "// race",
          manifest: {
            version: "v1",
            queries: [{ path: "chat.fastList", kind: "query", visibility: "public" }],
            mutations: [{ path: "chat.sendWithJob", kind: "mutation", visibility: "public" }],
            actions: [],
          },
          schema: MESSAGES_SCHEMA,
        }),
      }),
    );
    expect(depRes.status).toBe(200);
    // Reset alarmSetCount after deploy's syncAlarm
    alarmSetCount = 0;

    const wsAlpha = new MockSocket(core.createAttachment(null, null));
    const wsBeta = new MockSocket(core.createAttachment(null, null));
    sockets.push(wsAlpha, wsBeta);
    await core.onMessage(
      wsAlpha,
      JSON.stringify({ type: "query_subscribe", subId: "sub_a", path: "chat.fastList", args: { room: "alpha", limit: 5 } }),
    );
    await core.onMessage(
      wsBeta,
      JSON.stringify({ type: "query_subscribe", subId: "sub_b", path: "chat.fastList", args: { room: "beta", limit: 5 } }),
    );
    wsAlpha.clear();
    wsBeta.clear();

    // Mutation 1 commits write to room "alpha", then yields inside `await this.deps.syncAlarm()`
    const m1Promise = core.invokeHostedFunctionDirect(
      context,
      "mutation",
      { path: "chat.sendWithJob", args: { room: "alpha", text: "from-m1", seq: 1, scheduleJob: true } },
      null,
      false,
      "",
    );
    await firstAlarmReady;

    // While M1 is paused post-commit, Mutation 2 runs and commits a write to room "beta"
    const m2Res = await core.invokeHostedFunctionDirect(
      context,
      "mutation",
      { path: "chat.sendWithJob", args: { room: "beta", text: "from-m2", seq: 1, scheduleJob: false } },
      null,
      false,
      "",
    );
    expect(m2Res.status).toBe(200);

    // Resume M1 -> M1 MUST STILL push its own `alpha` delta without being clobbered by M2!
    releaseFirstAlarm();
    const m1Res = await m1Promise;
    expect(m1Res.status).toBe(200);

    expect(wsAlpha.messages()).toHaveLength(1);
    expect(wsAlpha.messages()[0]).toMatchObject({
      type: "query_delta",
      subId: "sub_a",
      ops: [{ op: "upsert", row: { room: "alpha", text: "from-m1", seq: 1 } }],
    });
    expect(wsBeta.messages()).toHaveLength(1);
    expect(wsBeta.messages()[0]).toMatchObject({
      type: "query_delta",
      subId: "sub_b",
      ops: [{ op: "upsert", row: { room: "beta", text: "from-m2", seq: 1 } }],
    });
  });

  test("deferred table-version crash recovery never regresses seq across burst inserts, UPDATE, DELETE, and double crash", async () => {
    const sql = createSqliteBackend();
    const h1 = createCoreHarness({ sql, deferObservability: true });
    await h1.deploy("v1");

    // 1. Burst of 10 INSERTs (unflushed), then abrupt crash -> cold boot MUST NOT regress below 10!
    let firstId = "";
    for (let i = 1; i <= 10; i++) {
      const r = await h1.core.invokeHostedFunctionDirect(
        h1.context,
        "mutation",
        { path: "chat.sendFast", args: { room: "alpha", text: `m${i}`, seq: i } },
        null,
        false,
        "",
      );
      expect(r.status).toBe(200);
      if (i === 1) firstId = (JSON.parse(r.json) as { value: string }).value;
    }
    const qPreCrash1 = JSON.parse(
      (await h1.core.invokeHostedFunctionDirect(h1.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    );
    expect(qPreCrash1.tableSeq.messages).toBe(10);

    const boot2 = createCoreHarness({ sql, deferObservability: true });
    const qBoot2 = JSON.parse(
      (await boot2.core.invokeHostedFunctionDirect(boot2.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    );
    expect(qBoot2.tableSeq.messages).toBeGreaterThanOrEqual(10);

    // 2. Double crash: boot2 mutates once (flushes recovered floor), mutates 3 more times (unflushed), crashes again!
    for (let i = 11; i <= 14; i++) {
      await boot2.core.invokeHostedFunctionDirect(
        boot2.context,
        "mutation",
        { path: "chat.sendFast", args: { room: "alpha", text: `m${i}`, seq: i } },
        null,
        false,
        "",
      );
    }
    const qBoot2BeforeCrash = JSON.parse(
      (await boot2.core.invokeHostedFunctionDirect(boot2.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    );
    const boot3 = createCoreHarness({ sql, deferObservability: true });
    const qBoot3 = JSON.parse(
      (await boot3.core.invokeHostedFunctionDirect(boot3.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    );
    expect(qBoot3.tableSeq.messages).toBeGreaterThanOrEqual(qBoot2BeforeCrash.tableSeq.messages);

    // 3. Flush cleanly, then run an UPDATE (preserves _creationTime!) and crash before flush -> seq MUST advance!
    boot3.core.flushDeferredObservability();
    const seqAfterFlush = JSON.parse(
      (await boot3.core.invokeHostedFunctionDirect(boot3.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    ).tableSeq.messages as number;

    const editRes = await boot3.core.invokeHostedFunctionDirect(
      boot3.context,
      "mutation",
      { path: "chat.edit", args: { id: firstId, room: "alpha", text: "edited-before-crash", seq: 1 } },
      null,
      false,
      "",
    );
    expect(editRes.status).toBe(200);

    const boot4AfterUpdateCrash = createCoreHarness({ sql, deferObservability: true });
    const qBoot4 = JSON.parse(
      (await boot4AfterUpdateCrash.core.invokeHostedFunctionDirect(boot4AfterUpdateCrash.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    );
    expect(qBoot4.tableSeq.messages).toBeGreaterThan(seqAfterFlush);

    // Reconnecting client holding `since = seqAfterFlush` MUST receive coalesced invalidation!
    const reconnectWs = boot4AfterUpdateCrash.connect({ id: "u1" }, boot4AfterUpdateCrash.getNow() + 60_000);
    reconnectWs.clear();
    await boot4AfterUpdateCrash.core.onMessage(
      reconnectWs,
      JSON.stringify({ type: "subscribe", topic: "__fn:dirty:messages", since: seqAfterFlush }),
    );
    expect(reconnectWs.messages().some((m) => m.type === "event" && m.topic === "__fn:dirty:messages")).toBe(true);

    // 4. Flush cleanly, DELETE all rows leaving table empty (COUNT(*) === 0), crash before flush -> seq MUST advance!
    boot4AfterUpdateCrash.core.flushDeferredObservability();
    const seqBeforeDelete = JSON.parse(
      (await boot4AfterUpdateCrash.core.invokeHostedFunctionDirect(boot4AfterUpdateCrash.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    ).tableSeq.messages as number;
    sql.exec(`DELETE FROM "messages"`);
    expect(sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM "messages"`)[0]!.c).toBe(0);

    const boot5AfterDeleteCrash = createCoreHarness({ sql, deferObservability: true });
    const qBoot5 = JSON.parse(
      (await boot5AfterDeleteCrash.core.invokeHostedFunctionDirect(boot5AfterDeleteCrash.context, "query", { path: "chat.list", args: { room: "alpha" } }, null, false, "")).json,
    );
    expect(qBoot5.tableSeq.messages).toBeGreaterThan(seqBeforeDelete);
  });

  test("WS RPC enforces kill switches, propagates real baseUrl for storage URLs, and includes AppError details on query_error", async () => {
    let killed = false;
    const sql = createSqliteBackend();
    const sockets: MockSocket[] = [];
    const context: LiveHubRuntimeContext = {
      projectId: "proj_ws_sec",
      projectSlug: "wssec",
      hub: "global",
      tier: "pro",
      status: "active",
      limits: resolveProjectLimits("pro"),
      authConfig: { mode: "open", allowAnonymous: true },
      signingSecret: ["test", "ws", "hmac"].join("_"),
    };

    const loader = {
      get() {
        return {
          getEntrypoint() {
            return {
              async describe() {
                return JSON.stringify([
                  ["chat.boom", "query", "public"],
                  ["files.uploadUrl", "mutation", "public"],
                ]);
              },
              async run(
                input: { path: string; env: Record<string, string> },
                _db: (req: string) => string,
                storage: (req: string) => Promise<string>,
              ) {
                if (input.path === "files.uploadUrl") {
                  const res = JSON.parse(await storage(JSON.stringify({ op: "generateUploadUrl" }))) as {
                    uploadUrl: string;
                  };
                  return JSON.stringify({ value: res.uploadUrl });
                }
                if (input.path === "chat.boom") {
                  return JSON.stringify({
                    appError: {
                      code: "forbidden",
                      message: `Denied secret=${input.env.SECRET_VAL}`,
                      data: { reason: "policy", leaked: input.env.SECRET_VAL },
                    },
                  });
                }
                throw new Error(`Unexpected ${input.path}`);
              },
            };
          },
        } as unknown as WorkerStub;
      },
    } as unknown as WorkerLoader;

    const core = new StandaloneLiveHubCore({
      sql,
      sockets: { list: () => sockets },
      alarm: { set: async () => {}, delete: async () => {} },
      now: () => 1_750_000_000_000,
      context,
      disabled: () => killed,
      functionLoader: loader,
    });
    core.initSchema();

    const secretMarker = ["ws", "err", "secret", "777"].join("-");
    const dep = await core.handleRpc(
      new Request("https://test.invalid/__live/fn/deploy", {
        method: "POST",
        headers: { [INTERNAL_CONTEXT_HEADER]: JSON.stringify(context), [INTERNAL_SECRET_AUTHED_HEADER]: "1" },
        body: JSON.stringify({
          version: "v1",
          bundle: "// ws-sec",
          manifest: {
            version: "v1",
            queries: [{ path: "chat.boom", kind: "query", visibility: "public" }],
            mutations: [{ path: "files.uploadUrl", kind: "mutation", visibility: "public" }],
            actions: [],
          },
          schema: MESSAGES_SCHEMA,
          env: { SECRET_VAL: secretMarker },
        }),
      }),
    );
    expect(dep.status).toBe(200);

    // 1. Real baseUrl captured on socket attachment produces full https:// upload URL via WS RPC
    const ws = new MockSocket(
      core.createAttachment({ id: "u1" }, null, "https://api.andromedus.dev/v1/projects/wssec"),
    );
    sockets.push(ws);
    await core.onMessage(
      ws,
      JSON.stringify({ type: "rpc_req", id: "u_url", kind: "mutation", path: "files.uploadUrl", args: {} }),
    );
    const urlRes = ws.messages()[0] as { ok: boolean; value: string };
    expect(urlRes.ok).toBe(true);
    expect(urlRes.value.startsWith("https://api.andromedus.dev/v1/projects/wssec/storage/upload?")).toBe(true);
    ws.clear();

    // 2. Binary ArrayBuffer rpc_req also works end-to-end
    const binReq = new TextEncoder().encode(
      JSON.stringify({ type: "rpc_req", id: "u_bin", kind: "mutation", path: "files.uploadUrl", args: {} }),
    ).slice().buffer;
    await core.onMessage(ws, binReq);
    expect((ws.messages()[0] as { id: string; ok: boolean }).id).toBe("u_bin");
    expect((ws.messages()[0] as { ok: boolean }).ok).toBe(true);
    ws.clear();

    // 3. query_subscribe on AppError returns query_error carrying scrubbed `details` matching HTTP/RPC
    await core.onMessage(
      ws,
      JSON.stringify({ type: "query_subscribe", subId: "sub_boom", path: "chat.boom", args: {} }),
    );
    const qErr = ws.messages()[0]!;
    expect(qErr).toMatchObject({
      type: "query_error",
      subId: "sub_boom",
      code: "forbidden",
      details: {
        data: { reason: "policy", leaked: "[REDACTED]" },
      },
    });
    expect(String(qErr.message)).toContain("[REDACTED]");
    expect(String(qErr.message)).not.toContain(secretMarker);
    ws.clear();

    // 4. Kill switch (`disabled: () => true`) blocks WS rpc_req and query_subscribe immediately with 503 unavailable
    killed = true;
    const eventsBeforeKill = core.getMonthlyEventsUsed();
    await core.onMessage(
      ws,
      JSON.stringify({ type: "rpc_req", id: "u_killed", kind: "mutation", path: "files.uploadUrl", args: {} }),
    );
    expect(ws.messages()[0]).toMatchObject({
      type: "rpc_res",
      id: "u_killed",
      ok: false,
      code: "unavailable",
      status: 503,
    });
    ws.clear();

    await core.onMessage(
      ws,
      JSON.stringify({ type: "query_subscribe", subId: "sub_killed", path: "chat.boom", args: {} }),
    );
    expect(ws.messages()[0]).toMatchObject({
      type: "query_error",
      subId: "sub_killed",
      code: "unavailable",
    });
    expect(core.getMonthlyEventsUsed()).toBe(eventsBeforeKill);
  });

  test("pure reads mark hasPendingDeferredFlush so buffered daily attempt budget flushes before hibernation", async () => {
    const sql = createSqliteBackend();
    const h = createCoreHarness({ sql, deferObservability: true });
    await h.deploy("v1");
    h.core.flushDeferredObservability();
    expect(h.core.hasPendingDeferredFlush()).toBe(false);

    // Run 15 pure reads (no table mutations, so hasDirtyTableVersions() stays false)
    for (let i = 0; i < 15; i++) {
      const r = await h.core.invokeHostedFunctionDirect(
        h.context,
        "query",
        { path: "chat.list", args: { room: "alpha" } },
        null,
        false,
        "",
      );
      expect(r.status).toBe(200);
    }
    expect(h.core.hasDirtyTableVersions()).toBe(false);
    // Pure reads MUST mark hasPendingDeferredFlush() true so hub-do.ts arms its flush alarm before hibernation!
    expect(h.core.hasPendingDeferredFlush()).toBe(true);

    // Simulate alarm firing before hibernation -> persists all 15 attempts to _live_meta
    h.core.flushDeferredObservability();
    expect(h.core.hasPendingDeferredFlush()).toBe(false);

    const row = sql.exec<{ value: string }>(
      `SELECT value FROM _live_meta WHERE key = 'hosted_daily:attempts'`,
    )[0];
    expect(row).toBeDefined();
    expect(JSON.parse(row!.value).count).toBe(15);
  });

  test("ensureShardSynced reuses lightweight release check after 60s TTL without re-exporting or re-pushing the bundle", async () => {
    const h = await createRouterHarness();
    await h.deploy("v1");

    const globalNode = h.hubs.get(`proj:${h.project.id}:hub:global`)!;
    const shardRes1 = await h.query("chat.list", { room: "alpha" }, { shardKey: "tenant-ttl" });
    expect(shardRes1.status).toBe(200);
    const syncedShard = [...h.hubs.values()].find((n) => n.name !== globalNode.name)!;
    expect(globalNode.exportCount).toBe(1);
    expect(syncedShard.syncCount).toBe(1);

    // Advance past SHARD_SYNC_META_TTL_MS (60_000ms) with no new deployment
    h.advanceNow(61_000);
    const shardRes2 = await h.query("chat.list", { room: "alpha" }, { shardKey: "tenant-ttl" });
    expect(shardRes2.status).toBe(200);
    // Must verify lightweight release without re-exporting or re-pushing the full bundle
    expect(globalNode.exportCount).toBe(1);
    expect(syncedShard.syncCount).toBe(1);

    // Deploying v2 updates the release and triggers a fresh sync on next shard call
    await h.deploy("v2");
    h.advanceNow(61_000);
    const shardRes3 = await h.query("chat.list", { room: "alpha" }, { shardKey: "tenant-ttl" });
    expect(shardRes3.status).toBe(200);
    expect(globalNode.exportCount).toBe(2);
    expect(syncedShard.syncCount).toBe(2);
  });
});
