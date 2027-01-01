import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import {
  sha256Hex,
  sha256HexBytes,
  signHmacToken,
  signHs256Jwt,
  verifyJwt,
  verifyWebhookSignature,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
} from "./auth";
import { buildRuntimeContext, getCachedProjectConfig, getProjectConfig, invalidateProjectConfig } from "./config-store";
import {
  estimateSqlRowBytes,
  MAX_DB_QUERY_RESULT_BYTES,
  StandaloneLiveHubCore,
  type LiveSocketHandle,
  type LiveSql,
  type LocalQueueDefinition,
  type StandaloneSocketAttachment,
} from "./hub-core";
import { handleWorkerFetch, resetProjectRateLimits } from "./router";
import { resolveProjectLimits } from "./limits";
import {
  INTERNAL_CONTEXT_HEADER,
  INTERNAL_SUBPROTOCOL_HEADER,
  INTERNAL_USER_HEADER,
  LiveError,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  codeToStatus,
  type LiveEnv,
  type LiveProjectConfig,
  type LiveUser,
  type WorkflowHandler,
} from "./types";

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
          throw new LiveError(
            "payload_too_large",
            `SQL query result exceeded maximum allowed size (${MAX_DB_QUERY_RESULT_BYTES} bytes).`,
            413,
          );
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

class InMemoryWs implements LiveSocketHandle {
  sent: string[] = [];
  private att: StandaloneSocketAttachment | null;
  constructor(att: StandaloneSocketAttachment | null) {
    this.att = att;
  }
  send(data: string): void {
    this.sent.push(data);
  }
  close(): void {}
  getAttachment(): StandaloneSocketAttachment | null {
    return this.att;
  }
  setAttachment(attachment: StandaloneSocketAttachment): void {
    this.att = attachment;
  }
}

interface MockDoInstance {
  name: string;
  core: StandaloneLiveHubCore;
  sockets: InMemoryWs[];
}

function createMockLiveHubNamespace(opts?: {
  fetchImpl?: typeof fetch;
  now?: () => number;
  storageBucket?: R2Bucket;
  queueHandlers?: Map<string, LocalQueueDefinition>;
  workflowHandlers?: Map<string, WorkflowHandler>;
}) {
  const instances = new Map<string, MockDoInstance>();

  const getInstance = (name: string): MockDoInstance => {
    let inst = instances.get(name);
    if (!inst) {
      const sockets: InMemoryWs[] = [];
      const core = new StandaloneLiveHubCore({
        sql: createSqliteBackend(),
        sockets: { list: () => sockets },
        alarm: { set: async () => {}, delete: async () => {} },
        fetchImpl: opts?.fetchImpl,
        now: opts?.now,
        storageBucket: opts?.storageBucket,
        queueHandlers: opts?.queueHandlers,
        workflowHandlers: opts?.workflowHandlers,
      });
      core.initSchema();
      inst = { name, core, sockets };
      instances.set(name, inst);
    }
    return inst;
  };

  const namespace = {
    idFromName(name: string) {
      return { name } as unknown as DurableObjectId;
    },
    get(id: DurableObjectId) {
      const name = (id as unknown as { name: string }).name;
      return {
        fetch: async (request: Request): Promise<Response> => {
          const inst = getInstance(name);
          const url = new URL(request.url);
          if (url.pathname === "/__live/ws") {
            inst.core.applyContextFromRequest(request);
            if (!inst.core.canAcceptConnection()) {
              return Response.json(
                { error: "limit_exceeded", message: "Connection limit reached." },
                { status: 429 },
              );
            }
            const rawUser = request.headers.get(INTERNAL_USER_HEADER);
            const parsedUser = rawUser
              ? (JSON.parse(rawUser) as { user: LiveUser | null; expiresAt: number | null })
              : { user: null, expiresAt: null };
            const ws = new InMemoryWs(inst.core.createAttachment(parsedUser.user, parsedUser.expiresAt));
            inst.sockets.push(ws);
            inst.core.onConnect(ws);

            const headers = new Headers({ "x-mock-do-name": name });
            const subproto = request.headers.get(INTERNAL_SUBPROTOCOL_HEADER);
            if (subproto) headers.set("sec-websocket-protocol", subproto);
            // Return 200 in Bun unit tests (standard Response rejects status 101 outside CF runtime)
            return Response.json(
              {
                upgraded: true,
                doName: name,
                hello: JSON.parse(ws.sent[0]!),
              },
              { status: 200, headers },
            );
          }
          return inst.core.handleRpc(request);
        },
      } as unknown as DurableObjectStub;
    },
  } as unknown as DurableObjectNamespace;

  return { namespace, instances, getInstance };
}

async function makeProjectConfig(overrides?: Partial<LiveProjectConfig>): Promise<{
  config: LiveProjectConfig;
  pubKey: string;
  serverKey: string;
  adminKey: string;
}> {
  const pubKey = "dl_pk_test_111";
  const serverKey = "dl_sec_test_222";
  const adminKey = "dl_adm_test_333";

  const config: LiveProjectConfig = {
    id: overrides?.id ?? "proj_acme",
    slug: overrides?.slug ?? "acme",
    status: overrides?.status ?? "active",
    tier: overrides?.tier ?? "free",
    limits: overrides?.limits ?? resolveProjectLimits(overrides?.tier ?? "free"),
    allowedOrigins: overrides?.allowedOrigins ?? ["https://app.acme.io", "https://*.preview.acme.io"],
    authConfig: overrides?.authConfig ?? {
      mode: "hs256",
      jwksUrl: null,
      issuer: "https://auth.acme.io",
      audience: "acme-live",
      allowAnonymous: false,
    },
    signingSecret: overrides?.signingSecret ?? "acme-signing-secret",
    shardConfig: overrides?.shardConfig ?? { strategy: "manual", shardCount: 1 },
    apiKeys: overrides?.apiKeys ?? [
      { id: "key_pub", role: "publishable", keyHash: await sha256Hex(pubKey) },
      { id: "key_srv", role: "server", keyHash: await sha256Hex(serverKey) },
      { id: "key_adm", role: "admin", keyHash: await sha256Hex(adminKey) },
    ],
    webhookUrl: overrides?.webhookUrl ?? "https://hooks.acme.io/live",
    isAnonymous: overrides?.isAnonymous ?? false,
    expiresAt: overrides?.expiresAt ?? null,
  };
  return { config, pubKey, serverKey, adminKey };
}

afterEach(() => {
  invalidateProjectConfig();
});

describe("Worker entrypoint routing, auth, CORS, cache invalidation, and Server API", () => {
  test("GET /readyz does a real project lookup and fails when it breaks", async () => {
    let answer: () => Response = () => Response.json({ code: "not_found" }, { status: 404 });
    const seen: { url: string; authorization: string | null }[] = [];
    const fetchImpl = (async (input: string | URL | Request, init?: RequestInit) => {
      seen.push({ url: String(input), authorization: new Headers(init?.headers).get("authorization") });
      return answer();
    }) as unknown as typeof fetch;
    const env: LiveEnv = {
      LIVE_HUB: createMockLiveHubNamespace().namespace,
      DURANGO_CONTROL_PLANE_URL: "https://andromedus.dev",
      DURANGO_LIVE_CONTROL_SECRET: "ctrl_secret_xyz",
      LIVE_DOMAIN: "api.andromedus.dev",
    };
    let nowMs = 1_000_000;
    const ready = (e = env) =>
      handleWorkerFetch(new Request("https://api.andromedus.dev/readyz"), e, { fetchImpl, now: () => nowMs });

    // Repeated hits reuse one answer until it expires.
    expect((await ready()).status).toBe(200);
    nowMs += 9_999;
    expect((await ready()).status).toBe(200);
    expect(seen).toEqual([
      { url: "https://andromedus.dev/api/live/internal/projects/api", authorization: "Bearer ctrl_secret_xyz" },
    ]);

    // The two outages from 2026-12-23, a wrong host's generic 404, and a network error.
    for (const broken of [
      () => Response.json({ code: "unconfigured" }, { status: 503 }),
      () => new Response("Forbidden", { status: 403 }),
      () => new Response("<h1>Not found</h1>", { status: 404 }),
      () => Response.json({ ok: true }),
      () => {
        throw new Error("connection refused");
      },
    ]) {
      nowMs += 10_000;
      answer = broken;
      expect((await ready()).status).toBe(503);
    }

    // A burst after expiry sends one lookup. The others get the last answer.
    nowMs += 10_000;
    const before = seen.length;
    const burst = await Promise.all([ready(), ready(), ready()]);
    expect(burst.map((r) => r.status)).toEqual([503, 503, 503]);
    expect(seen.length).toBe(before + 1);

    nowMs += 10_000;
    answer = () => Response.json({ code: "not_found" }, { status: 404 });
    expect((await ready()).status).toBe(200);
    nowMs += 10_000;
    expect((await ready({ ...env, DURANGO_CONTROL_PLANE_URL: undefined })).status).toBe(503);
  });

  test("GET /healthz and POST /v1/internal/cache/invalidate work with control plane auth", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config } = await makeProjectConfig();
    let controlPlaneCalls = 0;

    const mockFetch = (async (input: string | URL | Request) => {
      controlPlaneCalls += 1;
      const url = String(input);
      if (url.endsWith("/api/live/internal/projects/acme")) {
        return Response.json(config);
      }
      return new Response("not found", { status: 404 });
    }) as unknown as typeof fetch;

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_CONTROL_PLANE_URL: "https://durango.sh",
      DURANGO_LIVE_CONTROL_SECRET: "ctrl_secret_xyz",
      LIVE_DOMAIN: "live.durango.sh",
    };

    const health = await handleWorkerFetch(new Request("https://live.durango.sh/healthz"), env);
    expect(health.status).toBe(200);
    expect((await health.json()) as { ok: boolean }).toMatchObject({ ok: true, service: "durango-live" });

    // Unauthorized cache invalidation rejected
    const badInv = await handleWorkerFetch(
      new Request("https://live.durango.sh/v1/internal/cache/invalidate", {
        method: "POST",
        headers: { authorization: "Bearer wrong" },
      }),
      env,
    );
    expect(badInv.status).toBe(401);

    // Load project twice -> cached on second call
    const srvAuth = { authorization: "Bearer dl_sec_test_222" };
    await handleWorkerFetch(new Request("https://live.durango.sh/v1/projects/acme/stats", { headers: srvAuth }), env, {
      fetchImpl: mockFetch,
    });
    await handleWorkerFetch(new Request("https://live.durango.sh/v1/projects/acme/stats", { headers: srvAuth }), env, {
      fetchImpl: mockFetch,
    });
    expect(controlPlaneCalls).toBe(1);

    // Invalidate cache -> next request hits control plane again
    const invRes = await handleWorkerFetch(
      new Request("https://live.durango.sh/v1/internal/cache/invalidate", {
        method: "POST",
        headers: {
          authorization: "Bearer ctrl_secret_xyz",
          "content-type": "application/json",
        },
        body: JSON.stringify({ slug: "acme" }),
      }),
      env,
    );
    expect(invRes.status).toBe(200);
    expect(await invRes.json()).toEqual({ ok: true, invalidated: "acme" });

    await handleWorkerFetch(new Request("https://live.durango.sh/v1/projects/acme/stats", { headers: srvAuth }), env, {
      fetchImpl: mockFetch,
    });
    expect(controlPlaneCalls).toBe(2);
  });

  test("routes WebSockets via path and subdomain, validates Sec-WebSocket-Protocol, CORS, tenant isolation, and sharding", async () => {
    const mockNs = createMockLiveHubNamespace();
    const acme = await makeProjectConfig({
      id: "proj_acme",
      slug: "acme",
      limits: resolveProjectLimits("free", { maxConnectionsPerProject: 2, maxShards: 4 }),
      shardConfig: { strategy: "auto", shardCount: 4 },
    });
    const beta = await makeProjectConfig({
      id: "proj_beta",
      slug: "beta",
      allowedOrigins: ["*"],
      authConfig: { mode: "open", allowAnonymous: true },
      apiKeys: [],
    });

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "live.durango.sh",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([acme.config, beta.config]),
    };

    const nowSec = Math.floor(Date.now() / 1000);
    const jwt = await signHs256Jwt(
      { sub: "user_99", name: "Nadia", iss: "https://auth.acme.io", aud: "acme-live", exp: nowSec + 300 },
      acme.config.signingSecret,
    );

    // Disallowed origin blocked with 403
    const blockedOrigin = await handleWorkerFetch(
      new Request("https://live.durango.sh/v1/projects/acme/ws", {
        headers: {
          upgrade: "websocket",
          origin: "https://evil.com",
          "sec-websocket-protocol": `${WS_SUBPROTOCOL_V1}, ${WS_SUBPROTOCOL_PK_PREFIX}${acme.pubKey}, ${WS_SUBPROTOCOL_AUTH_PREFIX}${jwt}`,
        },
      }),
      env,
    );
    expect(blockedOrigin.status).toBe(403);

    // Missing publishable key rejected with 401
    const noPk = await handleWorkerFetch(
      new Request("https://acme.live.durango.sh/ws?shardKey=room-1", {
        headers: {
          upgrade: "websocket",
          origin: "https://pr-9.preview.acme.io",
          authorization: `Bearer ${jwt}`,
        },
      }),
      env,
    );
    expect(noPk.status).toBe(401);

    // Valid subdomain WS connection using Sec-WebSocket-Protocol echoes durango-live.v1
    const ws1 = await handleWorkerFetch(
      new Request("https://acme.live.durango.sh/ws?shardKey=room-1", {
        headers: {
          upgrade: "websocket",
          origin: "https://pr-9.preview.acme.io",
          "sec-websocket-protocol": `${WS_SUBPROTOCOL_V1}, ${WS_SUBPROTOCOL_PK_PREFIX}${acme.pubKey}, ${WS_SUBPROTOCOL_AUTH_PREFIX}${jwt}`,
        },
      }),
      env,
    );
    expect(ws1.status).toBe(200);
    expect(ws1.headers.get("sec-websocket-protocol")).toBe(WS_SUBPROTOCOL_V1);
    const ws1Body = (await ws1.json()) as { doName: string; hello: { type: string; user: LiveUser; project: string } };
    expect(ws1Body.doName).toMatch(/^proj:proj_acme:hub:shard-[0-3]$/);
    expect(ws1Body.hello.type).toBe("hello");
    expect(ws1Body.hello.project).toBe("acme");
    expect(ws1Body.hello.user.id).toBe("user_99");

    // Native client (no Origin header) using query params connects to exact same shard
    const ws2 = await handleWorkerFetch(
      new Request(
        `https://live.durango.sh/v1/projects/acme/ws?shardKey=room-1&publishableKey=${acme.pubKey}&token=${jwt}`,
        { headers: { upgrade: "websocket" } },
      ),
      env,
    );
    expect(ws2.status).toBe(200);
    const ws2Body = (await ws2.json()) as { doName: string };
    expect(ws2Body.doName).toBe(ws1Body.doName);

    // 3rd connection exceeds maxConnectionsPerProject=2 -> 429
    const ws3 = await handleWorkerFetch(
      new Request(
        `https://live.durango.sh/v1/projects/acme/ws?shardKey=room-1&publishableKey=${acme.pubKey}&token=${jwt}`,
        { headers: { upgrade: "websocket" } },
      ),
      env,
    );
    expect(ws3.status).toBe(429);

    // Tenant isolation: beta project on same hub resolves to completely separate DO
    const betaWs = await handleWorkerFetch(
      new Request("https://beta.live.durango.sh/ws?hub=global", { headers: { upgrade: "websocket" } }),
      env,
    );
    expect(betaWs.status).toBe(200);
    const betaBody = (await betaWs.json()) as { doName: string };
    expect(betaBody.doName).toBe("proj:proj_beta:hub:global");
  });

  test("handles full Server HTTP API surface (publish, invalidate, presence, state, rateLimit, jobs, queues, workflows, stats)", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, pubKey, serverKey } = await makeProjectConfig({
      allowedOrigins: ["https://app.acme.io"],
    });

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "live.durango.sh",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const call = async (path: string, method: "GET" | "POST" | "OPTIONS", body?: unknown, key = serverKey) => {
      const headers = new Headers({ origin: "https://app.acme.io" });
      if (key) headers.set("authorization", `Bearer ${key}`);
      if (body !== undefined) headers.set("content-type", "application/json");
      return handleWorkerFetch(
        new Request(`https://live.durango.sh/v1/projects/acme${path}`, {
          method,
          headers,
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
        env,
      );
    };

    // CORS preflight succeeds
    const preflight = await call("/publish", "OPTIONS", undefined, "");
    expect(preflight.status).toBe(204);
    expect(preflight.headers.get("access-control-allow-origin")).toBe("https://app.acme.io");

    // Publishable key cannot call Server HTTP API
    const forbiddenWithPk = await call("/publish", "POST", { topic: "t1", event: "e1", payload: {} }, pubKey);
    expect(forbiddenWithPk.status).toBe(401);

    // Publish & Invalidate & Presence
    const pub = await call("/publish", "POST", { topic: "chat:1", event: "msg.new", payload: { text: "hi" } });
    expect(pub.status).toBe(200);
    expect(await pub.json()).toEqual({ seq: 1, delivered: 0 });
    expect(pub.headers.get("access-control-allow-origin")).toBe("https://app.acme.io");

    const inv = await call("/invalidate", "POST", { topics: ["chat:1", "chat:2"] });
    expect(inv.status).toBe(200);
    expect((await inv.json()) as { seqs: Record<string, number> }).toMatchObject({
      seqs: { "chat:1": 2, "chat:2": 3 },
    });

    const pres = await call("/presence?topic=chat:1", "GET");
    expect(pres.status).toBe(200);
    expect(await pres.json()).toEqual({ peers: [] });

    // State endpoints (set, get, increment, list, rate-limit, log/append, log/get, delete)
    const setRes = await call("/state/set", "POST", { key: "cfg:theme", value: { dark: true } });
    expect(setRes.status).toBe(200);
    expect(((await setRes.json()) as { entry: { version: number } }).entry.version).toBe(1);

    const getRes = await call("/state/get", "POST", { key: "cfg:theme" });
    expect(((await getRes.json()) as { entry: { value: { dark: boolean } } }).entry.value).toEqual({ dark: true });

    const incRes = await call("/state/increment", "POST", { key: "views:home", delta: 5 });
    expect(((await incRes.json()) as { entry: { value: number } }).entry.value).toBe(5);

    const listRes = await call("/state/list", "POST", { prefix: "cfg:" });
    expect(((await listRes.json()) as { entries: unknown[] }).entries).toHaveLength(1);

    const rl1 = await call("/state/rate-limit", "POST", { key: "ip:1.2.3.4", limit: 2, windowMs: 60_000 });
    const rl2 = await call("/state/rate-limit", "POST", { key: "ip:1.2.3.4", limit: 2, windowMs: 60_000 });
    const rl3 = await call("/state/rate-limit", "POST", { key: "ip:1.2.3.4", limit: 2, windowMs: 60_000 });
    expect(((await rl1.json()) as { allowed: boolean }).allowed).toBe(true);
    expect(((await rl2.json()) as { allowed: boolean }).allowed).toBe(true);
    expect(((await rl3.json()) as { allowed: boolean }).allowed).toBe(false);

    await call("/state/log/append", "POST", { key: "audit", item: { action: "login" }, maxItems: 5 });
    const logRes = await call("/state/log/get", "POST", { key: "audit" });
    expect(((await logRes.json()) as { entries: Array<{ item: { action: string } }> }).entries[0]!.item).toEqual({
      action: "login",
    });

    const delRes = await call("/state/delete", "POST", { key: "cfg:theme" });
    expect(await delRes.json()).toEqual({ deleted: true });

    // Jobs endpoints (schedule, get, list, cancel)
    const schedRes = await call("/jobs/schedule", "POST", {
      id: "job_daily",
      name: "cleanup",
      payload: { dryRun: false },
      delayMs: 60_000,
    });
    expect(schedRes.status).toBe(200);
    expect(((await schedRes.json()) as { job: { id: string } }).job.id).toBe("job_daily");

    const jobGet = await call("/jobs/get", "POST", { id: "job_daily" });
    expect(((await jobGet.json()) as { job: { status: string } }).job.status).toBe("scheduled");

    const jobList = await call("/jobs/list", "POST", { status: "scheduled" });
    expect(((await jobList.json()) as { jobs: unknown[] }).jobs).toHaveLength(1);

    const jobCancel = await call("/jobs/cancel", "POST", { id: "job_daily" });
    expect(await jobCancel.json()).toEqual({ canceled: true });

    // Queues endpoints (send, send-batch, stats, dlq/list, dlq/replay, dlq/replay-all, dlq/purge)
    const qSend = await call("/queues/send", "POST", { queue: "billing", body: { invoice: 1 }, idempotencyKey: "inv-1" });
    expect(qSend.status).toBe(200);
    const qBatch = await call("/queues/send-batch", "POST", {
      queue: "billing",
      items: [{ body: { invoice: 2 } }, { body: { invoice: 1 }, idempotencyKey: "inv-1" }],
    });
    expect(((await qBatch.json()) as { deduplicated: number }).deduplicated).toBe(1);

    const qStats = await call("/queues/stats", "POST", { queue: "billing" });
    expect(((await qStats.json()) as { pending: number }).pending).toBe(2);

    const dlqList = await call("/queues/dlq/list", "POST", { queue: "billing" });
    expect(await dlqList.json()).toEqual({ messages: [] });
    const dlqReplay = await call("/queues/dlq/replay", "POST", { queue: "billing", id: "missing" });
    expect(await dlqReplay.json()).toEqual({ replayed: false });
    const dlqReplayAll = await call("/queues/dlq/replay-all", "POST", { queue: "billing" });
    expect(await dlqReplayAll.json()).toEqual({ replayed: 0 });
    const dlqPurge = await call("/queues/dlq/purge", "POST", { queue: "billing" });
    expect(await dlqPurge.json()).toEqual({ purged: 0 });

    // Workflows endpoints (create, get, pause, resume, event, terminate)
    const wfCreate = await call("/workflows/create", "POST", {
      id: "wf_1",
      name: "onboarding",
      params: { email: "new@acme.io" },
    });
    expect(wfCreate.status).toBe(200);
    expect(((await wfCreate.json()) as { status: string }).status).toBe("queued");

    const wfGet = await call("/workflows/get", "POST", { id: "wf_1" });
    expect(((await wfGet.json()) as { instance: { name: string } }).instance.name).toBe("onboarding");

    const wfPause = await call("/workflows/pause", "POST", { id: "wf_1" });
    expect(((await wfPause.json()) as { status: string }).status).toBe("paused");

    const wfResume = await call("/workflows/resume", "POST", { id: "wf_1" });
    expect(((await wfResume.json()) as { status: string }).status).toBe("queued");

    const wfEvent = await call("/workflows/event", "POST", { id: "wf_1", type: "verified", payload: { ok: true } });
    expect(await wfEvent.json()).toEqual({ accepted: true });

    const wfTerm = await call("/workflows/terminate", "POST", { id: "wf_1" });
    expect(((await wfTerm.json()) as { status: string }).status).toBe("terminated");

    // Stats endpoint
    const statsRes = await call("/stats", "GET");
    expect(statsRes.status).toBe(200);
    const stats = (await statsRes.json()) as { projectId: string; stateEntries: number; limits: { maxShards: number } };
    expect(stats.projectId).toBe("proj_acme");
    expect(stats.stateEntries).toBe(1); // views:home remains after cfg:theme delete
    expect(stats.limits.maxShards).toBe(4);
  });

  test("rejects suspended projects with 403 project_suspended", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, serverKey } = await makeProjectConfig({ status: "suspended" });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const res = await handleWorkerFetch(
      new Request("https://live.durango.sh/v1/projects/acme/stats", {
        headers: { authorization: `Bearer ${serverKey}` },
      }),
      env,
    );
    expect(res.status).toBe(403);
    expect(await res.json()).toMatchObject({ error: "project_suspended" });
  });

  test("maps control-plane LiveEdgeProjectConfig limit field aliases cleanly", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, serverKey } = await makeProjectConfig({ tier: "pro" });
    const wirePayload = {
      ...config,
      limits: {
        maxConnections: 1234,
        monthlyEvents: 5_000_000,
        maxPayloadBytes: 131_072,
        maxTopicsPerSocket: 64,
        replayRingSize: 333,
        maxPendingJobsPerHub: 777,
        maxShards: 16,
      },
    };
    const mockFetch = (async () => Response.json(wirePayload)) as unknown as typeof fetch;
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_CONTROL_PLANE_URL: "https://durango.sh",
      DURANGO_LIVE_CONTROL_SECRET: "secret",
    };

    const res = await handleWorkerFetch(
      new Request("https://live.durango.sh/v1/projects/acme/stats", {
        headers: { authorization: `Bearer ${serverKey}` },
      }),
      env,
      { fetchImpl: mockFetch },
    );
    expect(res.status).toBe(200);
    const body = (await res.json()) as { limits: LiveProjectConfig["limits"] };
    expect(body.limits).toEqual({
      maxConnectionsPerProject: 1234,
      monthlyEvents: 5_000_000,
      maxPayloadBytes: 131_072,
      maxTopicsPerSocket: 64,
      maxRingEventsPerTopic: 333,
      maxPendingJobs: 777,
      maxShards: 16,
      maxStorageBytes: 50 * 1024 * 1024 * 1024,
    });
  });

  test("claim rejects cached sandbox credentials even without a preview header", async () => {
    const mock = createMockLiveHubNamespace();
    const { config, pubKey, serverKey } = await makeProjectConfig({
      id: "proj_transfer", slug: "dev-transfer", isAnonymous: true, allowedOrigins: ["*"],
      authConfig: { mode: "mixed", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
    });
    const env: LiveEnv = { LIVE_HUB: mock.namespace, DURANGO_CONTROL_PLANE_URL: "https://control.invalid" };
    let claimed = false;
    const fetchImpl = (async () => Response.json(claimed
      ? { ...config, isAnonymous: false, signingSecret: crypto.randomUUID(), expiresAt: null, apiKeys: [] }
      : config)) as unknown as typeof fetch;
    const base = "https://api.andromedus.dev/v1/projects/dev-transfer";
    const stats = () => handleWorkerFetch(new Request(base + "/stats", {
      headers: { authorization: "Bearer " + serverKey },
    }), env, { fetchImpl });
    expect((await stats()).status).toBe(200);
    claimed = true;
    expect((await stats()).status).toBe(409);
    claimed = false;
    await getProjectConfig(config.slug, env, { fetchImpl, bypassCache: true });
    const jwt = await signHs256Jwt({ sub: "guest", exp: Math.floor(Date.now()/1000) + 300 }, config.signingSecret);
    claimed = true;
    const res = await handleWorkerFetch(new Request(base + "/ws", {
      headers: { upgrade: "websocket", "sec-websocket-protocol":
        [WS_SUBPROTOCOL_V1, WS_SUBPROTOCOL_PK_PREFIX + pubKey, WS_SUBPROTOCOL_AUTH_PREFIX + jwt].join(", ") },
    }), env, { fetchImpl });
    expect(res.status).toBe(401);
    expect((await res.json() as { message: string }).message).toContain("Preview credentials expired");
  });

  test("hubs reject stale context after suspension and partial disconnect returns 503", async () => {
    const mock = createMockLiveHubNamespace();
    const { config } = await makeProjectConfig({ slug: "held-app", id: "proj_held" });
    const core = mock.getInstance("proj:proj_held:hub:global").core;
    const context = buildRuntimeContext(config, "global");
    core.setRuntimeContext({ ...context, configVersion: 2, status: "suspended" });
    const stale = await core.handleRpc(new Request("https://internal/__live/stats", {
      headers: { [INTERNAL_CONTEXT_HEADER]: JSON.stringify({ ...context, configVersion: 1 }) },
    }));
    expect(stale.status).toBe(403);
    expect(core.getRuntimeContext().status).toBe("suspended");
    const env: LiveEnv = {
      DURANGO_LIVE_CONTROL_SECRET: "cp_test",
      LIVE_HUB: {
        idFromName: (name: string) => name,
        get: (id: string) => ({ fetch: async () => id.endsWith(":global")
          ? Response.json({ ok: true, closedSockets: 1 }) : new Response(null, { status: 500 }) }),
      } as unknown as LiveEnv["LIVE_HUB"],
    };
    const res = await handleWorkerFetch(new Request("https://api.andromedus.dev/v1/internal/projects/disconnect", {
      method: "POST", headers: { "x-control-plane-secret": "cp_test" },
      body: JSON.stringify({ projectId: config.id, maxShards: 2 }),
    }), env);
    expect(res.status).toBe(503);
    expect(await res.json()).toMatchObject({ ok: false, disconnectedHubs: 1, closedSockets: 1 });
  });

  test("enforces anonymous sandbox expiry with 410 project_expired even while config is cached", async () => {
    expect(codeToStatus("project_expired")).toBe(410);

    const mockNs = createMockLiveHubNamespace();
    const baseMs = 1_750_000_000_000;
    let currentMs = baseMs;
    const expiresAt = new Date(baseMs + 10_000).toISOString();

    const { config, pubKey, serverKey } = await makeProjectConfig({
      id: "proj_sandbox",
      slug: "dev-sandbox-abc123",
      allowedOrigins: ["*"],
      authConfig: { mode: "mixed", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
      isAnonymous: true,
      expiresAt,
    });

    let controlPlaneCalls = 0;
    const mockFetch = (async () => {
      controlPlaneCalls += 1;
      return Response.json(config);
    }) as unknown as typeof fetch;

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_CONTROL_PLANE_URL: "https://durango.sh",
      DURANGO_LIVE_CONTROL_SECRET: "secret",
    };

    // Before expiry: HTTP API and WebSocket upgrade succeed
    const beforeStats = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/dev-sandbox-abc123/stats", {
        headers: {
          origin: "http://localhost:3000",
          authorization: `Bearer ${serverKey}`,
        },
      }),
      env,
      { fetchImpl: mockFetch, now: () => currentMs },
    );
    expect(beforeStats.status).toBe(200);
    expect(controlPlaneCalls).toBe(1);

    const beforeWs = await handleWorkerFetch(
      new Request(
        `https://api.andromedus.dev/v1/projects/dev-sandbox-abc123/ws?publishableKey=${pubKey}`,
        { headers: { upgrade: "websocket", origin: "http://localhost:3000" } },
      ),
      env,
      { fetchImpl: mockFetch, now: () => currentMs },
    );
    expect(beforeWs.status).toBe(200);
    expect(controlPlaneCalls).toBe(1); // still served from config cache

    // Advance time past expiresAt while STILL within the 30s config cache TTL
    currentMs = baseMs + 12_000;

    const afterStats = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/dev-sandbox-abc123/stats", {
        headers: {
          origin: "http://localhost:3000",
          authorization: `Bearer ${serverKey}`,
        },
      }),
      env,
      { fetchImpl: mockFetch, now: () => currentMs },
    );
    expect(afterStats.status).toBe(410);
    expect(afterStats.headers.get("access-control-allow-origin")).toBe("http://localhost:3000");
    expect(await afterStats.json()).toMatchObject({ error: "project_expired" });
    expect(controlPlaneCalls).toBe(1); // enforced directly from cached expiresAt!

    const afterWs = await handleWorkerFetch(
      new Request(
        `https://api.andromedus.dev/v1/projects/dev-sandbox-abc123/ws?publishableKey=${pubKey}`,
        { headers: { upgrade: "websocket", origin: "http://localhost:3000" } },
      ),
      env,
      { fetchImpl: mockFetch, now: () => currentMs },
    );
    expect(afterWs.status).toBe(410);
    expect(await afterWs.json()).toMatchObject({ error: "project_expired" });
  });

  test("supports optimistic concurrency (expectedVersion) via POST /state/set HTTP API", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, serverKey } = await makeProjectConfig({
      allowedOrigins: ["https://app.acme.io"],
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "live.durango.sh",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const callState = (path: string, body: unknown) =>
      handleWorkerFetch(
        new Request(`https://live.durango.sh/v1/projects/acme${path}`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${serverKey}`,
            "content-type": "application/json",
          },
          body: JSON.stringify(body),
        }),
        env,
      );

    // Create with expectedVersion: 0 -> 200, version 1
    const createRes = await callState("/state/set", {
      key: "cas:doc",
      value: { rev: "a" },
      expectedVersion: 0,
    });
    expect(createRes.status).toBe(200);
    expect(((await createRes.json()) as { entry: { version: number; value: { rev: string } } }).entry).toMatchObject({
      version: 1,
      value: { rev: "a" },
    });

    // Duplicate create with expectedVersion: 0 -> 409 conflict
    const dupCreate = await callState("/state/set", {
      key: "cas:doc",
      value: { rev: "dup" },
      expectedVersion: 0,
    });
    expect(dupCreate.status).toBe(409);
    expect(await dupCreate.json()).toMatchObject({ error: "conflict" });

    // Matching expectedVersion: 1 -> 200, version 2
    const updateRes = await callState("/state/set", {
      key: "cas:doc",
      value: { rev: "b" },
      expectedVersion: 1,
    });
    expect(updateRes.status).toBe(200);
    expect(((await updateRes.json()) as { entry: { version: number } }).entry.version).toBe(2);

    // Stale expectedVersion: 1 -> 409 conflict, stored value unchanged
    const staleRes = await callState("/state/set", {
      key: "cas:doc",
      value: { rev: "stale" },
      expectedVersion: 1,
    });
    expect(staleRes.status).toBe(409);
    expect(await staleRes.json()).toMatchObject({ error: "conflict" });

    const getRes = await callState("/state/get", { key: "cas:doc" });
    expect(((await getRes.json()) as { entry: { version: number; value: { rev: string } } }).entry).toMatchObject({
      version: 2,
      value: { rev: "b" },
    });

    // Invalid expectedVersion (-1, 1.5) -> 400 invalid
    for (const badVersion of [-1, 1.5]) {
      const badRes = await callState("/state/set", {
        key: "cas:doc",
        value: { rev: "bad" },
        expectedVersion: badVersion,
      });
      expect(badRes.status).toBe(400);
      expect(await badRes.json()).toMatchObject({ error: "invalid" });
    }
  });

  test("accepts both X-Andromedus-* and legacy X-Durango-* auth headers on WS and HTTP APIs", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, pubKey, serverKey } = await makeProjectConfig({
      allowedOrigins: ["*"],
      authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    // WS with new x-andromedus-publishable-key
    const wsNew = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/acme/ws", {
        headers: {
          upgrade: "websocket",
          "x-andromedus-publishable-key": pubKey,
        },
      }),
      env,
    );
    expect(wsNew.status).toBe(200);

    // WS with legacy x-durango-publishable-key
    const wsLegacy = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/acme/ws", {
        headers: {
          upgrade: "websocket",
          "x-durango-publishable-key": pubKey,
        },
      }),
      env,
    );
    expect(wsLegacy.status).toBe(200);

    // Server HTTP API with new x-andromedus-key
    const httpNew = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/acme/stats", {
        headers: { "x-andromedus-key": serverKey },
      }),
      env,
    );
    expect(httpNew.status).toBe(200);

    // Server HTTP API with legacy x-durango-live-key
    const httpLegacy = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/acme/stats", {
        headers: { "x-durango-live-key": serverKey },
      }),
      env,
    );
    expect(httpLegacy.status).toBe(200);

    // Server HTTP API with Authorization: Bearer still works
    const httpBearer = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/acme/stats", {
        headers: { authorization: `Bearer ${serverKey}` },
      }),
      env,
    );
    expect(httpBearer.status).toBe(200);
  });

  test("handles Phase 2 Schema apply/migrate/get, Manifest round-trip, and Edge SQL db/query + db/mutate with __fn:table invalidation broadcasts", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, pubKey, serverKey } = await makeProjectConfig({
      allowedOrigins: ["https://app.acme.io"],
      authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
    });

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const call = async (path: string, method: "GET" | "POST", body?: unknown, key = serverKey) => {
      const headers = new Headers({ origin: "https://app.acme.io" });
      if (key) headers.set("authorization", `Bearer ${key}`);
      if (body !== undefined) headers.set("content-type", "application/json");
      return handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/acme${path}`, {
          method,
          headers,
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
        env,
      );
    };

    // Auth guard: publishable key cannot call schema/manifest/db endpoints
    for (const [path, method, body] of [
      ["/schema", "GET", undefined],
      ["/schema/apply", "POST", { snapshot: { version: 1, tables: [] } }],
      ["/manifest", "GET", undefined],
      ["/manifest", "POST", { manifest: {} }],
      ["/db/query", "POST", { sql: "SELECT 1" }],
      ["/db/mutate", "POST", { statements: [{ sql: "SELECT 1" }] }],
    ] as const) {
      const res = await call(path, method, body, pubKey);
      expect(res.status).toBe(401);
    }

    // 1. Initial GET /schema and GET /manifest before anything is stored
    const initialSchema = await call("/schema", "GET");
    expect(initialSchema.status).toBe(200);
    expect(await initialSchema.json()).toEqual({
      version: 0,
      snapshot: null,
      updatedAt: null,
      tables: [],
    });

    const initialManifest = await call("/manifest", "GET");
    expect(initialManifest.status).toBe(200);
    expect(await initialManifest.json()).toEqual({
      version: null,
      updatedAt: null,
      manifest: null,
    });

    // 2. Reject reserved/internal table names on POST /schema/apply
    const badSchemaRes = await call("/schema/apply", "POST", {
      snapshot: {
        version: 1,
        tables: [
          {
            name: "_live_hacked",
            columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
            indexes: [],
          },
        ],
      },
    });
    expect(badSchemaRes.status).toBe(400);
    expect(await badSchemaRes.json()).toMatchObject({ error: "invalid" });

    // 3. POST /schema/apply v1 creating todos table & index
    const applyV1 = await call("/schema/apply", "POST", {
      snapshot: {
        version: 1,
        tables: [
          {
            name: "todos",
            columns: [
              { name: "title", sqlType: "TEXT", optional: false, nullable: false },
              { name: "done", sqlType: "BOOLEAN", optional: false, nullable: false },
            ],
            indexes: [{ name: "by_done", fields: ["done"] }],
          },
        ],
      },
    });
    expect(applyV1.status).toBe(200);
    const v1Body = (await applyV1.json()) as {
      version: number;
      appliedStatements: string[];
      warnings: string[];
      destructiveChanges: string[];
      tables: string[];
    };
    expect(v1Body.version).toBe(1);
    expect(v1Body.tables).toEqual(["todos"]);
    expect(v1Body.appliedStatements).toHaveLength(2); // CREATE TABLE + CREATE INDEX
    expect(v1Body.warnings).toEqual([]);
    expect(v1Body.destructiveChanges).toEqual([]);

    // 4. Connect a WebSocket client and subscribe to __fn:table:todos and __fn:table:summary
    const wsRes = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/acme/ws?publishableKey=${pubKey}`, {
        headers: { upgrade: "websocket", origin: "https://app.acme.io" },
      }),
      env,
    );
    expect(wsRes.status).toBe(200);
    const globalInst = mockNs.getInstance("proj:proj_acme:hub:global");
    const ws = globalInst.sockets[0]!;
    ws.sent = [];
    await globalInst.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "__fn:table:todos" }));
    await globalInst.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "__fn:table:summary" }));
    expect(ws.sent.map((m) => JSON.parse(m))).toMatchObject([
      { type: "subscribed", topic: "__fn:table:todos" },
      { type: "subscribed", topic: "__fn:table:summary" },
    ]);
    ws.sent = [];

    // 5. POST /db/mutate inserts rows, returns RETURNING rows, and broadcasts __fn:table:<table> invalidations
    const mutRes = await call("/db/mutate", "POST", {
      statements: [
        {
          sql: `INSERT INTO todos (_id, _creationTime, title, done) VALUES (?, ?, ?, ?) RETURNING _id, title, done`,
          params: ["todo_1", 1750000000000, "Build Phase 2", false],
        },
        {
          sql: `INSERT INTO todos (_id, _creationTime, title, done) VALUES (?, ?, ?, ?)`,
          params: ["todo_2", 1750000001000, "Write tests", true],
        },
      ],
      invalidateTables: ["summary"],
    });
    expect(mutRes.status).toBe(200);
    const mutBody = (await mutRes.json()) as {
      results: Array<{ rows: Array<Record<string, unknown>>; tables: string[] }>;
      invalidatedTables: string[];
    };
    expect(mutBody.invalidatedTables).toEqual(["todos", "summary"]);
    expect(mutBody.results).toHaveLength(2);
    expect(mutBody.results[0]!.rows).toEqual([{ _id: "todo_1", title: "Build Phase 2", done: 0 }]);

    // Verify WebSocket client received invalidate events for both __fn:table:todos and __fn:table:summary
    const pushedEvents = ws.sent.map((raw) => JSON.parse(raw) as Record<string, unknown>);
    expect(pushedEvents).toHaveLength(2);
    expect(pushedEvents[0]).toMatchObject({
      type: "event",
      topic: "__fn:table:todos",
      kind: "invalidate",
      event: "invalidate",
    });
    expect(pushedEvents[1]).toMatchObject({
      type: "event",
      topic: "__fn:table:summary",
      kind: "invalidate",
      event: "invalidate",
    });

    // 6. Forward-migrate schema with a new required column (safe default) and optional column
    const applyV2 = await call("/schema/apply", "POST", {
      snapshot: {
        version: 2,
        tables: [
          {
            name: "todos",
            columns: [
              { name: "title", sqlType: "TEXT", optional: false, nullable: false },
              { name: "done", sqlType: "BOOLEAN", optional: false, nullable: false },
              { name: "priority", sqlType: "INTEGER", optional: false, nullable: false },
              { name: "notes", sqlType: "TEXT", optional: true, nullable: false },
            ],
            indexes: [
              { name: "by_done", fields: ["done"] },
              { name: "by_priority", fields: ["priority"] },
            ],
          },
        ],
      },
    });
    expect(applyV2.status).toBe(200);
    const v2Body = (await applyV2.json()) as {
      version: number;
      appliedStatements: string[];
      warnings: string[];
      destructiveChanges: string[];
      tables: string[];
    };
    expect(v2Body.version).toBe(2);
    expect(v2Body.appliedStatements).toHaveLength(3); // 2 ALTER TABLE + 1 CREATE INDEX
    expect(v2Body.warnings).toHaveLength(1);
    expect(v2Body.destructiveChanges).toEqual([]);

    // 7. GET /schema returns version, snapshot, updatedAt, and accurate row counts
    const schemaAfter = await call("/schema", "GET");
    expect(schemaAfter.status).toBe(200);
    const schemaBody = (await schemaAfter.json()) as {
      version: number;
      snapshot: { version: number; tables: unknown[] };
      updatedAt: number;
      tables: Array<{ name: string; rowCount: number; columns: number; indexes: number }>;
    };
    expect(schemaBody.version).toBe(2);
    expect(schemaBody.snapshot.version).toBe(2);
    expect(typeof schemaBody.updatedAt).toBe("number");
    expect(schemaBody.tables).toEqual([{ name: "todos", rowCount: 2, columns: 4, indexes: 2 }]);

    // 8. POST /db/query reads migrated rows cleanly (including CTE WITH ... SELECT)
    const queryRes = await call("/db/query", "POST", {
      sql: `WITH open_todos AS (SELECT _id, title, priority FROM todos WHERE done = ?)
            SELECT * FROM open_todos ORDER BY _id ASC`,
      params: [false],
    });
    expect(queryRes.status).toBe(200);
    expect(await queryRes.json()).toEqual({
      rows: [{ _id: "todo_1", title: "Build Phase 2", priority: 0 }],
      tables: ["todos"],
    });

    // 9. Reject unsafe SQL across /db/query and /db/mutate
    const dropRes = await call("/db/mutate", "POST", {
      statements: [{ sql: "DROP TABLE todos" }],
    });
    expect(dropRes.status).toBe(400);
    expect(await dropRes.json()).toMatchObject({ error: "invalid" });

    const internalReadRes = await call("/db/query", "POST", {
      sql: "SELECT * FROM _live_kv",
    });
    expect(internalReadRes.status).toBe(403);
    expect(await internalReadRes.json()).toMatchObject({ error: "forbidden" });

    const writeInReadRes = await call("/db/query", "POST", {
      sql: "DELETE FROM todos WHERE _id = ?",
      params: ["todo_1"],
    });
    expect(writeInReadRes.status).toBe(400);
    expect(await writeInReadRes.json()).toMatchObject({ error: "invalid" });

    const multiStmtRes = await call("/db/query", "POST", {
      sql: "SELECT * FROM todos; SELECT * FROM todos",
    });
    expect(multiStmtRes.status).toBe(400);
    expect(await multiStmtRes.json()).toMatchObject({ error: "invalid" });

    // 10. POST /manifest and GET /manifest round-trip + payload size enforcement
    const manifestPayload = {
      functions: {
        "todos/list": { type: "query", tables: ["todos"] },
        "todos/create": { type: "mutation", tables: ["todos"] },
      },
      schemaVersion: 2,
    };
    const setManifestRes = await call("/manifest", "POST", {
      version: "2026.12.09-1",
      manifest: manifestPayload,
    });
    expect(setManifestRes.status).toBe(200);
    const setManifestBody = (await setManifestRes.json()) as {
      version: string;
      updatedAt: number;
      manifest: typeof manifestPayload;
    };
    expect(setManifestBody.version).toBe("2026.12.09-1");
    expect(typeof setManifestBody.updatedAt).toBe("number");
    expect(setManifestBody.manifest).toEqual(manifestPayload);

    const getManifestRes = await call("/manifest", "GET");
    expect(getManifestRes.status).toBe(200);
    expect(await getManifestRes.json()).toEqual(setManifestBody);

    // Oversized manifest rejected with 413 payload_too_large
    const hugeManifestRes = await call("/manifest", "POST", {
      manifest: { blob: "x".repeat(config.limits.maxPayloadBytes + 1024) },
    });
    expect(hugeManifestRes.status).toBe(413);
    expect(await hugeManifestRes.json()).toMatchObject({ error: "payload_too_large" });
  });

  test("handles Phase 3 fine-grained reactivity, CDC ingest with idempotency dedup, filter boundary moves, and /cdc/status", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, pubKey, serverKey } = await makeProjectConfig({
      allowedOrigins: ["https://app.acme.io"],
      authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
    });

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const call = async (path: string, method: "GET" | "POST", body?: unknown, key = serverKey) => {
      const headers = new Headers({ origin: "https://app.acme.io" });
      if (key) headers.set("authorization", `Bearer ${key}`);
      if (body !== undefined) headers.set("content-type", "application/json");
      return handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/acme${path}`, {
          method,
          headers,
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
        env,
      );
    };

    // Auth guard: publishable key cannot call CDC or reactivity endpoints
    for (const [path, method, body] of [
      ["/cdc/status", "GET", undefined],
      ["/reactivity/stats", "GET", undefined],
      ["/cdc/ingest", "POST", { changes: [] }],
      ["/reactivity/subscribe", "POST", { dependencies: [{ kind: "raw", tables: ["tasks"] }] }],
      ["/reactivity/unsubscribe", "POST", { subscriptionId: "s_0000000000000000" }],
    ] as const) {
      const res = await call(path, method, body, pubKey);
      expect(res.status).toBe(401);
    }

    // 1. Register two fine-grained subscriptions: Room A and Room B (row_list)
    const regARes = await call("/reactivity/subscribe", "POST", {
      functionName: "tasks/byRoom",
      argsHash: "room-a",
      mode: "row_list",
      dependencies: [
        {
          kind: "scan",
          table: "tasks",
          clauses: [{ op: "eq", field: "roomId", value: "room-a" }],
        },
      ],
    });
    expect(regARes.status).toBe(200);
    const subA = (await regARes.json()) as {
      subscriptionId: string;
      subscriptionTopic: string;
      mode: string;
      tables: string[];
    };
    expect(subA.subscriptionId).toMatch(/^s_[0-9a-f]{16}$/);
    expect(subA.subscriptionTopic).toBe(`__fn:sub:${subA.subscriptionId}`);
    expect(subA.mode).toBe("row_list");
    expect(subA.tables).toEqual(["tasks"]);

    const regBRes = await call("/reactivity/subscribe", "POST", {
      functionName: "tasks/byRoom",
      argsHash: "room-b",
      mode: "row_list",
      dependencies: [
        {
          kind: "scan",
          table: "tasks",
          clauses: [{ op: "eq", field: "roomId", value: "room-b" }],
        },
      ],
    });
    expect(regBRes.status).toBe(200);
    const subB = (await regBRes.json()) as {
      subscriptionId: string;
      subscriptionTopic: string;
      mode: string;
      tables: string[];
    };
    expect(subB.subscriptionId).not.toBe(subA.subscriptionId);

    // 2. Connect two WebSockets subscribed to Room A's and Room B's __fn:sub:... topics
    for (let i = 0; i < 2; i++) {
      const wsRes = await handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/acme/ws?publishableKey=${pubKey}`, {
          headers: { upgrade: "websocket", origin: "https://app.acme.io" },
        }),
        env,
      );
      expect(wsRes.status).toBe(200);
    }

    const globalInst = mockNs.getInstance("proj:proj_acme:hub:global");
    const wsA = globalInst.sockets[0]!;
    const wsB = globalInst.sockets[1]!;
    wsA.sent = [];
    wsB.sent = [];

    await globalInst.core.onMessage(wsA, JSON.stringify({ type: "subscribe", topic: subA.subscriptionTopic }));
    await globalInst.core.onMessage(wsB, JSON.stringify({ type: "subscribe", topic: subB.subscriptionTopic }));
    expect(JSON.parse(wsA.sent[0]!)).toMatchObject({ type: "subscribed", topic: subA.subscriptionTopic });
    expect(JSON.parse(wsB.sent[0]!)).toMatchObject({ type: "subscribed", topic: subB.subscriptionTopic });
    wsA.sent = [];
    wsB.sent = [];

    // 3. POST /cdc/ingest with a Postgres WAL change for room-a
    const ingest1Res = await call("/cdc/ingest", "POST", {
      source: "pg_wal",
      cursor: "0/100",
      idempotencyKey: "pg_wal:0/100",
      changes: [
        {
          table: "tasks",
          op: "insert",
          id: "task_1",
          before: null,
          after: { _id: "task_1", roomId: "room-a", title: "Realtime CDC" },
        },
      ],
    });
    expect(ingest1Res.status).toBe(200);
    const ingest1 = (await ingest1Res.json()) as {
      accepted: number;
      deduplicated: boolean;
      commitSeq: number;
      matchedSubscriptions: number;
      deltaCount: number;
      invalidationCount: number;
    };
    expect(ingest1).toEqual({
      accepted: 1,
      deduplicated: false,
      commitSeq: 1,
      matchedSubscriptions: 1,
      deltaCount: 1,
      invalidationCount: 0,
    });

    // Room A receives direct "row.diff" upsert; Room B receives ZERO messages!
    expect(wsA.sent).toHaveLength(1);
    expect(wsB.sent).toHaveLength(0);
    expect(JSON.parse(wsA.sent[0]!)).toMatchObject({
      type: "event",
      topic: subA.subscriptionTopic,
      kind: "delta",
      event: "row.diff",
      payload: {
        subscriptionId: subA.subscriptionId,
        mode: "row_list",
        commitSeq: 1,
        ops: [
          {
            op: "upsert",
            table: "tasks",
            id: "task_1",
            doc: { _id: "task_1", roomId: "room-a", title: "Realtime CDC" },
          },
        ],
      },
    });
    wsA.sent = [];

    // 4. Replay exact same idempotencyKey -> deduplicated: true, ZERO duplicate WS messages
    const replayRes = await call("/cdc/ingest", "POST", {
      source: "pg_wal",
      cursor: "0/100",
      idempotencyKey: "pg_wal:0/100",
      changes: [
        {
          table: "tasks",
          op: "insert",
          id: "task_1",
          before: null,
          after: { _id: "task_1", roomId: "room-a", title: "Realtime CDC" },
        },
      ],
    });
    expect(replayRes.status).toBe(200);
    expect(await replayRes.json()).toEqual({
      accepted: 0,
      deduplicated: true,
      commitSeq: 1,
      matchedSubscriptions: 0,
      deltaCount: 0,
      invalidationCount: 0,
    });
    expect(wsA.sent).toHaveLength(0);
    expect(wsB.sent).toHaveLength(0);

    // 5. Move task_1 from room-a to room-b -> Room A gets remove, Room B gets upsert
    const moveRes = await call("/cdc/ingest", "POST", {
      source: "pg_wal",
      cursor: "0/200",
      idempotencyKey: "pg_wal:0/200",
      changes: [
        {
          table: "tasks",
          op: "update",
          id: "task_1",
          before: { _id: "task_1", roomId: "room-a", title: "Realtime CDC" },
          after: { _id: "task_1", roomId: "room-b", title: "Moved to B" },
        },
      ],
    });
    expect(moveRes.status).toBe(200);
    expect(await moveRes.json()).toEqual({
      accepted: 1,
      deduplicated: false,
      commitSeq: 2,
      matchedSubscriptions: 2,
      deltaCount: 2,
      invalidationCount: 0,
    });

    expect(wsA.sent).toHaveLength(1);
    expect(wsB.sent).toHaveLength(1);
    expect(JSON.parse(wsA.sent[0]!)).toMatchObject({
      type: "event",
      topic: subA.subscriptionTopic,
      kind: "delta",
      event: "row.diff",
      payload: {
        subscriptionId: subA.subscriptionId,
        mode: "row_list",
        commitSeq: 2,
        ops: [{ op: "remove", table: "tasks", id: "task_1" }],
      },
    });
    expect(JSON.parse(wsB.sent[0]!)).toMatchObject({
      type: "event",
      topic: subB.subscriptionTopic,
      kind: "delta",
      event: "row.diff",
      payload: {
        subscriptionId: subB.subscriptionId,
        mode: "row_list",
        commitSeq: 2,
        ops: [
          {
            op: "upsert",
            table: "tasks",
            id: "task_1",
            doc: { _id: "task_1", roomId: "room-b", title: "Moved to B" },
          },
        ],
      },
    });

    // 6. GET /cdc/status & GET /reactivity/stats telemetry
    const statusRes = await call("/cdc/status", "GET");
    expect(statusRes.status).toBe(200);
    const status = (await statusRes.json()) as {
      latestSeq: number;
      cursors: Array<{ source: string; cursor: string | null; lastIdempotencyKey: string | null; lastSeq: number }>;
      reactivity: {
        activeSubscriptions: number;
        totalChangesProcessed: number;
        totalDeltasPushed: number;
        totalInvalidationsPushed: number;
        totalSkippedNonMatching: number;
      };
    };
    expect(status.latestSeq).toBe(2);
    expect(status.cursors).toMatchObject([
      {
        source: "pg_wal",
        cursor: "0/200",
        lastIdempotencyKey: "pg_wal:0/200",
        lastSeq: 2,
      },
    ]);
    expect(status.reactivity).toEqual({
      activeSubscriptions: 2,
      totalChangesProcessed: 2,
      totalDeltasPushed: 3,
      totalInvalidationsPushed: 0,
      totalSkippedNonMatching: 1,
    });
    expect(status.reactivity.totalSkippedNonMatching).toBeGreaterThan(0);

    const statsRes = await call("/reactivity/stats", "GET");
    expect(statsRes.status).toBe(200);
    expect(await statsRes.json()).toEqual(status.reactivity);

    // 7. Unsubscribe removes subscription
    const unsubRes = await call("/reactivity/unsubscribe", "POST", {
      subscriptionId: subB.subscriptionId,
    });
    expect(unsubRes.status).toBe(200);
    expect(await unsubRes.json()).toEqual({ removed: true, subscriptionId: subB.subscriptionId });

    const statsAfterUnsub = await call("/reactivity/stats", "GET");
    expect(((await statsAfterUnsub.json()) as { activeSubscriptions: number }).activeSubscriptions).toBe(1);
  });

  test("persists _live_reactive_subs across DO hibernation and emits atomic _live_change_log row.diff deltas from /db/mutate", async () => {
    const sharedSql = createSqliteBackend();
    const socketsA: InMemoryWs[] = [];

    // First DO lifecycle: init schema, apply tasks table, register Room A & Room B subscriptions
    const core1 = new StandaloneLiveHubCore({
      sql: sharedSql,
      sockets: { list: () => socketsA },
      alarm: { set: async () => {}, delete: async () => {} },
    });
    core1.initSchema();
    core1.applySchema({
      version: 1,
      tables: [
        {
          name: "tasks",
          columns: [
            { name: "roomId", sqlType: "TEXT", optional: false, nullable: false },
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [{ name: "by_room", fields: ["roomId"] }],
        },
      ],
    });

    const subA = core1.registerReactiveSubscription({
      functionName: "tasks/byRoom",
      argsHash: "room-a",
      mode: "row_list",
      dependencies: [
        {
          kind: "scan",
          table: "tasks",
          clauses: [{ op: "eq", field: "roomId", value: "room-a" }],
        },
      ],
    });
    const subB = core1.registerReactiveSubscription({
      functionName: "tasks/byRoom",
      argsHash: "room-b",
      mode: "row_list",
      dependencies: [
        {
          kind: "scan",
          table: "tasks",
          clauses: [{ op: "eq", field: "roomId", value: "room-b" }],
        },
      ],
    });

    // Simulate Durable Object hibernation & cold restart over the SAME SQLite database
    const socketsAfterWake: InMemoryWs[] = [];
    const core2 = new StandaloneLiveHubCore({
      sql: sharedSql,
      sockets: { list: () => socketsAfterWake },
      alarm: { set: async () => {}, delete: async () => {} },
    });
    core2.initSchema();

    const wsA = new InMemoryWs(core2.createAttachment(null, null));
    const wsB = new InMemoryWs(core2.createAttachment(null, null));
    socketsAfterWake.push(wsA, wsB);
    await core2.onMessage(wsA, JSON.stringify({ type: "subscribe", topic: subA.subscriptionTopic }));
    await core2.onMessage(wsB, JSON.stringify({ type: "subscribe", topic: subB.subscriptionTopic }));
    wsA.sent = [];
    wsB.sent = [];

    // 1. Atomic edge SQL INSERT -> auto-captured into _live_change_log & pushed to Room A only
    const insertRes = core2.dbMutate([
      {
        sql: `INSERT INTO tasks (_id, _creationTime, roomId, title) VALUES (?, ?, ?, ?)`,
        params: ["t1", 1750000000000, "room-a", "Edge atomic insert"],
      },
    ]);
    expect(insertRes.commitSeq).toBe(1);
    expect(insertRes.deltaCount).toBe(1);
    expect(wsA.sent).toHaveLength(1);
    expect(wsB.sent).toHaveLength(0);
    expect(JSON.parse(wsA.sent[0]!)).toMatchObject({
      type: "event",
      topic: subA.subscriptionTopic,
      event: "row.diff",
      payload: {
        commitSeq: 1,
        ops: [
          {
            op: "upsert",
            table: "tasks",
            id: "t1",
            doc: { _id: "t1", _creationTime: 1750000000000, roomId: "room-a", title: "Edge atomic insert" },
          },
        ],
      },
    });
    wsA.sent = [];

    // 2. Atomic edge SQL UPDATE moving row from room-a -> room-b
    const updateRes = core2.dbMutate([
      {
        sql: `UPDATE tasks SET roomId = ?, title = ? WHERE _id = ?`,
        params: ["room-b", "Moved via SQL", "t1"],
      },
    ]);
    expect(updateRes.commitSeq).toBe(2);
    expect(updateRes.deltaCount).toBe(2);
    expect(wsA.sent).toHaveLength(1);
    expect(wsB.sent).toHaveLength(1);
    expect(JSON.parse(wsA.sent[0]!)).toMatchObject({
      event: "row.diff",
      payload: { ops: [{ op: "remove", table: "tasks", id: "t1" }] },
    });
    expect(JSON.parse(wsB.sent[0]!)).toMatchObject({
      event: "row.diff",
      payload: {
        ops: [
          {
            op: "upsert",
            table: "tasks",
            id: "t1",
            doc: { _id: "t1", _creationTime: 1750000000000, roomId: "room-b", title: "Moved via SQL" },
          },
        ],
      },
    });
    wsA.sent = [];
    wsB.sent = [];

    // 3. Atomic edge SQL DELETE from room-b -> Room B gets remove, Room A gets nothing
    const deleteRes = core2.dbMutate([
      {
        sql: `DELETE FROM tasks WHERE _id = ?`,
        params: ["t1"],
      },
    ]);
    expect(deleteRes.commitSeq).toBe(3);
    expect(deleteRes.deltaCount).toBe(1);
    expect(wsA.sent).toHaveLength(0);
    expect(wsB.sent).toHaveLength(1);
    expect(JSON.parse(wsB.sent[0]!)).toMatchObject({
      event: "row.diff",
      payload: { ops: [{ op: "remove", table: "tasks", id: "t1" }] },
    });

    // Verify CDC status reflects the 3 atomic change log entries & hydrated subscriptions
    const status = core2.getCdcStatus();
    expect(status.latestSeq).toBe(3);
    expect(status.reactivity.activeSubscriptions).toBe(2);
    expect(status.reactivity.totalDeltasPushed).toBe(4);
    expect(status.reactivity.totalSkippedNonMatching).toBe(2);
  });
});

describe("Phase 4: Schema fencing/history, Snapshots, Full-Text & Vector Search, File Storage, and External Workflow Bridge", () => {
  test("enforces schema compatibility checks, expectedVersion 409 fencing, allowBreaking override, and /schema/history", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, serverKey } = await makeProjectConfig({
      allowedOrigins: ["*"],
      authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const call = (path: string, method: "GET" | "POST", body?: unknown) =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/acme${path}`, {
          method,
          headers: {
            authorization: `Bearer ${serverKey}`,
            ...(body !== undefined ? { "content-type": "application/json" } : {}),
          },
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
        env,
      );

    // v1: initial schema (safe)
    const v1Res = await call("/schema/apply", "POST", {
      expectedVersion: 0,
      snapshot: {
        version: 1,
        tables: [
          {
            name: "posts",
            columns: [
              { name: "title", sqlType: "TEXT", optional: false, nullable: false },
              { name: "subtitle", sqlType: "TEXT", optional: true, nullable: false },
              { name: "embedding", sqlType: "JSON", optional: true, nullable: true },
            ],
            indexes: [{ name: "by_title", fields: ["title"] }],
            vectorIndexes: [{ name: "vec_emb", vectorField: "embedding", dimensions: 3 }],
          },
        ],
      },
    });
    expect(v1Res.status).toBe(200);
    const v1Body = (await v1Res.json()) as { version: number; compatibility: { level: string; safe: boolean } };
    expect(v1Body.version).toBe(1);
    expect(v1Body.compatibility.level).toBe("safe");
    expect(v1Body.compatibility.safe).toBe(true);

    // Stale expectedVersion: 0 when current is 1 -> 409 conflict
    const staleRes = await call("/schema/apply", "POST", {
      expectedVersion: 0,
      snapshot: {
        version: 2,
        tables: [
          {
            name: "posts",
            columns: [
              { name: "title", sqlType: "TEXT", optional: false, nullable: false },
              { name: "subtitle", sqlType: "TEXT", optional: true, nullable: false },
              { name: "embedding", sqlType: "JSON", optional: true, nullable: true },
            ],
            indexes: [{ name: "by_title", fields: ["title"] }],
            vectorIndexes: [{ name: "vec_emb", vectorField: "embedding", dimensions: 3 }],
          },
        ],
      },
    });
    expect(staleRes.status).toBe(409);
    expect(await staleRes.json()).toMatchObject({ error: "conflict", currentVersion: 1, expectedVersion: 0 });

    // v2: add required column with matching expectedVersion: 1 -> requires_backfill (allowed)
    const v2Res = await call("/schema/apply", "POST", {
      expectedVersion: 1,
      snapshot: {
        version: 2,
        tables: [
          {
            name: "posts",
            columns: [
              { name: "title", sqlType: "TEXT", optional: false, nullable: false },
              { name: "subtitle", sqlType: "TEXT", optional: true, nullable: false },
              { name: "embedding", sqlType: "JSON", optional: true, nullable: true },
              { name: "views", sqlType: "INTEGER", optional: false, nullable: false },
            ],
            indexes: [{ name: "by_title", fields: ["title"] }],
            vectorIndexes: [{ name: "vec_emb", vectorField: "embedding", dimensions: 3 }],
          },
        ],
      },
    });
    expect(v2Res.status).toBe(200);
    const v2Body = (await v2Res.json()) as {
      version: number;
      compatibility: { level: string; safe: boolean; requiresBackfill: boolean };
    };
    expect(v2Body.version).toBe(2);
    expect(v2Body.compatibility.level).toBe("requires_backfill");
    expect(v2Body.compatibility.safe).toBe(true);
    expect(v2Body.compatibility.requiresBackfill).toBe(true);

    // Breaking change (drop subtitle + change vector dimensions) blocked without allowBreaking
    const breakingSnapshot = {
      version: 3,
      tables: [
        {
          name: "posts",
          columns: [
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
            { name: "embedding", sqlType: "JSON", optional: true, nullable: true },
            { name: "views", sqlType: "INTEGER", optional: false, nullable: false },
          ],
          indexes: [{ name: "by_title", fields: ["title"] }],
          vectorIndexes: [{ name: "vec_emb", vectorField: "embedding", dimensions: 8 }],
        },
      ],
    };
    const blockedRes = await call("/schema/apply", "POST", {
      expectedVersion: 2,
      snapshot: breakingSnapshot,
    });
    expect(blockedRes.status).toBe(409);
    const blockedBody = (await blockedRes.json()) as {
      error: string;
      compatibility: { level: string; safe: boolean; breaking: boolean; issues: Array<{ code: string }> };
    };
    expect(blockedBody.error).toBe("conflict");
    expect(blockedBody.compatibility.level).toBe("breaking");
    expect(blockedBody.compatibility.safe).toBe(false);
    expect(blockedBody.compatibility.breaking).toBe(true);
    expect(blockedBody.compatibility.issues.map((i) => i.code)).toContain("column_dropped");
    expect(blockedBody.compatibility.issues.map((i) => i.code)).toContain("vector_dimensions_changed");

    // Override with allowBreaking: true -> succeeds at version 3
    const overrideRes = await call("/schema/apply", "POST", {
      expectedVersion: 2,
      allowBreaking: true,
      snapshot: breakingSnapshot,
    });
    expect(overrideRes.status).toBe(200);
    const overrideBody = (await overrideRes.json()) as { version: number; compatibility: { level: string } };
    expect(overrideBody.version).toBe(3);
    expect(overrideBody.compatibility.level).toBe("breaking");

    // GET /schema/history returns all 3 versions in descending order
    const histRes = await call("/schema/history", "GET");
    expect(histRes.status).toBe(200);
    const histBody = (await histRes.json()) as {
      history: Array<{ version: number; level: string; appliedStatements: string[] }>;
    };
    expect(histBody.history.map((h) => ({ version: h.version, level: h.level }))).toEqual([
      { version: 3, level: "breaking" },
      { version: 2, level: "requires_backfill" },
      { version: 1, level: "safe" },
    ]);
  });

  test("creates snapshots, restores mutated/deleted rows, and broadcasts reactive invalidations", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, pubKey, serverKey } = await makeProjectConfig({
      allowedOrigins: ["*"],
      authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const call = (path: string, method: "GET" | "POST", body?: unknown) =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/acme${path}`, {
          method,
          headers: {
            authorization: `Bearer ${serverKey}`,
            ...(body !== undefined ? { "content-type": "application/json" } : {}),
          },
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
        env,
      );

    await call("/schema/apply", "POST", {
      snapshot: {
        version: 1,
        tables: [
          {
            name: "notes",
            columns: [{ name: "body", sqlType: "TEXT", optional: false, nullable: false }],
            indexes: [],
          },
        ],
      },
    });

    await call("/db/mutate", "POST", {
      statements: [
        { sql: `INSERT INTO notes (_id, _creationTime, body) VALUES (?, ?, ?)`, params: ["n1", 1000, "Original note 1"] },
        { sql: `INSERT INTO notes (_id, _creationTime, body) VALUES (?, ?, ?)`, params: ["n2", 2000, "Original note 2"] },
      ],
    });

    // Register a reactive subscription + connect WS listening to both __fn:table:notes and the sub topic
    const regRes = await call("/reactivity/subscribe", "POST", {
      functionName: "notes/list",
      argsHash: "all",
      mode: "row_list",
      dependencies: [{ kind: "scan", table: "notes" }],
    });
    const sub = (await regRes.json()) as { subscriptionTopic: string };

    await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/acme/ws?publishableKey=${pubKey}`, {
        headers: { upgrade: "websocket" },
      }),
      env,
    );
    const inst = mockNs.getInstance("proj:proj_acme:hub:global");
    const ws = inst.sockets[0]!;
    await inst.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: "__fn:table:notes" }));
    await inst.core.onMessage(ws, JSON.stringify({ type: "subscribe", topic: sub.subscriptionTopic }));

    // Create snapshot
    const snapRes = await call("/snapshots/create", "POST", { label: "pre-cleanup" });
    expect(snapRes.status).toBe(200);
    const snap = (await snapRes.json()) as {
      id: string;
      label: string;
      schemaVersion: number;
      tableCount: number;
      rowCount: number;
      sizeBytes: number;
    };
    expect(snap.id).toMatch(/^snap_/);
    expect(snap.label).toBe("pre-cleanup");
    expect(snap.schemaVersion).toBe(1);
    expect(snap.tableCount).toBe(1);
    expect(snap.rowCount).toBe(2);
    expect(snap.sizeBytes).toBeGreaterThan(0);

    // List snapshots
    const listRes = await call("/snapshots", "GET");
    expect(listRes.status).toBe(200);
    const listed = (await listRes.json()) as { snapshots: Array<{ id: string }> };
    expect(listed.snapshots).toHaveLength(1);
    expect(listed.snapshots[0]!.id).toBe(snap.id);

    // Mutate and delete rows
    await call("/db/mutate", "POST", {
      statements: [
        { sql: `UPDATE notes SET body = ? WHERE _id = ?`, params: ["Corrupted note 1", "n1"] },
        { sql: `DELETE FROM notes WHERE _id = ?`, params: ["n2"] },
      ],
    });
    const afterMut = (await (
      await call("/db/query", "POST", { sql: `SELECT _id, body FROM notes ORDER BY _id ASC` })
    ).json()) as { rows: Array<{ _id: string; body: string }> };
    expect(afterMut.rows).toEqual([{ _id: "n1", body: "Corrupted note 1" }]);

    // Clear WS messages before restore
    ws.sent = [];

    // Restore snapshot
    const restoreRes = await call(`/snapshots/${snap.id}/restore`, "POST");
    expect(restoreRes.status).toBe(200);
    expect(await restoreRes.json()).toEqual({
      ok: true,
      snapshotId: snap.id,
      restoredTables: ["notes"],
      restoredRows: 2,
      schemaVersion: 1,
    });

    // Verify original rows are back
    const afterRestore = (await (
      await call("/db/query", "POST", { sql: `SELECT _id, body FROM notes ORDER BY _id ASC` })
    ).json()) as { rows: Array<{ _id: string; body: string }> };
    expect(afterRestore.rows).toEqual([
      { _id: "n1", body: "Original note 1" },
      { _id: "n2", body: "Original note 2" },
    ]);

    // Verify WS received invalidations on both __fn:table:notes and reactive subscription topic
    const wsEvents = ws.sent.map((m) => JSON.parse(m) as { kind: string; topic: string });
    const invalidatedTopics = wsEvents.filter((e) => e.kind === "invalidate").map((e) => e.topic);
    expect(invalidatedTopics).toContain("__fn:table:notes");
    expect(invalidatedTopics).toContain(sub.subscriptionTopic);
  });

  test("executes unified full-text /db/search and vector /db/vector-search with filterFields and minScore", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, serverKey } = await makeProjectConfig({
      allowedOrigins: ["*"],
      authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const call = (path: string, method: "GET" | "POST", body?: unknown) =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/acme${path}`, {
          method,
          headers: {
            authorization: `Bearer ${serverKey}`,
            ...(body !== undefined ? { "content-type": "application/json" } : {}),
          },
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
        env,
      );

    await call("/schema/apply", "POST", {
      snapshot: {
        version: 1,
        tables: [
          {
            name: "docs",
            columns: [
              { name: "category", sqlType: "TEXT", optional: false, nullable: false },
              { name: "content", sqlType: "TEXT", optional: false, nullable: false },
              { name: "embedding", sqlType: "JSON", optional: false, nullable: false },
            ],
            indexes: [],
            searchIndexes: [{ name: "search_content", searchField: "content", filterFields: ["category"] }],
            vectorIndexes: [{ name: "vec_embedding", vectorField: "embedding", dimensions: 3, filterFields: ["category"] }],
          },
        ],
      },
    });

    await call("/db/mutate", "POST", {
      statements: [
        {
          sql: `INSERT INTO docs (_id, _creationTime, category, content, embedding) VALUES (?, ?, ?, ?, ?)`,
          params: ["d1", 100, "ai", "Neural vector embeddings for semantic search", JSON.stringify([1, 0, 0])],
        },
        {
          sql: `INSERT INTO docs (_id, _creationTime, category, content, embedding) VALUES (?, ?, ?, ?, ?)`,
          params: ["d2", 200, "ai", "Semantic search ranking with cosine similarity", JSON.stringify([0.8, 0.6, 0])],
        },
        {
          sql: `INSERT INTO docs (_id, _creationTime, category, content, embedding) VALUES (?, ?, ?, ?, ?)`,
          params: ["d3", 300, "db", "Semantic search over SQLite Durable Objects", JSON.stringify([0.99, 0.05, 0])],
        },
        {
          sql: `INSERT INTO docs (_id, _creationTime, category, content, embedding) VALUES (?, ?, ?, ?, ?)`,
          params: ["d4", 400, "ai", "Unrelated cooking recipe", JSON.stringify([0, 0, 1])],
        },
      ],
    });

    // 1. Full-text search filtered to category = "ai"
    const searchRes = await call("/db/search", "POST", {
      table: "docs",
      indexName: "search_content",
      query: "semantic search",
      filter: { category: "ai" },
      limit: 5,
    });
    expect(searchRes.status).toBe(200);
    const searchBody = (await searchRes.json()) as {
      items: Array<{ _id: string; category: string }>;
      engine: "fts5" | "token";
    };
    expect(["fts5", "token"]).toContain(searchBody.engine);
    expect(searchBody.items).toHaveLength(2);
    expect(searchBody.items.every((item) => item.category === "ai")).toBe(true);
    expect(searchBody.items.map((i) => i._id).sort()).toEqual(["d1", "d2"]);

    // 2. Vector search (cosine) filtered to category = "ai" with minScore: 0.7
    const vecRes = await call("/db/vector-search", "POST", {
      table: "docs",
      indexName: "vec_embedding",
      vector: [1, 0, 0],
      filter: { category: "ai" },
      metric: "cosine",
      minScore: 0.7,
      limit: 5,
    });
    expect(vecRes.status).toBe(200);
    const vecBody = (await vecRes.json()) as {
      hits: Array<{ _id: string; _score: number; doc: { category: string } }>;
    };
    expect(vecBody.hits).toHaveLength(2);
    expect(vecBody.hits[0]!._id).toBe("d1");
    expect(vecBody.hits[0]!._score).toBeCloseTo(1, 5);
    expect(vecBody.hits[1]!._id).toBe("d2");
    expect(vecBody.hits[1]!._score).toBeCloseTo(0.8, 5);
    // d3 excluded by filterFields (category="db"), d4 excluded by minScore (score 0)

    // 3. Vector dimension mismatch rejected with 400 invalid
    const badVecRes = await call("/db/vector-search", "POST", {
      table: "docs",
      indexName: "vec_embedding",
      vector: [1, 0],
    });
    expect(badVecRes.status).toBe(400);
    expect(await badVecRes.json()).toMatchObject({ error: "invalid" });
  });

  test("handles signed single-shot uploads, signed/public downloads, token tampering/expiry, multipart uploads, and storage quota", async () => {
    let currentNow = 1_760_000_000_000;
    const mockNs = createMockLiveHubNamespace({ now: () => currentNow });
    const { config, serverKey } = await makeProjectConfig({
      allowedOrigins: ["*"],
      authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
      limits: resolveProjectLimits("free", { maxStorageBytes: 120 }),
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const callSecret = (path: string, method: "GET" | "POST" | "PUT" | "DELETE", body?: unknown) =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/acme${path}`, {
          method,
          headers: {
            authorization: `Bearer ${serverKey}`,
            ...(body !== undefined ? { "content-type": "application/json" } : {}),
          },
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
        env,
        { now: () => currentNow },
      );

    // 1. Mint signed upload URL (private file)
    const upUrlRes = await callSecret("/storage/upload-url", "POST", {
      contentType: "text/plain",
      access: "private",
      metadata: { purpose: "avatar-caption", filename: "caption.txt" },
      ownerId: "user_42",
      expiresInSeconds: 60,
    });
    expect(upUrlRes.status).toBe(200);
    const upUrlData = (await upUrlRes.json()) as {
      uploadUrl: string;
      token: string;
      expiresAt: number;
      maxBytes: number;
    };
    expect(upUrlData.uploadUrl).toContain("https://api.andromedus.dev/v1/projects/acme/storage/upload?token=");

    // 2. Upload bytes directly to signed uploadUrl WITHOUT any API key
    const payloadBytes = new TextEncoder().encode("Hello Andromedus Storage!");
    const expectedSha = await sha256HexBytes(payloadBytes);
    const uploadRes = await handleWorkerFetch(
      new Request(upUrlData.uploadUrl, {
        method: "POST",
        headers: { "content-type": "text/plain", "x-andromedus-metadata": JSON.stringify({ filename: "override.txt" }) },
        body: payloadBytes,
      }),
      env,
      { now: () => currentNow },
    );
    expect(uploadRes.status).toBe(200);
    const uploaded = (await uploadRes.json()) as {
      storageId: string;
      contentType: string;
      sizeBytes: number;
      sha256: string;
      access: string;
      metadata: Record<string, unknown>;
      ownerId: string;
      storageBackend: string;
    };
    expect(uploaded.storageId).toMatch(/^st_/);
    expect(uploaded.contentType).toBe("text/plain");
    expect(uploaded.sizeBytes).toBe(payloadBytes.byteLength);
    expect(uploaded.sha256).toBe(expectedSha);
    expect(uploaded.access).toBe("private");
    expect(uploaded.metadata).toEqual({ purpose: "avatar-caption", filename: "caption.txt" });
    expect(uploaded.ownerId).toBe("user_42");
    expect(uploaded.storageBackend).toBe("sqlite");

    // 3. GET /storage/files/:id/metadata
    const metaRes = await callSecret(`/storage/files/${uploaded.storageId}/metadata`, "GET");
    expect(metaRes.status).toBe(200);
    expect(await metaRes.json()).toMatchObject({
      storageId: uploaded.storageId,
      sha256: expectedSha,
      sizeBytes: payloadBytes.byteLength,
    });

    // 4. Unauthenticated GET /storage/files/:id rejected for private file
    const unauthDownload = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/acme/storage/files/${uploaded.storageId}`),
      env,
      { now: () => currentNow },
    );
    expect(unauthDownload.status).toBe(401);

    // 5. Generate signed download URL -> download without API key
    const dlUrlRes = await callSecret(`/storage/files/${uploaded.storageId}/url`, "POST", {
      expiresInSeconds: 30,
    });
    expect(dlUrlRes.status).toBe(200);
    const dlUrlData = (await dlUrlRes.json()) as { url: string; token: string; expiresAt: number };
    expect(dlUrlData.url).toContain(`/storage/files/${uploaded.storageId}?token=`);

    const dlRes = await handleWorkerFetch(new Request(dlUrlData.url), env, { now: () => currentNow });
    expect(dlRes.status).toBe(200);
    expect(dlRes.headers.get("content-type")).toBe("text/plain");
    expect(dlRes.headers.get("content-disposition")).toContain('inline; filename="caption.txt"');
    expect(dlRes.headers.get("x-andromedus-sha256")).toBe(expectedSha);
    expect(await dlRes.text()).toBe("Hello Andromedus Storage!");

    // 6. Tampered token rejected with 401
    const tamperedUrl = `${dlUrlData.url.slice(0, -4)}XXXX`;
    const tamperedRes = await handleWorkerFetch(new Request(tamperedUrl), env, { now: () => currentNow });
    expect(tamperedRes.status).toBe(401);

    // 7. Expired download token rejected with 401 after advancing clock
    currentNow += 31_000;
    const expiredRes = await handleWorkerFetch(new Request(dlUrlData.url), env, { now: () => currentNow });
    expect(expiredRes.status).toBe(401);

    // 8. Multipart upload: create -> 2 parts -> complete -> download reassembled bytes
    const mpCreateRes = await callSecret("/storage/multipart/create", "POST", {
      contentType: "text/plain",
      access: "public",
      metadata: { filename: "game.txt" },
    });
    expect(mpCreateRes.status).toBe(200);
    const mp = (await mpCreateRes.json()) as { uploadId: string; maxPartBytes: number };
    expect(mp.maxPartBytes).toBe(120);
    expect(mp.uploadId).toMatch(/^mpu_/);

    const part1Bytes = new TextEncoder().encode("Multipart part 1 + ");
    const part2Bytes = new TextEncoder().encode("Multipart part 2!");
    const part1Res = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/acme/storage/multipart/${mp.uploadId}/part/1`, {
        method: "PUT",
        headers: { authorization: `Bearer ${serverKey}` },
        body: part1Bytes,
      }),
      env,
      { now: () => currentNow },
    );
    expect(part1Res.status).toBe(200);
    const p1 = (await part1Res.json()) as { partNumber: number; etag: string };

    const part2Res = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/acme/storage/multipart/${mp.uploadId}/part/2`, {
        method: "PUT",
        headers: { authorization: `Bearer ${serverKey}` },
        body: part2Bytes,
      }),
      env,
      { now: () => currentNow },
    );
    expect(part2Res.status).toBe(200);
    const p2 = (await part2Res.json()) as { partNumber: number; etag: string };

    const mpCompleteRes = await callSecret(`/storage/multipart/${mp.uploadId}/complete`, "POST", {
      parts: [
        { partNumber: p2.partNumber, etag: p2.etag },
        { partNumber: p1.partNumber, etag: p1.etag },
      ],
    });
    expect(mpCompleteRes.status).toBe(200);
    const mpFile = (await mpCompleteRes.json()) as { storageId: string; sizeBytes: number; sha256: string };
    const fullMpText = "Multipart part 1 + Multipart part 2!";
    expect(mpFile.sizeBytes).toBe(new TextEncoder().encode(fullMpText).byteLength);
    expect(mpFile.sha256).toBe(await sha256HexBytes(new TextEncoder().encode(fullMpText)));

    // Public file is downloadable without token or API key
    const publicDl = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/acme/storage/files/${mpFile.storageId}`),
      env,
      { now: () => currentNow },
    );
    expect(publicDl.status).toBe(200);
    expect(publicDl.headers.get("content-disposition")).toContain('inline; filename="game.txt"');
    expect(await publicDl.text()).toBe(fullMpText);

    // 9. Quota rejection: used = 25 + 36 = 61 bytes, maxStorageBytes = 120 -> uploading 70 bytes fails with 429 limit_exceeded
    const overQuotaRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/acme/storage/upload", {
        method: "POST",
        headers: { authorization: `Bearer ${serverKey}`, "content-type": "application/octet-stream" },
        body: new Uint8Array(70),
      }),
      env,
      { now: () => currentNow },
    );
    expect(overQuotaRes.status).toBe(429);
    expect(await overQuotaRes.json()).toMatchObject({ error: "limit_exceeded" });

    // 10. Delete file frees quota
    const delRes = await callSecret(`/storage/files/${mpFile.storageId}`, "DELETE");
    expect(delRes.status).toBe(200);
    expect(await delRes.json()).toEqual({ deleted: true, storageId: mpFile.storageId });
  });

  test("bridges heavy-compute external workflow steps with signed outgoing POST and token-authenticated callback", async () => {
    const dispatchedRequests: Array<{
      url: string;
      body: string;
      signature: string | null;
      timestamp: string | null;
      customHeader: string | null;
    }> = [];

    const mockExternalFetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const targetUrl = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const headers = new Headers(init?.headers);
      const body = typeof init?.body === "string" ? init.body : "";
      dispatchedRequests.push({
        url: targetUrl,
        body,
        signature: headers.get(WEBHOOK_SIGNATURE_HEADER),
        timestamp: headers.get(WEBHOOK_TIMESTAMP_HEADER),
        customHeader: headers.get("x-runner-tier"),
      });
      return Response.json({ accepted: true }, { status: 202 });
    }) as unknown as typeof fetch;

    const mockNs = createMockLiveHubNamespace({ fetchImpl: mockExternalFetch });
    const { config, serverKey } = await makeProjectConfig({
      allowedOrigins: ["*"],
      authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
    };

    const callSecret = (path: string, body: unknown) =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/acme${path}`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${serverKey}`,
            "content-type": "application/json",
          },
          body: JSON.stringify(body),
        }),
        env,
      );

    // 1. Create workflow instance
    const createRes = await callSecret("/workflows/create", {
      id: "wf-video-42",
      name: "render-movie",
      params: { projectId: "mov_1" },
    });
    expect(createRes.status).toBe(200);

    // 2. Dispatch heavy-compute external step
    const dispatchRes = await callSecret("/workflows/wf-video-42/dispatch-external", {
      stepName: "gpu-transcode",
      url: "https://gpu.acme.io/jobs/transcode",
      payload: { codec: "h265", resolution: "4k" },
      headers: { "x-runner-tier": "a100" },
      timeoutMs: 60_000,
    });
    expect(dispatchRes.status).toBe(200);
    const dispatchBody = (await dispatchRes.json()) as {
      workflowId: string;
      stepName: string;
      callbackUrl: string;
      callbackToken: string;
      status: string;
      timeoutAt: number;
    };
    expect(dispatchBody.workflowId).toBe("wf-video-42");
    expect(dispatchBody.stepName).toBe("gpu-transcode");
    expect(dispatchBody.status).toBe("waiting_callback");
    expect(dispatchBody.callbackUrl).toBe(
      "https://api.andromedus.dev/v1/projects/acme/workflows/wf-video-42/callback/gpu-transcode",
    );

    // Verify signed outgoing POST to external compute runner
    expect(dispatchedRequests).toHaveLength(1);
    const sent = dispatchedRequests[0]!;
    expect(sent.url).toBe("https://gpu.acme.io/jobs/transcode");
    expect(sent.customHeader).toBe("a100");
    expect(sent.signature).toBeTruthy();
    expect(sent.timestamp).toBeTruthy();
    expect(
      await verifyWebhookSignature(config.signingSecret, sent.timestamp!, sent.body, sent.signature!),
    ).toBe(true);
    const sentJson = JSON.parse(sent.body) as {
      workflowId: string;
      workflowName: string;
      stepName: string;
      payload: { codec: string };
      callbackUrl: string;
      callbackToken: string;
      attempt: number;
    };
    expect(sentJson).toMatchObject({
      workflowId: "wf-video-42",
      workflowName: "render-movie",
      stepName: "gpu-transcode",
      payload: { codec: "h265", resolution: "4k" },
      callbackUrl: dispatchBody.callbackUrl,
      callbackToken: dispatchBody.callbackToken,
      attempt: 1,
    });

    // 3. Reject tampered callback token (NO server API key)
    const badCallback = await handleWorkerFetch(
      new Request(sentJson.callbackUrl, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-andromedus-callback-token": `${sentJson.callbackToken.slice(0, -4)}AAAA`,
        },
        body: JSON.stringify({ ok: true, output: { videoUrl: "https://evil.example/out.mp4" } }),
      }),
      env,
    );
    expect(badCallback.status).toBe(401);

    // 4. External compute runner completes callback with callbackToken ONLY (NO secret key!)
    const okCallback = await handleWorkerFetch(
      new Request(sentJson.callbackUrl, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-andromedus-callback-token": sentJson.callbackToken,
        },
        body: JSON.stringify({
          ok: true,
          output: { videoUrl: "https://cdn.acme.io/renders/mov_1.mp4", durationSec: 42 },
        }),
      }),
      env,
    );
    expect(okCallback.status).toBe(200);
    const updatedWf = (await okCallback.json()) as {
      id: string;
      status: string;
      steps: Array<{ name: string; kind: string; status: string; output?: Record<string, unknown> }>;
    };
    expect(updatedWf.id).toBe("wf-video-42");
    expect(updatedWf.status).toBe("running");
    expect(updatedWf.steps).toHaveLength(1);
    expect(updatedWf.steps[0]).toMatchObject({
      name: "gpu-transcode",
      kind: "external",
      status: "completed",
      output: { videoUrl: "https://cdn.acme.io/renders/mov_1.mp4", durationSec: 42 },
    });

    // 5. Non-retryable external failure transitions workflow to errored
    const dispatch2 = (await (
      await callSecret("/workflows/wf-video-42/dispatch-external", {
        stepName: "audio-master",
        url: "https://gpu.acme.io/jobs/audio",
      })
    ).json()) as { callbackUrl: string; callbackToken: string };

    const failCallback = await handleWorkerFetch(
      new Request(`${dispatch2.callbackUrl}?token=${encodeURIComponent(dispatch2.callbackToken)}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ok: false, error: "Unsupported audio codec", nonRetryable: true }),
      }),
      env,
    );
    expect(failCallback.status).toBe(200);
    const erroredWf = (await failCallback.json()) as {
      status: string;
      error: string | null;
      steps: Array<{ name: string; status: string; error: string | null }>;
    };
    expect(erroredWf.status).toBe("errored");
    expect(erroredWf.error).toBe("Unsupported audio codec");
    expect(erroredWf.steps.find((s) => s.name === "audio-master")).toMatchObject({
      status: "failed",
      error: "Unsupported audio codec",
    });
  });
});

describe("Phase 5: Edge Observability, Telemetry, Control-Plane Proxy, and Impersonated Runner", () => {
  test("Control-Plane Internal Project Proxy enforces X-Control-Plane-Secret (503/401/200) and allowlists dashboard routes", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config } = await makeProjectConfig({
      id: "proj_p5_auth",
      slug: "p5-auth",
    });

    const envNoSecret: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    const unsetRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-auth/obs/usage", {
        headers: { "x-control-plane-secret": "any" },
      }),
      envNoSecret,
    );
    expect(unsetRes.status).toBe(503);

    const env: LiveEnv = {
      ...envNoSecret,
      DURANGO_CONTROL_PLANE_SECRET: ["cp", "test", "p5"].join("-"),
    };

    // Missing header -> 401
    const missingRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-auth/obs/usage"),
      env,
    );
    expect(missingRes.status).toBe(401);

    // Wrong secret -> 401
    const wrongRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-auth/obs/usage", {
        headers: { "x-control-plane-secret": "wrong_secret" },
      }),
      env,
    );
    expect(wrongRes.status).toBe(401);

    // Non-allowlisted subpath -> 404
    const disallowedRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-auth/ws", {
        headers: { "x-control-plane-secret": ["cp", "test", "p5"].join("-") },
      }),
      env,
    );
    expect(disallowedRes.status).toBe(404);

    // Valid secret -> 200
    const okRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-auth/obs/usage", {
        headers: { "x-control-plane-secret": ["cp", "test", "p5"].join("-") },
      }),
      env,
    );
    expect(okRes.status).toBe(200);
    const usage = (await okRes.json()) as { hub: string; realtime: { activeConnections: number } };
    expect(usage.hub).toBe("global");
    expect(usage.realtime.activeConnections).toBe(0);

    const analyticsUrl = "https://api.andromedus.dev/v1/internal/projects/p5-auth/obs/analytics";
    const denied = await handleWorkerFetch(new Request(analyticsUrl), env);
    expect(denied.status).toBe(401);
    const analytics = await handleWorkerFetch(new Request(analyticsUrl, {
      headers: { "x-control-plane-secret": ["cp", "test", "p5"].join("-") },
    }), env);
    expect(analytics.status).toBe(200);
    expect(await analytics.json()).toMatchObject({ hub: "global", connectedUsers: 0, users: [] });

    // Proxy also forwards /stats and /jobs cleanly
    const statsRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-auth/stats", {
        headers: { "x-control-plane-secret": ["cp", "test", "p5"].join("-") },
      }),
      env,
    );
    expect(statsRes.status).toBe(200);
    const stats = (await statsRes.json()) as { projectSlug: string; hub: string };
    expect(stats).toMatchObject({ projectSlug: "p5-auth", hub: "global" });
  });

  test("_live_exec_logs captures schema_apply, db_mutate, db_query, publish, obs_run, and supports kind & onlyErrors filters", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, serverKey } = await makeProjectConfig({
      id: "proj_p5_logs",
      slug: "p5-logs",
    });

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      DURANGO_CONTROL_PLANE_SECRET: "cp_secret_logs",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    const callSecret = (path: string, init?: RequestInit) =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/p5-logs${path}`, {
          ...init,
          headers: {
            authorization: `Bearer ${serverKey}`,
            ...(init?.body ? { "content-type": "application/json" } : {}),
            ...(init?.headers ?? {}),
          },
        }),
        env,
      );

    // 1. schema_apply
    expect(
      (
        await callSecret("/schema/apply", {
          method: "POST",
          body: JSON.stringify({
            snapshot: {
              version: 1,
              tables: [
                {
                  name: "tasks",
                  columns: [
                    { name: "title", sqlType: "TEXT", optional: false, nullable: false },
                    { name: "done", sqlType: "INTEGER", optional: false, nullable: false },
                  ],
                  indexes: [],
                },
              ],
            },
          }),
        })
      ).status,
    ).toBe(200);

    // 2. db_mutate
    expect(
      (
        await callSecret("/db/mutate", {
          method: "POST",
          body: JSON.stringify({
            statements: [
              {
                sql: `INSERT INTO "tasks" ("_id", "_creationTime", "title", "done") VALUES (?, ?, ?, ?)`,
                params: ["t1", 1000, "Ship Phase 5", 0],
              },
            ],
          }),
        })
      ).status,
    ).toBe(200);

    // 3. db_query (success)
    expect(
      (
        await callSecret("/db/query", {
          method: "POST",
          body: JSON.stringify({ sql: `SELECT * FROM "tasks"` }),
        })
      ).status,
    ).toBe(200);

    // 4. db_query (error - blocked DDL / invalid query)
    const badQuery = await callSecret("/db/query", {
      method: "POST",
      body: JSON.stringify({ sql: `SELECT * FROM "nonexistent_table_xyz"` }),
    });
    expect(badQuery.status).toBe(400);

    // 5. publish
    expect(
      (
        await callSecret("/publish", {
          method: "POST",
          body: JSON.stringify({ topic: "tasks:updates", event: "task.created", payload: { id: "t1" } }),
        })
      ).status,
    ).toBe(200);

    // 6. obs_run
    expect(
      (
        await callSecret("/obs/run", {
          method: "POST",
          body: JSON.stringify({
            mode: "sql_query",
            sql: `SELECT COUNT(*) AS c FROM "tasks"`,
            impersonate: { userId: "usr_alice", roles: ["admin"] },
          }),
        })
      ).status,
    ).toBe(200);

    // Fetch all logs via control-plane internal proxy
    const allLogsRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-logs/obs/logs?limit=50", {
        headers: { "x-control-plane-secret": "cp_secret_logs" },
      }),
      env,
    );
    expect(allLogsRes.status).toBe(200);
    const { logs } = (await allLogsRes.json()) as {
      logs: Array<{
        id: number;
        ts: number;
        kind: string;
        target: string;
        durationMs: number;
        ok: boolean;
        status: number;
        userId: string | null;
        impersonated: boolean;
      }>;
    };

    const kinds = new Set(logs.map((l) => l.kind));
    expect(kinds.has("schema_apply")).toBe(true);
    expect(kinds.has("db_mutate")).toBe(true);
    expect(kinds.has("db_query")).toBe(true);
    expect(kinds.has("publish")).toBe(true);
    expect(kinds.has("obs_run")).toBe(true);

    // Ordered newest-first and every entry has a non-negative numeric durationMs
    for (let i = 0; i < logs.length; i++) {
      expect(typeof logs[i]!.durationMs).toBe("number");
      expect(logs[i]!.durationMs).toBeGreaterThanOrEqual(0);
      if (i > 0) {
        expect(logs[i - 1]!.id).toBeGreaterThan(logs[i]!.id);
      }
    }

    // Filter by kind=obs_run
    const obsRunLogsRes = await callSecret("/obs/logs?kind=obs_run");
    expect(obsRunLogsRes.status).toBe(200);
    const obsRunLogs = (await obsRunLogsRes.json()) as {
      logs: Array<{ kind: string; userId: string | null; impersonated: boolean }>;
    };
    expect(obsRunLogs.logs.length).toBe(1);
    expect(obsRunLogs.logs[0]).toMatchObject({
      kind: "obs_run",
      userId: "usr_alice",
      impersonated: true,
    });

    // Filter by onlyErrors=true
    const errLogsRes = await callSecret("/obs/logs?onlyErrors=true");
    expect(errLogsRes.status).toBe(200);
    const errLogs = (await errLogsRes.json()) as {
      logs: Array<{ kind: string; ok: boolean; status: number }>;
    };
    expect(errLogs.logs.length).toBeGreaterThanOrEqual(1);
    expect(errLogs.logs.every((l) => l.ok === false)).toBe(true);
    expect(errLogs.logs.some((l) => l.kind === "db_query")).toBe(true);
  });

  test("/obs/presence lists live rooms & peer counts for connected WebSockets", async () => {
    const mockNs = createMockLiveHubNamespace();
    const { config, pubKey } = await makeProjectConfig({
      id: "proj_p5_pres",
      slug: "p5-pres",
      authConfig: {
        mode: "open",
        jwksUrl: null,
        issuer: null,
        audience: null,
        allowAnonymous: true,
      },
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      DURANGO_CONTROL_PLANE_SECRET: "cp_secret_pres",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    // Connect two WebSockets to default hub
    for (let i = 0; i < 2; i++) {
      const wsRes = await handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/p5-pres/ws?publishableKey=${pubKey}`, {
          headers: { upgrade: "websocket" },
        }),
        env,
      );
      expect(wsRes.status).toBe(200);
    }

    const doInst = mockNs.getInstance("proj:proj_p5_pres:hub:global");
    expect(doInst.sockets).toHaveLength(2);

    await doInst.core.onMessage(
      doInst.sockets[0]!,
      JSON.stringify({ type: "presence", topic: "room:design", data: { cursor: { x: 10, y: 20 } } }),
    );
    await doInst.core.onMessage(
      doInst.sockets[1]!,
      JSON.stringify({ type: "presence", topic: "room:design", data: { cursor: { x: 40, y: 80 } } }),
    );
    await doInst.core.onMessage(
      doInst.sockets[1]!,
      JSON.stringify({ type: "presence", topic: "room:standup", data: { status: "speaking" } }),
    );

    const presRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-pres/obs/presence", {
        headers: { "x-control-plane-secret": "cp_secret_pres" },
      }),
      env,
    );
    expect(presRes.status).toBe(200);
    const presence = (await presRes.json()) as {
      totalConnections: number;
      totalSubscriptions: number;
      rooms: Array<{ topic: string; peerCount: number; peers: Array<{ id: string; data: Record<string, unknown> }> }>;
    };

    expect(presence.totalConnections).toBe(2);
    expect(presence.totalSubscriptions).toBe(3);
    expect(presence.rooms).toHaveLength(2);
    expect(presence.rooms[0]).toMatchObject({ topic: "room:design", peerCount: 2 });
    expect(presence.rooms[0]!.peers).toHaveLength(2);
    expect(presence.rooms[1]).toMatchObject({ topic: "room:standup", peerCount: 1 });
  });

  test("/obs/workflows returns workflow instances with step-by-step trace timelines", async () => {
    let nowMs = 1_700_000_000_000;
    const workflowHandlers = new Map<string, WorkflowHandler>();
    workflowHandlers.set("order-fulfillment", async (event, step) => {
      const charge = await step.do("charge-card", () => {
        nowMs += 45;
        return { chargeId: "ch_99", amount: (event.payload as { amount: number }).amount };
      });
      const label = await step.do("create-label", () => {
        nowMs += 30;
        return { tracking: "TRK-1234", chargeId: charge.chargeId };
      });
      return { fulfilled: true, tracking: label.tracking };
    });
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs, workflowHandlers });
    const { config } = await makeProjectConfig({
      id: "proj_p5_wf",
      slug: "p5-wf",
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      DURANGO_CONTROL_PLANE_SECRET: "cp_secret_wf",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    const doInst = mockNs.getInstance("proj:proj_p5_wf:hub:global");
    await doInst.core.workflowCreate({ id: "wf-order-1", name: "order-fulfillment", params: { amount: 4900 } });
    await doInst.core.runAlarm();

    const wfRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-wf/obs/workflows", {
        headers: { "x-control-plane-secret": "cp_secret_wf" },
      }),
      env,
    );
    expect(wfRes.status).toBe(200);
    const data = (await wfRes.json()) as {
      workflows: Array<{
        id: string;
        name: string;
        status: string;
        output?: { fulfilled: boolean; tracking: string };
        steps: Array<{
          stepName: string;
          kind: string;
          status: string;
          attempts: number;
          durationMs: number | null;
          output: unknown;
          error: string | null;
        }>;
      }>;
    };

    expect(data.workflows).toHaveLength(1);
    const wf = data.workflows[0]!;
    expect(wf.id).toBe("wf-order-1");
    expect(wf.status).toBe("complete");
    expect(wf.output).toEqual({ fulfilled: true, tracking: "TRK-1234" });
    expect(wf.steps).toHaveLength(2);
    expect(wf.steps[0]).toMatchObject({
      stepName: "charge-card",
      kind: "do",
      status: "completed",
      attempts: 1,
      durationMs: 45,
      output: { chargeId: "ch_99", amount: 4900 },
      error: null,
    });
    expect(wf.steps[1]).toMatchObject({
      stepName: "create-label",
      kind: "do",
      status: "completed",
      attempts: 1,
      durationMs: 30,
      output: { tracking: "TRK-1234", chargeId: "ch_99" },
      error: null,
    });

    // Also verify GET /v1/internal/projects/:slug/workflows/:id works
    const singleWfRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-wf/workflows/wf-order-1", {
        headers: { "x-control-plane-secret": "cp_secret_wf" },
      }),
      env,
    );
    expect(singleWfRes.status).toBe(200);
    const singleWf = (await singleWfRes.json()) as { instance: { id: string; status: string } };
    expect(singleWf.instance).toMatchObject({ id: "wf-order-1", status: "complete" });
  });

  test("/obs/queues returns aggregate queue depths + DLQ messages and 1-click DLQ replay moves messages back to pending", async () => {
    const nowMs = 1_700_000_000_000;
    const queueHandlers = new Map<string, LocalQueueDefinition>();
    queueHandlers.set("emails", {
      handler: () => {
        throw new Error("SMTP timeout");
      },
      maxRetries: 1,
      retryDelaySeconds: 1,
    });
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs, queueHandlers });
    const { config } = await makeProjectConfig({
      id: "proj_p5_q",
      slug: "p5-q",
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      DURANGO_CONTROL_PLANE_SECRET: "cp_secret_q",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    const doInst = mockNs.getInstance("proj:proj_p5_q:hub:global");
    await doInst.core.queueSend({ queue: "emails", body: { to: "a@acme.io" }, maxRetries: 1 });
    await doInst.core.queueSend({ queue: "billing", body: { invoiceId: "inv_1" }, delaySeconds: 60 });

    // Run alarm -> emails fails attempt 1 -> moves to DLQ; billing remains pending
    await doInst.core.runAlarm();

    const qRes1 = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-q/obs/queues", {
        headers: { "x-control-plane-secret": "cp_secret_q" },
      }),
      env,
    );
    expect(qRes1.status).toBe(200);
    const q1 = (await qRes1.json()) as {
      queues: Array<{ queue: string; pending: number; processing: number; dlq: number; oldestPendingAt: number | null }>;
      recentDlq: Array<{ id: string; queue: string; lastError: string | null }>;
    };

    expect(q1.queues).toHaveLength(2);
    expect(q1.queues.find((q) => q.queue === "billing")).toMatchObject({
      queue: "billing",
      pending: 1,
      processing: 0,
      dlq: 0,
    });
    expect(q1.queues.find((q) => q.queue === "emails")).toMatchObject({
      queue: "emails",
      pending: 0,
      processing: 0,
      dlq: 1,
    });
    expect(q1.recentDlq).toHaveLength(1);
    expect(q1.recentDlq[0]!.queue).toBe("emails");
    expect(q1.recentDlq[0]!.lastError).toContain("SMTP timeout");

    // 1-click DLQ replay via internal control-plane proxy
    const replayRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-q/queues/emails/dlq/replay", {
        method: "POST",
        headers: {
          "x-control-plane-secret": "cp_secret_q",
          "content-type": "application/json",
        },
        body: JSON.stringify({}),
      }),
      env,
    );
    expect(replayRes.status).toBe(200);
    expect(await replayRes.json()).toMatchObject({ replayed: 1, ok: true });

    // Verify DLQ is now empty and emails queue has 1 pending message again
    const qRes2 = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-q/obs/queues", {
        headers: { "x-control-plane-secret": "cp_secret_q" },
      }),
      env,
    );
    const q2 = (await qRes2.json()) as {
      queues: Array<{ queue: string; pending: number; dlq: number }>;
      recentDlq: unknown[];
    };
    expect(q2.queues.find((q) => q.queue === "emails")).toMatchObject({
      queue: "emails",
      pending: 1,
      dlq: 0,
    });
    expect(q2.recentDlq).toHaveLength(0);
  });

  test("/obs/usage returns live WebSocket hours, delta vs DB-read savings, storage usage, DB counts, and compute metrics", async () => {
    let nowMs = 1_700_000_000_000;
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const { config, pubKey, serverKey } = await makeProjectConfig({
      id: "proj_p5_usage",
      slug: "p5-usage",
      authConfig: {
        mode: "open",
        jwksUrl: null,
        issuer: null,
        audience: null,
        allowAnonymous: true,
      },
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      DURANGO_CONTROL_PLANE_SECRET: "cp_secret_usage",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    const callSecret = (path: string, init?: RequestInit) =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/p5-usage${path}`, {
          ...init,
          headers: {
            authorization: `Bearer ${serverKey}`,
            ...(init?.body && typeof init.body === "string" ? { "content-type": "application/json" } : {}),
            ...(init?.headers ?? {}),
          },
        }),
        env,
      );

    // 1. Connect 2 WebSockets at t=0
    for (let i = 0; i < 2; i++) {
      expect(
        (
          await handleWorkerFetch(
            new Request(`https://api.andromedus.dev/v1/projects/p5-usage/ws?publishableKey=${pubKey}`, {
              headers: { upgrade: "websocket" },
            }),
            env,
          )
        ).status,
      ).toBe(200);
    }

    // 2. Apply schema, create snapshot, register reactive subscription, mutate rows
    expect(
      (
        await callSecret("/schema/apply", {
          method: "POST",
          body: JSON.stringify({
            snapshot: {
              version: 1,
              tables: [
                {
                  name: "messages",
                  columns: [
                    { name: "roomId", sqlType: "TEXT", optional: false, nullable: false },
                    { name: "text", sqlType: "TEXT", optional: false, nullable: false },
                  ],
                  indexes: [],
                },
              ],
            },
          }),
        })
      ).status,
    ).toBe(200);

    await callSecret("/reactivity/subscribe", {
      method: "POST",
      body: JSON.stringify({
        mode: "row_list",
        dependencies: [{ kind: "scan", table: "messages", where: { roomId: "r1" } }],
      }),
    });

    await callSecret("/db/mutate", {
      method: "POST",
      body: JSON.stringify({
        statements: [
          {
            sql: `INSERT INTO "messages" ("_id", "_creationTime", "roomId", "text") VALUES (?, ?, ?, ?)`,
            params: ["m1", nowMs, "r1", "hello"],
          },
        ],
      }),
    });

    await callSecret("/db/mutate", {
      method: "POST",
      body: JSON.stringify({
        statements: [
          {
            sql: `INSERT INTO "messages" ("_id", "_creationTime", "roomId", "text") VALUES (?, ?, ?, ?)`,
            params: ["m2", nowMs + 1, "r2", "other room"],
          },
        ],
      }),
    });

    await callSecret("/snapshots/create", { method: "POST", body: JSON.stringify({ label: "v1" }) });

    // 3. Upload a file to storage
    const uploadRes = await callSecret("/storage/upload", {
      method: "POST",
      headers: { "content-type": "text/plain" },
      body: new TextEncoder().encode("hello storage bytes!"),
    });
    expect(uploadRes.status).toBe(200);

    // 4. Advance clock by 180 seconds, disconnect 1 socket, advance another 180 seconds
    const doInst = mockNs.getInstance("proj:proj_p5_usage:hub:global");
    nowMs += 180_000;
    const disconnectedWs = doInst.sockets.pop()!;
    doInst.core.onDisconnect(disconnectedWs);
    nowMs += 180_000;
    // Total ws-seconds should be 180 (disconnected) + 360 (still connected) = 540s = 0.15 hours!

    const usageRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-usage/obs/usage", {
        headers: { "x-control-plane-secret": "cp_secret_usage" },
      }),
      env,
    );
    expect(usageRes.status).toBe(200);
    const usage = (await usageRes.json()) as {
      hub: string;
      ts: number;
      realtime: {
        activeConnections: number;
        activeReactiveSubscriptions: number;
        estimatedWsHours: number;
        eventsInRingBuffer: number;
      };
      savings: {
        deltasPushed: number;
        invalidationsPushed: number;
        skippedNonMatching: number;
        estimatedDbReadsSaved: number;
        deltaSavingsPct: number;
      };
      storage: {
        usedBytes: number;
        maxBytes: number;
        fileCount: number;
        usagePct: number;
      };
      database: {
        tableCount: number;
        totalRows: number;
        schemaVersion: number;
        snapshotCount: number;
        changeLogSeq: number;
      };
      compute: {
        jobsPending: number;
        jobsTotal: number;
        queuePending: number;
        queueProcessing: number;
        queueDlq: number;
        workflowsTotal: number;
      };
    };

    expect(usage.hub).toBe("global");
    expect(usage.realtime.activeConnections).toBe(1);
    expect(usage.realtime.activeReactiveSubscriptions).toBe(1);
    expect(usage.realtime.estimatedWsHours).toBeCloseTo(0.15, 4);
    expect(usage.realtime.eventsInRingBuffer).toBeGreaterThan(0);

    // Savings: m1 matched r1 (delta pushed), m2 skipped non-matching
    expect(usage.savings.deltasPushed).toBeGreaterThanOrEqual(1);
    expect(usage.savings.skippedNonMatching).toBeGreaterThanOrEqual(1);
    expect(usage.savings.estimatedDbReadsSaved).toBeGreaterThanOrEqual(2);
    expect(usage.savings.deltaSavingsPct).toBeGreaterThan(0);
    expect(usage.savings.deltaSavingsPct).toBeLessThanOrEqual(100);

    // Storage
    expect(usage.storage.fileCount).toBe(1);
    expect(usage.storage.usedBytes).toBe(20);
    expect(usage.storage.maxBytes).toBe(config.limits.maxStorageBytes);

    // Database
    expect(usage.database).toMatchObject({
      tableCount: 1,
      totalRows: 2,
      schemaVersion: 1,
      snapshotCount: 1,
    });
    expect(usage.database.changeLogSeq).toBeGreaterThanOrEqual(2);
  });

  test("POST /obs/run executes impersonated SQL, search, vector_search, publish, workflow, and mints verifiable HS256 JWTs", async () => {
    const nowMs = 1_700_000_000_000;
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const { config, serverKey } = await makeProjectConfig({
      id: "proj_p5_run",
      slug: "p5-run",
      signingSecret: ["test", "signing", "p5"].join("-"),
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      DURANGO_CONTROL_PLANE_SECRET: "cp_secret_run",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    const runAction = (body: Record<string, unknown>, viaInternal = true) =>
      handleWorkerFetch(
        new Request(
          viaInternal
            ? "https://api.andromedus.dev/v1/internal/projects/p5-run/obs/run"
            : "https://api.andromedus.dev/v1/projects/p5-run/obs/run",
          {
            method: "POST",
            headers: {
              "content-type": "application/json",
              ...(viaInternal
                ? { "x-control-plane-secret": "cp_secret_run" }
                : { authorization: `Bearer ${serverKey}` }),
            },
            body: JSON.stringify(body),
          },
        ),
        env,
      );

    // Apply schema with searchIndex and vectorIndex
    const schemaRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/p5-run/schema/apply", {
        method: "POST",
        headers: {
          "x-control-plane-secret": "cp_secret_run",
          "content-type": "application/json",
        },
        body: JSON.stringify({
          snapshot: {
            version: 1,
            tables: [
              {
                name: "docs",
                columns: [
                  { name: "body", sqlType: "TEXT", optional: false, nullable: false },
                  { name: "embedding", sqlType: "JSON", optional: true, nullable: true },
                ],
                indexes: [],
                searchIndexes: [{ name: "by_body", searchField: "body" }],
                vectorIndexes: [{ name: "by_vec", vectorField: "embedding", dimensions: 3 }],
              },
            ],
          },
        }),
      }),
      env,
    );
    expect(schemaRes.status).toBe(200);

    const impersonate = {
      userId: "usr_ops_42",
      email: "ops@acme.io",
      name: "Ops Lead",
      roles: ["admin", "support"],
    };

    // 1. sql_mutate (via internal proxy)
    const mutRes = await runAction({
      mode: "sql_mutate",
      impersonate,
      sql: `INSERT INTO "docs" ("_id", "_creationTime", "body", "embedding") VALUES (?, ?, ?, ?)`,
      params: ["d1", nowMs, "Andromedus edge observability guide", JSON.stringify([1, 0, 0])],
    });
    expect(mutRes.status).toBe(200);
    const mutJson = (await mutRes.json()) as {
      ok: boolean;
      mode: string;
      durationMs: number;
      impersonate: typeof impersonate;
    };
    expect(mutJson).toMatchObject({ ok: true, mode: "sql_mutate", impersonate });
    expect(mutJson.durationMs).toBeGreaterThanOrEqual(0);

    // 2. sql_query (via public secret-key route)
    const qryRes = await runAction(
      {
        mode: "sql_query",
        impersonate,
        sql: `SELECT "_id", "body" FROM "docs"`,
      },
      false,
    );
    expect(qryRes.status).toBe(200);
    const qryJson = (await qryRes.json()) as {
      ok: boolean;
      result: { rows: Array<{ _id: string; body: string }> };
    };
    expect(qryJson.ok).toBe(true);
    expect(qryJson.result.rows).toHaveLength(1);
    expect(qryJson.result.rows[0]!._id).toBe("d1");

    // 3. search
    const searchRes = await runAction({
      mode: "search",
      impersonate,
      table: "docs",
      indexName: "by_body",
      query: "observability",
    });
    expect(searchRes.status).toBe(200);
    const searchJson = (await searchRes.json()) as { result: { items: Array<{ _id: string }> } };
    expect(searchJson.result.items).toHaveLength(1);
    expect(searchJson.result.items[0]!._id).toBe("d1");

    // 4. vector_search
    const vecRes = await runAction({
      mode: "vector_search",
      impersonate,
      table: "docs",
      indexName: "by_vec",
      vector: [1, 0, 0],
    });
    expect(vecRes.status).toBe(200);
    const vecJson = (await vecRes.json()) as { result: { hits: Array<{ _id: string; _score: number }> } };
    expect(vecJson.result.hits).toHaveLength(1);
    expect(vecJson.result.hits[0]!._id).toBe("d1");
    expect(vecJson.result.hits[0]!._score).toBeCloseTo(1, 5);

    // 5. publish (without mutating payload unless includeImpersonationMeta is true)
    const pubRes = await runAction({
      mode: "publish",
      impersonate,
      topic: "alerts",
      event: "test.ping",
      payload: { hello: "world" },
    });
    expect(pubRes.status).toBe(200);
    const pubJson = (await pubRes.json()) as { ok: boolean; result: { seq: number; delivered: number } };
    expect(pubJson.ok).toBe(true);
    expect(pubJson.result.seq).toBeGreaterThanOrEqual(1);

    // 6. workflow
    const wfRes = await runAction({
      mode: "workflow",
      impersonate,
      id: "wf-obs-test-1",
      name: "rebuild-index",
      params: { full: true },
    });
    expect(wfRes.status).toBe(200);
    const wfJson = (await wfRes.json()) as {
      ok: boolean;
      result: {
        id: string;
        name: string;
        params: { full: boolean; _impersonatedBy: typeof impersonate };
        steps: unknown[];
      };
    };
    expect(wfJson.ok).toBe(true);
    expect(wfJson.result.id).toBe("wf-obs-test-1");
    expect(wfJson.result.params).toEqual({ full: true, _impersonatedBy: impersonate });
    expect(Array.isArray(wfJson.result.steps)).toBe(true);

    // 7. impersonate_token -> mints real HS256 JWT verifiable via verifyJwt()
    const tokRes = await runAction({
      mode: "impersonate_token",
      impersonate,
      expiresInSeconds: 120,
    });
    expect(tokRes.status).toBe(200);
    const tokJson = (await tokRes.json()) as {
      ok: boolean;
      result: {
        token: string;
        claims: { sub: string; email: string; name: string; roles: string[]; exp: number };
        algorithm: string;
      };
    };
    expect(tokJson.ok).toBe(true);
    expect(tokJson.result.algorithm).toBe("HS256");

    const verified = await verifyJwt(
      tokJson.result.token,
      { authConfig: config.authConfig, signingSecret: config.signingSecret },
      { nowSec: Math.floor(nowMs / 1000) },
    );
    expect(verified.algorithm).toBe("HS256");
    expect(verified.user.id).toBe("usr_ops_42");
    expect(verified.user.email).toBe("ops@acme.io");
    expect(verified.user.name).toBe("Ops Lead");
    expect(verified.payload.roles).toEqual(["admin", "support"]);
    expect(verified.payload.impersonated).toBe(true);
  });
});

describe("Edge abuse hardening: bounded sharding, rate limits, sandbox storage cap, and purge", () => {
  test("bounds arbitrary custom hub names, queues, and workflows to project maxShards", async () => {
    resetProjectRateLimits();
    const mockNs = createMockLiveHubNamespace();
    const { config, serverKey } = await makeProjectConfig({
      id: "proj_sandbox_bounded",
      slug: "dev-bounded-1",
      isAnonymous: true,
      expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
      limits: resolveProjectLimits("free", { maxShards: 1, maxStorageBytes: 25 * 1024 * 1024 }),
    });
    config.webhookUrl = null;
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    // Rotating arbitrary custom hub names on a 1-shard sandbox always lands on "global"
    for (const customHub of ["evil-1", "evil-2", "room:abc"]) {
      const res = await handleWorkerFetch(
        new Request("https://api.andromedus.dev/v1/projects/dev-bounded-1/state/set", {
          method: "POST",
          headers: { Authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
          body: JSON.stringify({ hub: customHub, key: `k:${customHub}`, value: 1 }),
        }),
        env,
      );
      expect(res.status).toBe(200);
    }

    // Rotating queue names & workflow IDs also stay strictly inside "global" (1 DO total!)
    const q1 = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/dev-bounded-1/queues/send", {
        method: "POST",
        headers: { Authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({ queue: "q-alpha", body: { x: 1 } }),
      }),
      env,
    );
    expect(q1.status).toBe(200);

    const wf1 = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/dev-bounded-1/workflows/create", {
        method: "POST",
        headers: { Authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({ id: "wf-bounded-1", name: "demo" }),
      }),
      env,
    );
    expect(wf1.status).toBe(200);

    expect(mockNs.instances.size).toBe(1);
    expect([...mockNs.instances.keys()]).toEqual(["proj:proj_sandbox_bounded:hub:global"]);
  });

  test("enforces per-project edge rate limit and purges all bounded shards via /v1/internal/projects/purge", async () => {
    resetProjectRateLimits();
    const nowMs = 1_750_000_000_000;
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const { config, serverKey } = await makeProjectConfig({
      id: "proj_purge_me",
      slug: "purge-me",
      isAnonymous: true,
      expiresAt: new Date(nowMs + 3_600_000).toISOString(),
      limits: resolveProjectLimits("free", { maxShards: 1, maxStorageBytes: 25 * 1024 * 1024 }),
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      DURANGO_CONTROL_PLANE_SECRET: "cp_purge_secret",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    // Write state so the DO has data
    const setRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/purge-me/state/set", {
        method: "POST",
        headers: { Authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({ key: "secret", value: { hello: "world" } }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(setRes.status).toBe(200);

    // Exhaust sandbox 300 req/min rate limit (1 already used)
    let limitedRes: Response | null = null;
    for (let i = 0; i < 305; i++) {
      const r = await handleWorkerFetch(
        new Request("https://api.andromedus.dev/v1/projects/purge-me/stats", {
          method: "GET",
          headers: { Authorization: `Bearer ${serverKey}` },
        }),
        env,
        { now: () => nowMs },
      );
      if (r.status === 429) {
        limitedRes = r;
        break;
      }
    }
    expect(limitedRes).not.toBeNull();
    expect(limitedRes!.status).toBe(429);
    expect(limitedRes!.headers.get("retry-after")).toBeTruthy();

    // Unauthorized purge rejected
    const badPurge = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/purge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ projectId: "proj_purge_me", slug: "purge-me", maxShards: 1 }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(badPurge.status).toBe(401);

    // Authorized internal purge wipes DO state cleanly
    const okPurge = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/purge", {
        method: "POST",
        headers: {
          "x-control-plane-secret": "cp_purge_secret",
          "content-type": "application/json",
        },
        body: JSON.stringify({ projectId: "proj_purge_me", slug: "purge-me", maxShards: 1 }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(okPurge.status).toBe(200);
    expect(await okPurge.json()).toMatchObject({
      ok: true,
      projectId: "proj_purge_me",
      purgedHubs: 1,
      totalHubs: 1,
    });

    // State was wiped from the DO
    const inst = mockNs.getInstance("proj:proj_purge_me:hub:global");
    expect(inst.core.stateGet("secret")).toBeNull();
  });

  test("negative-caches 404 unknown slugs, rate-limits unknown-slug floods per IP, and rejects oversized JSON bodies", async () => {
    resetProjectRateLimits();
    invalidateProjectConfig();
    const nowMs = 1_750_000_000_000;
    let controlPlaneCalls = 0;
    const fakeFetch = (async () => {
      controlPlaneCalls += 1;
      return new Response(JSON.stringify({ error: "not_found" }), { status: 404 });
    }) as unknown as typeof fetch;

    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_CONTROL_PLANE_URL: "https://control.test",
      DURANGO_CONTROL_PLANE_SECRET: "cp_sec",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    // Repeated hits for the same nonexistent slug only call the control plane ONCE (404 negative cache)
    for (let i = 0; i < 5; i++) {
      const r = await handleWorkerFetch(
        new Request("https://api.andromedus.dev/v1/projects/no-such-slug/stats", {
          headers: { "cf-connecting-ip": "198.51.100.10" },
        }),
        env,
        { fetchImpl: fakeFetch, now: () => nowMs },
      );
      expect(r.status).toBe(404);
    }
    expect(controlPlaneCalls).toBe(1);

    // Flooding 65 distinct unknown slugs from one IP trips the unknown-slug IP rate limit (429)
    let got429 = false;
    for (let i = 0; i < 65; i++) {
      const r = await handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/missing-${i}/stats`, {
          headers: { "cf-connecting-ip": "198.51.100.20" },
        }),
        env,
        { fetchImpl: fakeFetch, now: () => nowMs },
      );
      if (r.status === 429) {
        got429 = true;
        expect(r.headers.get("retry-after")).toBeTruthy();
        break;
      }
    }
    expect(got429).toBe(true);

    // Oversized JSON body rejected with 413 payload_too_large before hitting DO
    const { config, serverKey } = await makeProjectConfig({
      id: "proj_big_body",
      slug: "big-body",
      limits: resolveProjectLimits("free", { maxPayloadBytes: 64 * 1024 }),
    });
    const envWithProj: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      LIVE_DOMAIN: "api.andromedus.dev",
    };
    const oversized = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/big-body/publish", {
        method: "POST",
        headers: {
          Authorization: `Bearer ${serverKey}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ topic: "t", event: "e", payload: "x".repeat(1_200_000) }),
      }),
      envWithProj,
      { now: () => nowMs },
    );
    expect(oversized.status).toBe(413);
  });

  test("serves safe anti-XSS headers on public HTML/SVG storage downloads, disconnects sockets on suspension, and enforces tier JSON caps", async () => {
    resetProjectRateLimits();
    const nowMs = 1_750_000_000_000;
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const { config, serverKey } = await makeProjectConfig({
      id: "proj_wave3",
      slug: "wave3-test",
      isAnonymous: true,
      expiresAt: new Date(nowMs + 3_600_000).toISOString(),
      limits: resolveProjectLimits("free", { maxShards: 1, maxPayloadBytes: 32 * 1024, maxStorageBytes: 25 * 1024 * 1024 }),
    });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
      DURANGO_CONTROL_PLANE_SECRET: "cp_wave3_sec",
      LIVE_DOMAIN: "api.andromedus.dev",
    };

    // Upload a public HTML file and verify anti-XSS headers + attachment disposition on download
    const upRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave3-test/storage/upload?access=public", {
        method: "POST",
        headers: {
          Authorization: `Bearer ${serverKey}`,
          "content-type": "text/html; charset=utf-8",
          "x-andromedus-metadata": JSON.stringify({ filename: "folder/index.html" }),
        },
        body: "<script>alert(1)</script>",
      }),
      env,
      { now: () => nowMs },
    );
    expect(upRes.status).toBe(200);
    const upJson = (await upRes.json()) as { storageId: string };

    const dlRes = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/wave3-test/storage/files/${upJson.storageId}`),
      env,
      { now: () => nowMs },
    );
    expect(dlRes.status).toBe(200);
    expect(dlRes.headers.get("x-content-type-options")).toBe("nosniff");
    expect(dlRes.headers.get("content-security-policy")).toContain("sandbox");
    expect(dlRes.headers.get("content-disposition")).toContain('attachment; filename="index.html"');

    // Tier-accurate JSON body cap: 32 KiB sandbox -> maxJsonBytes = 256 KiB -> 300 KiB rejected with 413
    const tooBigSandbox = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave3-test/publish", {
        method: "POST",
        headers: { Authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({ topic: "t", event: "e", payload: "a".repeat(300_000) }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(tooBigSandbox.status).toBe(413);

    // Internal disconnect endpoint marks hub suspended and reports success
    const discRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/disconnect", {
        method: "POST",
        headers: {
          "x-control-plane-secret": "cp_wave3_sec",
          "content-type": "application/json",
        },
        body: JSON.stringify({ projectId: "proj_wave3", slug: "wave3-test", maxShards: 1, suspend: true }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(discRes.status).toBe(200);
    expect(await discRes.json()).toMatchObject({ ok: true, projectId: "proj_wave3", totalHubs: 1 });
    const inst = mockNs.getInstance("proj:proj_wave3:hub:global");
    expect(inst.core.getRuntimeContext().status).toBe("suspended");
  });

  test("collapses IPv6 /64 subnet addresses into one bucket for unknown-slug rate limiting", async () => {
    resetProjectRateLimits();
    const mockNs = createMockLiveHubNamespace();
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: "[]",
    };
    const nowMs = 1_750_000_000_000;

    // 60 unknown-slug hits from 60 different lower-64-bit IPv6 addresses in the same /64
    for (let i = 0; i < 60; i += 1) {
      const res = await handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/missing-${i}/stats`, {
          headers: { "cf-connecting-ip": `2001:db8:cafe:1234::${(i + 1).toString(16)}` },
        }),
        env,
        { now: () => nowMs },
      );
      expect(res.status).toBe(404);
    }

    // 61st hit from yet another host in the same /64 is rate-limited
    const blocked = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/missing-61/stats", {
        headers: { "cf-connecting-ip": "2001:db8:cafe:1234:ffff:eeee:dddd:cccc" },
      }),
      env,
      { now: () => nowMs },
    );
    expect(blocked.status).toBe(429);

    // A different /64 subnet is unaffected
    const otherSubnet = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/missing-other/stats", {
        headers: { "cf-connecting-ip": "2001:db8:cafe:9999::1" },
      }),
      env,
      { now: () => nowMs },
    );
    expect(otherSubnet.status).toBe(404);
  });

  test("Wave 4: edge pre-DO upload/callback auth, post-auth rate limiting, malformed URI 404, positive-cache bypass, anonymous maxShards=1, and suspended internal proxy", async () => {
    resetProjectRateLimits();
    invalidateProjectConfig();
    const nowMs = 1_750_000_000_000;
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const { config: anonConfig, serverKey: anonKey } = await makeProjectConfig({
      id: "proj_wave4_anon",
      slug: "wave4-anon",
      isAnonymous: true,
      expiresAt: new Date(nowMs + 3_600_000).toISOString(),
      limits: resolveProjectLimits("pro", { maxShards: 16 }),
    });
    const { config: suspConfig } = await makeProjectConfig({
      id: "proj_wave4_susp",
      slug: "wave4-susp",
      status: "suspended",
    });

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_CONTROL_PLANE_SECRET: "cp_wave4_secret",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([anonConfig, suspConfig]),
    };

    // 1. Unauthenticated POST /storage/upload rejected with 401 BEFORE waking any DO
    const unauthUpload = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave4-anon/storage/upload", {
        method: "POST",
        headers: { "content-type": "application/octet-stream" },
        body: new Uint8Array(128),
      }),
      env,
      { now: () => nowMs },
    );
    expect(unauthUpload.status).toBe(401);
    expect(mockNs.instances.size).toBe(0);

    // 2. Unauthenticated POST /workflows/:id/callback/:stepName rejected with 401 BEFORE waking DO
    const unauthCallback = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave4-anon/workflows/wf1/callback/step1", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ok: true }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(unauthCallback.status).toBe(401);
    expect(mockNs.instances.size).toBe(0);

    // 3. Per-project rate limit runs AFTER auth: 350 unauthenticated 401 floods do NOT lock out authenticated requests
    for (let i = 0; i < 350; i++) {
      const res = await handleWorkerFetch(
        new Request("https://api.andromedus.dev/v1/projects/wave4-anon/stats"),
        env,
        { now: () => nowMs },
      );
      expect(res.status).toBe(401);
    }
    const authedStats = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave4-anon/stats", {
        headers: { Authorization: `Bearer ${anonKey}` },
      }),
      env,
      { now: () => nowMs },
    );
    expect(authedStats.status).toBe(200);
    const statsJson = (await authedStats.json()) as { limits: { maxShards: number } };
    // Anonymous sandbox clamps maxShards to 1 even when static/control-plane config had maxShards=16
    expect(statsJson.limits.maxShards).toBe(1);

    // 4. Positive-cached known project is NOT blocked by unknown-slug flood from the same IP
    const sharedIp = "198.51.100.42";
    for (let i = 0; i < 65; i++) {
      await handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/nonexistent-${i}/stats`, {
          headers: { "cf-connecting-ip": sharedIp },
        }),
        env,
        { now: () => nowMs },
      );
    }
    const cachedKnown = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave4-anon/stats", {
        headers: { Authorization: `Bearer ${anonKey}`, "cf-connecting-ip": sharedIp },
      }),
      env,
      { now: () => nowMs },
    );
    expect(cachedKnown.status).toBe(200);

    // 5. Malformed percent-encoding returns 404 (not 500 URIError)
    const badUri1 = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/%E0%A4%A/stats"),
      env,
      { now: () => nowMs },
    );
    expect(badUri1.status).toBe(404);
    const badUri2 = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave4-anon/storage/files/%E0%A4%A", {
        headers: { Authorization: `Bearer ${anonKey}` },
      }),
      env,
      { now: () => nowMs },
    );
    expect(badUri2.status).toBe(404);

    // 6. POST /invalidate caps topics.length to 100
    const tooManyTopics = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave4-anon/invalidate", {
        method: "POST",
        headers: { Authorization: `Bearer ${anonKey}`, "content-type": "application/json" },
        body: JSON.stringify({ topics: Array.from({ length: 101 }, (_, i) => `t:${i}`) }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(tooManyTopics.status).toBe(400);

    // 7. Suspended internal proxy rejects mutating requests with 403 project_suspended, allows read-only GET/query
    const suspGet = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/wave4-susp/stats", {
        headers: { "x-control-plane-secret": "cp_wave4_secret" },
      }),
      env,
      { now: () => nowMs },
    );
    expect(suspGet.status).toBe(200);

    const suspMutate = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/wave4-susp/db/mutate", {
        method: "POST",
        headers: { "x-control-plane-secret": "cp_wave4_secret", "content-type": "application/json" },
        body: JSON.stringify({ statements: [{ sql: "DELETE FROM todos" }] }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(suspMutate.status).toBe(403);
    expect(await suspMutate.json()).toMatchObject({ error: "project_suspended" });

    // 8. Signed upload URL caps DO body read at claims.maxBytes (413)
    const signRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave4-anon/storage/upload-url", {
        method: "POST",
        headers: { Authorization: `Bearer ${anonKey}`, "content-type": "application/json" },
        body: JSON.stringify({ contentType: "text/plain", maxBytes: 16 }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(signRes.status).toBe(200);
    const { uploadUrl } = (await signRes.json()) as { uploadUrl: string };
    const overMaxUpload = await handleWorkerFetch(
      new Request(uploadUrl, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: "x".repeat(64),
      }),
      env,
      { now: () => nowMs },
    );
    expect(overMaxUpload.status).toBe(413);
  });

  test("Wave 5: hub-scopes single-use signed upload tokens across shards and splits positive/negative project config caches", async () => {
    invalidateProjectConfig();
    resetProjectRateLimits();

    const serverKey = "dl_sk_test_wave5";
    const signingKey = "test-wave5-hmac";
    const projectCfg: LiveProjectConfig = {
      id: "proj_wave5",
      slug: "wave5-sharded",
      status: "active",
      tier: "free",
      limits: resolveProjectLimits("free", { maxShards: 4 }),
      allowedOrigins: ["*"],
      authConfig: { mode: "hs256", allowAnonymous: true },
      signingSecret: signingKey,
      shardConfig: { strategy: "manual", shardCount: 4 },
      apiKeys: [{ id: "k_srv", role: "server", keyHash: await sha256Hex(serverKey) }],
    };

    const nowMs = 1_750_000_000_000;
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([projectCfg]),
    };

    // 1. Mint a signed upload URL on shard-1 -> includes &hub=shard-1
    const signShard1 = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave5-sharded/storage/upload-url?hub=shard-1", {
        method: "POST",
        headers: { Authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({ contentType: "text/plain", maxBytes: 1024 }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(signShard1.status).toBe(200);
    const { uploadUrl, token } = (await signShard1.json()) as { uploadUrl: string; token: string };
    expect(uploadUrl).toContain("&hub=shard-1");

    // Cross-shard replay to shard-0 and global MUST be rejected with 401 at edge before touching those shards
    const replayShard0 = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/wave5-sharded/storage/upload?token=${encodeURIComponent(token)}&hub=shard-0`, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: "hi",
      }),
      env,
      { now: () => nowMs },
    );
    expect(replayShard0.status).toBe(401);
    expect(mockNs.instances.has("proj:proj_wave5:hub:shard-0")).toBe(false);

    const replayGlobal = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/wave5-sharded/storage/upload?token=${encodeURIComponent(token)}`, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: "hi",
      }),
      env,
      { now: () => nowMs },
    );
    expect(replayGlobal.status).toBe(401);
    expect(mockNs.instances.has("proj:proj_wave5:hub:global")).toBe(false);

    // Valid upload to shard-1 succeeds once, and second replay on shard-1 fails with 401 (single-use)
    const okUpload = await handleWorkerFetch(
      new Request(uploadUrl, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: "hello shard-1",
      }),
      env,
      { now: () => nowMs },
    );
    expect(okUpload.status).toBe(200);
    const replaySameShard = await handleWorkerFetch(
      new Request(uploadUrl, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: "replay",
      }),
      env,
      { now: () => nowMs },
    );
    expect(replaySameShard.status).toBe(401);

    // Backward-compatible pre-rollout token (omitting `hub`) works on "global" and is rejected on "shard-2"
    const legacyToken = await signHmacToken(
      { kind: "upload", jti: "legacy-jti-1", projectId: "proj_wave5", maxBytes: 1024, exp: nowMs + 60_000 },
      signingKey,
    );
    const legacyWrongShard = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/wave5-sharded/storage/upload?token=${encodeURIComponent(legacyToken)}&hub=shard-2`, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: "no",
      }),
      env,
      { now: () => nowMs },
    );
    expect(legacyWrongShard.status).toBe(401);
    const legacyGlobal = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/wave5-sharded/storage/upload?token=${encodeURIComponent(legacyToken)}`, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: "yes-global",
      }),
      env,
      { now: () => nowMs },
    );
    expect(legacyGlobal.status).toBe(200);

    // 2. Split positive/negative config cache: 5,100 distributed 404 lookups do NOT evict cached valid projects
    invalidateProjectConfig();
    let cpCalls = 0;
    const cpFetch = (async (input: RequestInfo | URL) => {
      cpCalls += 1;
      const urlStr = String(input);
      if (urlStr.endsWith("/good-proj")) {
        return Response.json({ project: { ...projectCfg, slug: "good-proj" } });
      }
      return new Response("not found", { status: 404 });
    }) as unknown as typeof fetch;
    const cpEnv = {
      DURANGO_CONTROL_PLANE_URL: "https://cp.example.com",
      DURANGO_LIVE_CONTROL_SECRET: "sec",
    };

    const first = await getProjectConfig("good-proj", cpEnv, { fetchImpl: cpFetch, now: () => nowMs });
    expect(first?.slug).toBe("good-proj");
    expect(cpCalls).toBe(1);

    // Flood 5,100 unique unknown slugs (exceeding 5,000 negative cache capacity)
    for (let i = 0; i < 5_100; i++) {
      const miss = await getProjectConfig(`missing-slug-${i}`, cpEnv, { fetchImpl: cpFetch, now: () => nowMs });
      expect(miss).toBeNull();
    }

    // Valid project MUST still be served from positiveConfigCache with 0 extra control-plane calls!
    const callsBeforeHit = cpCalls;
    expect(getCachedProjectConfig("good-proj", nowMs)?.slug).toBe("good-proj");
    const cachedAgain = await getProjectConfig("good-proj", cpEnv, { fetchImpl: cpFetch, now: () => nowMs });
    expect(cachedAgain?.slug).toBe("good-proj");
    expect(cpCalls).toBe(callsBeforeHit);
  });

  test("Wave 6: restores internal dashboard RPC routes with bounded shard routing, enforces per-project public download rate limit + query stripping, and scopes signed download tokens to hub", async () => {
    resetProjectRateLimits();
    invalidateProjectConfig();
    const nowMs = 1_750_000_000_000;
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const { config: projCfg, serverKey } = await makeProjectConfig({
      id: "proj_wave6",
      slug: "wave6-app",
      tier: "free",
      isAnonymous: false,
      limits: {
        maxConnectionsPerProject: 50,
        monthlyEvents: 100_000,
        maxPayloadBytes: 64 * 1024,
        maxTopicsPerSocket: 32,
        maxRingEventsPerTopic: 100,
        maxPendingJobs: 250,
        maxShards: 4,
        maxStorageBytes: 1024 * 1024,
      },
      shardConfig: { strategy: "auto", shardCount: 4 },
    });
    const { config: sandboxCfg, serverKey: sbServerKey } = await makeProjectConfig({
      id: "proj_wave6_sb",
      slug: "wave6-sb",
      expiresAt: new Date(nowMs + 3_600_000).toISOString(),
      tier: "free",
      isAnonymous: true,
      limits: {
        maxConnectionsPerProject: 15,
        monthlyEvents: 25_000,
        maxPayloadBytes: 32 * 1024,
        maxTopicsPerSocket: 16,
        maxRingEventsPerTopic: 50,
        maxPendingJobs: 25,
        maxShards: 1,
        maxStorageBytes: 1024 * 1024,
      },
      shardConfig: { strategy: "manual", shardCount: 1 },
    });

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_CONTROL_PLANE_SECRET: "cp_wave6_sec",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([projCfg, sandboxCfg]),
    };

    // 1. H3: Internal dashboard RPC routes (/snapshots/restore, /queues/dlq/*, /jobs/cancel, /jobs/list, /workflows/*) are allowlisted and route to bounded shards
    const wfCreate = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave6-app/workflows/create", {
        method: "POST",
        headers: { Authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({ id: "wf-shard-test", name: "demo", params: {} }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(wfCreate.status).toBe(200);

    // Pause and resume via RPC paths on internal dashboard proxy (without passing ?hub=) -> routes to wf:wf-shard-test bounded shard!
    const pauseRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/wave6-app/workflows/pause", {
        method: "POST",
        headers: { "x-control-plane-secret": "cp_wave6_sec", "content-type": "application/json" },
        body: JSON.stringify({ id: "wf-shard-test" }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(pauseRes.status).toBe(200);

    const resumeRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/wave6-app/workflows/resume", {
        method: "POST",
        headers: { "x-control-plane-secret": "cp_wave6_sec", "content-type": "application/json" },
        body: JSON.stringify({ id: "wf-shard-test" }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(resumeRes.status).toBe(200);

    const jobsListRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/wave6-app/jobs/list", {
        method: "POST",
        headers: { "x-control-plane-secret": "cp_wave6_sec", "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
      env,
      { now: () => nowMs },
    );
    expect(jobsListRes.status).toBe(200);

    const snapCreate = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/wave6-app/snapshots/create", {
        method: "POST",
        headers: { "x-control-plane-secret": "cp_wave6_sec", "content-type": "application/json" },
        body: JSON.stringify({ label: "v1" }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(snapCreate.status).toBe(200);
    const snapJson = (await snapCreate.json()) as { id: string };

    const snapRestore = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/wave6-app/snapshots/restore", {
        method: "POST",
        headers: { "x-control-plane-secret": "cp_wave6_sec", "content-type": "application/json" },
        body: JSON.stringify({ snapshotId: snapJson.id }),
      }),
      env,
      { now: () => nowMs },
    );
    expect(snapRestore.status).toBe(200);

    // 2. M3: Sharded signed download URL includes &hub=shard-1 and rejects mismatched hub at Worker edge
    const shardUp = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave6-app/storage/upload?hub=shard-1", {
        method: "POST",
        headers: { Authorization: `Bearer ${serverKey}`, "content-type": "text/plain" },
        body: "sharded-secret-file",
      }),
      env,
      { now: () => nowMs },
    );
    expect(shardUp.status).toBe(200);
    const shardFile = (await shardUp.json()) as { storageId: string };

    const signedUrlRes = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/wave6-app/storage/files/${shardFile.storageId}/url?hub=shard-1`, {
        method: "POST",
        headers: { Authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
      env,
      { now: () => nowMs },
    );
    expect(signedUrlRes.status).toBe(200);
    const signedUrlJson = (await signedUrlRes.json()) as { url: string; token: string };
    expect(signedUrlJson.url).toContain("hub=shard-1");

    // Downloading on the correct shard succeeds
    const dlRightShard = await handleWorkerFetch(new Request(signedUrlJson.url), env, { now: () => nowMs });
    expect(dlRightShard.status).toBe(200);
    expect(await dlRightShard.text()).toBe("sharded-secret-file");

    // Replaying token against a different shard is rejected at edge with 401
    const dlWrongShard = await handleWorkerFetch(
      new Request(
        `https://api.andromedus.dev/v1/projects/wave6-app/storage/files/${shardFile.storageId}?token=${encodeURIComponent(signedUrlJson.token)}&hub=shard-2`,
      ),
      env,
      { now: () => nowMs },
    );
    expect(dlWrongShard.status).toBe(401);

    // 3. M2: Per-project public download rate limit stops distributed multi-IP abuse without starving authed traffic
    const pubUp = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave6-sb/storage/upload?access=public", {
        method: "POST",
        headers: { Authorization: `Bearer ${sbServerKey}`, "content-type": "text/plain" },
        body: "public-asset",
      }),
      env,
      { now: () => nowMs },
    );
    expect(pubUp.status).toBe(200);
    const pubFile = (await pubUp.json()) as { storageId: string };

    // 600 hits across 6 distinct IPs (100/IP < 300/IP limit) exhausts the 600/min sandbox per-project public download bucket
    for (let i = 0; i < 600; i++) {
      const ip = `203.0.113.${(i % 6) + 1}`;
      const r = await handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/wave6-sb/storage/files/${pubFile.storageId}?r=${i}`, {
          headers: { "cf-connecting-ip": ip },
        }),
        env,
        { now: () => nowMs },
      );
      expect(r.status).toBe(200);
    }
    const blockedPub = await handleWorkerFetch(
      new Request(`https://api.andromedus.dev/v1/projects/wave6-sb/storage/files/${pubFile.storageId}?r=601`, {
        headers: { "cf-connecting-ip": "203.0.113.99" },
      }),
      env,
      { now: () => nowMs },
    );
    expect(blockedPub.status).toBe(429);

    // Authenticated server API on the same sandbox is completely unaffected by the public download flood!
    const authedStats = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/wave6-sb/stats", {
        headers: { Authorization: `Bearer ${sbServerKey}` },
      }),
      env,
      { now: () => nowMs },
    );
    expect(authedStats.status).toBe(200);
  });
});

async function externalWorkflowFixture() {
  const ns = createMockLiveHubNamespace({
    fetchImpl: (async () => Response.json({ accepted: true })) as unknown as typeof fetch,
  });
  const { config, serverKey } = await makeProjectConfig({
    tier: "pro",
    limits: resolveProjectLimits("pro", { maxShards: 4 }),
  });
  const env: LiveEnv = {
    LIVE_HUB: ns.namespace,
    LIVE_DOMAIN: "api.andromedus.dev",
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
  };
  const post = (path: string, body: unknown, token?: string) =>
    handleWorkerFetch(new Request("https://api.andromedus.dev/v1/projects/acme/workflows/" + path, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(token ? { "x-andromedus-callback-token": token } : { authorization: "Bearer " + serverKey }),
      },
      body: JSON.stringify(body),
    }), env);
  return { post, config };
}

test("external workflow dispatch and callbacks stay on the selected hub across duplicate IDs", async () => {
  const { post } = await externalWorkflowFixture();
  const id = "shared-instance";
  const stepName = "render";
  const start = async (route: Record<string, string>) => {
    expect((await post("create", { id, name: "render-movie", ...route })).status).toBe(200);
    const dispatch = await post(id + "/dispatch-external", {
      stepName, url: "https://compute.example.com/render", ...route,
    });
    expect(dispatch.status).toBe(200);
    return (await dispatch.json() as { callbackToken: string }).callbackToken;
  };
  const globalToken = await start({ hub: "global" });
  const tenant = { shardKey: "tenant-A" };
  await start(tenant);
  const callback = id + "/callback/" + stepName;
  const complete = await post(callback + "?hub=shard-0", { ok: true, output: 1, ...tenant }, globalToken);
  expect(complete.status).toBe(200);
  expect(await (await post("get", { id, hub: "global" })).json()).toMatchObject({
    instance: { steps: [{ output: 1, status: "completed" }] },
  });
  expect((await post(callback, { ok: true, ...tenant }, globalToken)).status).toBe(409);
  expect((await post(callback, { ok: true, ...tenant })).status).toBe(200);
});

test("callbacks issued before hub binding keep the original workflow ID route", async () => {
  const { post, config } = await externalWorkflowFixture();
  const id = "old-instance";
  const stepName = "render";
  const legacy = await signHmacToken({
    kind: "workflow_callback", projectId: config.id, workflowId: id, stepName, attempt: 1, exp: Date.now() + 60_000,
  }, config.signingSecret);
  expect((await post("create", { id, name: "render-movie" })).status).toBe(200);
  expect((await post(id + "/dispatch-external", { stepName, url: "https://compute.example.com/render" })).status).toBe(200);
  expect((await post(id + "/callback/render", { ok: true, hub: "global" }, legacy)).status).toBe(200);
});

describe("Phase 1 primitives: unmetered static tenants, inline JWKS, scoped topic claims, ephemeral & batch publish", () => {
  test("only static project JSON honors unmetered=true; remote control plane cannot self-grant unmetered", async () => {
    invalidateProjectConfig();
    resetProjectRateLimits();
    const rawProject = {
      id: "proj_unmetered_check",
      slug: "trusted-static",
      status: "active",
      tier: "free",
      ownerId: "owner_1",
      usageMode: "enforce",
      unmetered: true,
      allowedOrigins: ["*"],
      authConfig: {
        mode: "jwks",
        jwks: { keys: [{ kty: "OKP", crv: "Ed25519", x: "test", kid: "k1" }] },
        scopedTopicPrefixes: ["org:", "thread:"],
        allowAnonymous: false,
      },
      signingSecret: "sec",
      shardConfig: { strategy: "auto", shardCount: 4 },
      apiKeys: [{ id: "k_srv", role: "server", keyHash: await sha256Hex("sec_unmetered") }],
    };

    const staticCfg = await getProjectConfig("trusted-static", {
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([rawProject]),
    });
    expect(staticCfg).not.toBeNull();
    expect(staticCfg!.unmetered).toBe(true);
    expect(staticCfg!.account).toBeUndefined();
    expect(staticCfg!.authConfig.jwks?.keys).toHaveLength(1);
    expect(staticCfg!.authConfig.scopedTopicPrefixes).toEqual(["org:", "thread:"]);

    const rtCtx = buildRuntimeContext(staticCfg!, "global");
    expect(rtCtx.unmetered).toBe(true);
    expect(rtCtx.account).toBeUndefined();
    expect(rtCtx.authConfig.scopedTopicPrefixes).toEqual(["org:", "thread:"]);

    // Remote control plane returning unmetered: true MUST NOT grant unmetered
    invalidateProjectConfig();
    const remoteCfg = await getProjectConfig(
      "remote-untrusted",
      { DURANGO_CONTROL_PLANE_URL: "https://cp.example.com", DURANGO_LIVE_CONTROL_SECRET: "cp_sec" },
      {
        fetchImpl: (async () =>
          Response.json({
            project: { ...rawProject, id: "proj_remote_1", slug: "remote-untrusted" },
          })) as unknown as typeof fetch,
      },
    );
    expect(remoteCfg).not.toBeNull();
    expect(remoteCfg!.unmetered).toBeUndefined();
    expect(remoteCfg!.account?.owner).toBe("owner_1");
  });

  test("unmetered static project bypasses router rate limits, verifies inline EdDSA JWKS with zero HTTP fetches, and fans out POST /publish/batch", async () => {
    invalidateProjectConfig();
    resetProjectRateLimits();

    const edPair = (await crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
    const edJwk = { ...(await crypto.subtle.exportKey("jwk", edPair.publicKey)), kid: "ed-static-1", use: "sig", alg: "EdDSA" };

    const nowMs = 1_750_000_000_000;
    const nowSec = Math.floor(nowMs / 1000);
    const mockNs = createMockLiveHubNamespace({ now: () => nowMs });
    const serverKey = "and_sec_phase1_static";
    const pubKey = "and_pk_phase1_static";

    const staticProject = {
      id: "proj_p1_static",
      slug: "p1-static",
      status: "active",
      tier: "free",
      unmetered: true,
      limits: resolveProjectLimits("free", { maxShards: 4, monthlyEvents: 2, maxConnectionsPerProject: 1 }),
      allowedOrigins: ["*"],
      authConfig: {
        mode: "jwks",
        jwks: { keys: [edJwk] },
        scopedTopicPrefixes: ["thread:", "org:"],
        allowAnonymous: false,
      },
      signingSecret: "",
      shardConfig: { strategy: "auto", shardCount: 4 },
      apiKeys: [
        { id: "k_srv", role: "server", keyHash: await sha256Hex(serverKey) },
        { id: "k_pk", role: "publishable", keyHash: await sha256Hex(pubKey) },
      ],
    };

    const env: LiveEnv = {
      LIVE_HUB: mockNs.namespace,
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([staticProject]),
    };

    let fetchCalls = 0;
    const forbiddenFetch = (async () => {
      fetchCalls += 1;
      throw new Error("Unexpected outbound fetch");
    }) as unknown as typeof fetch;

    // 1. Unmetered bypasses free-tier 1,200/min router rate limit AND monthlyEvents=2 cap
    for (let i = 0; i < 1_205; i++) {
      const res = await handleWorkerFetch(
        new Request("https://api.andromedus.dev/v1/projects/p1-static/publish", {
          method: "POST",
          headers: { authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
          body: JSON.stringify({ topic: "thread:t1", event: "token", payload: { i }, ephemeral: true }),
        }),
        env,
        { now: () => nowMs, fetchImpl: forbiddenFetch },
      );
      expect(res.status).toBe(200);
      if (i === 0 || i === 1_204) {
        expect(await res.json()).toEqual({ seq: 0, delivered: 0 });
      }
    }

    // 2. Verify inline EdDSA JWT on WS upgrade with zero outbound fetches
    const enc = new TextEncoder();
    const headerB64 = Buffer.from(JSON.stringify({ alg: "EdDSA", typ: "JWT", kid: "ed-static-1" })).toString("base64url");
    const payloadB64 = Buffer.from(
      JSON.stringify({ sub: "u_ed1", topics: ["thread:t1"], exp: nowSec + 600 }),
    ).toString("base64url");
    const sig = new Uint8Array(await crypto.subtle.sign({ name: "Ed25519" }, edPair.privateKey, enc.encode(`${headerB64}.${payloadB64}`)));
    const edJwt = `${headerB64}.${payloadB64}.${Buffer.from(sig).toString("base64url")}`;

    const wsUpgrade = await handleWorkerFetch(
      new Request(
        `https://api.andromedus.dev/v1/projects/p1-static/ws?publishableKey=${encodeURIComponent(pubKey)}&token=${encodeURIComponent(edJwt)}&hub=shard-0`,
        { headers: { upgrade: "websocket" } },
      ),
      env,
      { now: () => nowMs, fetchImpl: forbiddenFetch },
    );
    expect(wsUpgrade.status).toBe(200);
    const wsUpgradeBody = (await wsUpgrade.json()) as { hello: { type: string; user: { id: string } } };
    expect(wsUpgradeBody.hello.type).toBe("hello");
    expect(wsUpgradeBody.hello.user.id).toBe("u_ed1");
    expect(fetchCalls).toBe(0);

    // Second WS upgrade bypasses maxConnectionsPerProject=1 because unmetered=true
    const wsUpgrade2 = await handleWorkerFetch(
      new Request(
        `https://api.andromedus.dev/v1/projects/p1-static/ws?publishableKey=${encodeURIComponent(pubKey)}&token=${encodeURIComponent(edJwt)}&hub=shard-0`,
        { headers: { upgrade: "websocket" } },
      ),
      env,
      { now: () => nowMs, fetchImpl: forbiddenFetch },
    );
    expect(wsUpgrade2.status).toBe(200);
    expect(fetchCalls).toBe(0);

    // 3. POST /publish/batch fans out across explicit hubs & shardKeys, preserves order, supports ephemeral + durable
    const batchRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/p1-static/publish/batch", {
        method: "POST",
        headers: { authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({
          items: [
            { topic: "thread:a", event: "delta", payload: { idx: 0 }, ephemeral: true, hub: "shard-0" },
            { topic: "thread:b", event: "saved", payload: { idx: 1 }, ephemeral: false, hub: "shard-1" },
            { topic: "thread:c", event: "delta", payload: { idx: 2 }, ephemeral: true, shardKey: "org_42" },
            { topic: "thread:d", event: "saved", payload: { idx: 3 }, hub: "shard-0" },
          ],
        }),
      }),
      env,
      { now: () => nowMs, fetchImpl: forbiddenFetch },
    );
    expect(batchRes.status).toBe(200);
    const batchJson = (await batchRes.json()) as {
      results: Array<{ seq: number; delivered: number }>;
      delivered: number;
    };
    expect(batchJson.results).toHaveLength(4);
    expect(batchJson.results[0]!.seq).toBe(0);
    expect(batchJson.results[1]!.seq).toBeGreaterThan(0);
    expect(batchJson.results[2]!.seq).toBe(0);
    expect(batchJson.results[3]!.seq).toBeGreaterThan(0);
    expect(batchJson.delivered).toBe(0);

    // Rejects > 100 items
    const tooMany = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/projects/p1-static/publish/batch", {
        method: "POST",
        headers: { authorization: `Bearer ${serverKey}`, "content-type": "application/json" },
        body: JSON.stringify({
          items: Array.from({ length: 101 }, (_, i) => ({ topic: `t:${i}`, event: "e", ephemeral: true })),
        }),
      }),
      env,
      { now: () => nowMs, fetchImpl: forbiddenFetch },
    );
    expect(tooMany.status).toBe(400);
  });
});

test("recovery routes require a current server key even for open projects", async () => {
  const { config, pubKey, serverKey } = await makeProjectConfig({
    allowedOrigins: ["*"],
    authConfig: { mode:"open", jwksUrl:null, issuer:null, audience:null, allowAnonymous:true },
  });
  const deploy = "and_dp_" + "f".repeat(64);
  config.deployKeys = [{id:"deployment",role:"deploy",keyHash:await sha256Hex(deploy),expiresAt:new Date(Date.now()+3600000).toISOString()}];
  const env: LiveEnv = {
    LIVE_HUB: createMockLiveHubNamespace().namespace,
    LIVE_DOMAIN: "api.andromedus.dev",
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]),
  };
  const call = (key:string) => handleWorkerFetch(new Request("https://api.andromedus.dev/v1/projects/acme/recovery", {
    method:"POST",
    headers:{ authorization:"Bearer " + key, "content-type":"application/json" },
    body:JSON.stringify({action:"status"}),
  }), env);
  expect((await call(pubKey)).status).toBe(401);
  expect((await call(deploy)).status).toBe(401);
  expect(await (await call(serverKey)).json()).toMatchObject({project:"acme",schedule:null,history:[]});
});

describe("key creation with a warm edge cache", () => {
  const secret = () => "and_sec_" + crypto.randomUUID().replaceAll("-", "");
  const publishable = () => "and_pub_" + crypto.randomUUID().replaceAll("-", "");

  async function warm() {
    resetProjectRateLimits();
    const { config, serverKey } = await makeProjectConfig();
    const env: LiveEnv = {
      LIVE_HUB: createMockLiveHubNamespace().namespace,
      DURANGO_CONTROL_PLANE_URL: "https://andromedus.dev",
      DURANGO_LIVE_CONTROL_SECRET: "control",
    };
    let calls = 0;
    let offline = false;
    const deps = { fetchImpl: (async () => {
      calls++;
      return offline ? new Response(null, {status:503}) : Response.json(config);
    }) as unknown as typeof fetch };
    const send = (path: string, init: RequestInit) =>
      handleWorkerFetch(new Request("https://example.org/v1/projects/acme/" + path, init), env, deps);
    const token = (key: string) => send("tokens", {
      method:"POST", headers:{authorization:"Bearer " + key, "content-type":"application/json"},
      body: JSON.stringify({user:{id:"demo"}}),
    });
    const add = async (key: string, role: "server" | "publishable") => {
      config.apiKeys.push({id:crypto.randomUUID(), role, keyHash:await sha256Hex(key)});
    };
    expect((await token(serverKey)).status).toBe(200);
    expect(calls).toBe(1);
    return { token, send, add, config, calls: () => calls, offline: () => { offline = true; } };
  }

  test("new server key works on first use and only the miss makes a lookup", async () => {
    const h = await warm();
    const key = secret();
    await h.add(key, "server");
    expect((await h.token(key)).status).toBe(200);
    expect((await h.token(key)).status).toBe(200);
    expect(h.calls()).toBe(2);
  });

  test("publishable key rotation covers socket protocols and HTTP without conferring server privileges", async () => {
    const h = await warm();
    h.config.authConfig.allowAnonymous = true;
    const pk = publishable();
    await h.add(pk, "publishable");
    const ws = await h.send("ws", {headers:{upgrade:"websocket",
      "sec-websocket-protocol": WS_SUBPROTOCOL_V1 + ", " + WS_SUBPROTOCOL_PK_PREFIX + pk}});
    expect(ws.status).toBe(200);
    expect((await h.token(pk)).status).toBe(401);
    const next = publishable();
    await h.add(next, "publishable");
    const res = await h.send("fn/query", {method:"POST",headers:{"x-andromedus-publishable-key":next},
      body:JSON.stringify({path:"board:get",args:{}})});
    expect(res.status).not.toBe(401);
    expect(h.calls()).toBe(3);
  });

  test("fresh status, project and origin checks precede dispatch", async () => {
    for (const change of ["status", "id", "origin"]) {
      invalidateProjectConfig();
      const h = await warm();
      const key = secret();
      await h.add(key, "server");
      if (change === "status") h.config.status = "suspended";
      if (change === "id") h.config.id = "different";
      if (change === "origin") h.config.allowedOrigins = ["https://other.example.org"];
      const r = await h.send("tokens", { method:"POST",headers:{authorization:"Bearer "+key,
        origin:"https://app.acme.io"},body:JSON.stringify({user:{id:"demo"}})});
      expect(r.status).toBe(change === "id" ? 401 : 403);
    }
  });

  test("malformed credentials stay local and refresh traffic is bounded", async () => {
    const h = await warm();
    expect((await h.token("not-a-key")).status).toBe(401);
    expect(h.calls()).toBe(1);
    for (let i=0; i<25; i++) expect((await h.token(secret())).status).toBe(401);
    expect(h.calls()).toBe(13);
    resetProjectRateLimits();
  });

  test("failed refresh is unavailable and never authorizes the missing key", async () => {
    const h = await warm();
    h.offline();
    expect((await h.token(secret())).status).toBe(503);
    expect(h.calls()).toBe(2);
  });
});

test("server-issued stream sessions are pinned to one configured hub, project and purpose", async () => {
  const acme = await makeProjectConfig({
    shardConfig: { strategy: "manual", shardCount: 2, locationHint: "oc" },
    limits: resolveProjectLimits("free", { maxShards: 4, maxConnectionsPerProject: 1 }),
  });
  const mock = createMockLiveHubNamespace();
  const hints: unknown[] = [];
  const env: LiveEnv = {
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([acme.config]),
    LIVE_HUB: {
      ...mock.namespace,
      get(id: DurableObjectId, opts?: {locationHint?: string}) {
        hints.push(opts?.locationHint);
        return mock.namespace.get(id);
      },
    } as DurableObjectNamespace,
  };
  const base = "https://live.durango.sh/v1/projects/acme";
  const issue = (overrides = {}, key = acme.serverKey) => handleWorkerFetch(new Request(base + "/stream-sessions", {
    method: "POST",
    headers: { authorization: "Bearer " + key, "content-type": "application/json" },
    body: JSON.stringify({ hub: "shard-1", locationHint: "wnam", room: "r", userId: "alice", ...overrides }),
  }), env);
  expect((await issue({}, acme.pubKey)).status).toBe(401);
  for (const overrides of [{hub:"shard-2"},{hub:"shard-01"},{hub:"global"},{locationHint:"moon"},
    {userId:"amu_fake"},{room:"r:other"},{expiresInSeconds:901}])
    expect((await issue(overrides)).status).toBe(400);
  const response = await issue({topics:["other"],user:{id:"bob"}});
  expect(response.status).toBe(200);
  const {token, expiresAt} = await response.json() as {token:string;expiresAt:number};
  const config = {...acme.config, projectId: acme.config.id};
  for (const opts of [{},{scopedRealtime:true},{streamUpgrade:true,scopedRealtime:true}])
    await expect(verifyJwt(token,config,opts)).rejects.toThrow();
  await expect(verifyJwt(token,{...config,projectId:"elsewhere"},{streamUpgrade:true})).rejects.toThrow();
  await expect(verifyJwt(token,config,{streamUpgrade:true,nowSec:expiresAt/1000})).rejects.toThrow();
  const upgrade = (hub: string) => handleWorkerFetch(new Request(base+"/ws?hub="+hub,{
    headers: {upgrade:"websocket",origin:"https://app.acme.io",
      "sec-websocket-protocol":`${WS_SUBPROTOCOL_V1}, ${WS_SUBPROTOCOL_PK_PREFIX}${acme.pubKey}, ${WS_SUBPROTOCOL_AUTH_PREFIX}${token}`},
  }),env);
  expect((await upgrade("shard-0")).status).toBe(403);
  expect((await upgrade("shard-1")).status).toBe(200);
  expect(hints).toEqual(["wnam"]);
  expect((await upgrade("shard-1")).status).toBe(429);
  const inst = [...mock.instances.values()][0]!;
  const ws = inst.sockets[0]!;
  expect(ws.getAttachment()?.user).toMatchObject({id:"alice",claims:{topics:["auth:stream:locked:r"]}});
  for (const msg of [
    {type:"auth",token}, {type:"subscribe",topic:"public"},{type:"subscribe",topic:"auth:stream:locked:other"},
    {type:"presence",topic:"auth:stream:locked:r",data:{}},
  ]) {
    await inst.core.onMessage(ws,JSON.stringify(msg));
    expect(JSON.parse(ws.sent.at(-1)!)).toMatchObject({type:"error",code:"forbidden"});
  }
  await inst.core.onMessage(ws,JSON.stringify({type:"subscribe",topic:"auth:stream:locked:r"}));
  expect(ws.getAttachment()?.topics).toEqual(["auth:stream:locked:r"]);
});
