import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { sha256Hex, signHs256Jwt } from "./auth";
import { invalidateProjectConfig } from "./config-store";
import {
  StandaloneLiveHubCore,
  type LiveSocketHandle,
  type LiveSql,
  type StandaloneSocketAttachment,
} from "./hub-core";
import { handleWorkerFetch } from "./router";
import { resolveProjectLimits } from "./limits";
import {
  INTERNAL_SUBPROTOCOL_HEADER,
  INTERNAL_USER_HEADER,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  codeToStatus,
  type LiveEnv,
  type LiveProjectConfig,
  type LiveUser,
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

function createMockLiveHubNamespace() {
  const instances = new Map<string, MockDoInstance>();

  const getInstance = (name: string): MockDoInstance => {
    let inst = instances.get(name);
    if (!inst) {
      const sockets: InMemoryWs[] = [];
      const core = new StandaloneLiveHubCore({
        sql: createSqliteBackend(),
        sockets: { list: () => sockets },
        alarm: { set: async () => {}, delete: async () => {} },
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
    });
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
