import { Database } from "bun:sqlite";
import { afterEach, describe, expect, test } from "bun:test";
import { signHs256Jwt } from "./auth";
import { invalidateProjectConfig } from "./config-store";
import {
  StandaloneLiveHubCore,
  type LiveSocketHandle,
  type LiveSql,
  type StandaloneSocketAttachment,
} from "./hub-core";
import { resolveProjectLimits } from "./limits";
import { handleWorkerFetch, resetProjectRateLimits } from "./router";
import {
  INTERNAL_CONSOLE_OBSERVER_HEADER,
  INTERNAL_CONTEXT_HEADER,
  INTERNAL_SUBPROTOCOL_HEADER,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_V1,
  type LiveEnv,
  type LiveProjectConfig,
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
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
}

class InMemoryWs implements LiveSocketHandle {
  sent: string[] = [];
  closedWith: { code?: number; reason?: string } | null = null;
  private att: StandaloneSocketAttachment | null;

  constructor(att: StandaloneSocketAttachment | null) {
    this.att = att;
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(code?: number, reason?: string): void {
    this.closedWith = { code, reason };
  }

  getAttachment(): StandaloneSocketAttachment | null {
    return this.att;
  }

  setAttachment(attachment: StandaloneSocketAttachment): void {
    this.att = attachment;
  }

  sentJson(): Array<Record<string, unknown>> {
    return this.sent.filter((s) => s !== "pong").map((s) => JSON.parse(s) as Record<string, unknown>);
  }
}

function makeProject(overrides?: Partial<LiveProjectConfig>): LiveProjectConfig {
  return {
    id: "proj_obs_1",
    slug: "demo-app",
    status: "active",
    tier: "pro",
    limits: resolveProjectLimits("pro"),
    allowedOrigins: ["https://customer.example"],
    authConfig: {
      mode: "open",
      allowAnonymous: true,
    },
    signingSecret: ["customer", "signing", "test", "value"].join("-"),
    shardConfig: { strategy: "manual", shardCount: 4 },
    apiKeys: [],
    ...overrides,
  };
}

function makeMockEnv(
  project: LiveProjectConfig,
  extra?: Partial<LiveEnv>,
): {
  env: LiveEnv;
  forwarded: Array<{ objectName: string; request: Request }>;
} {
  const forwarded: Array<{ objectName: string; request: Request }> = [];
  const ns = {
    idFromName(name: string) {
      return { toString: () => name } as unknown as DurableObjectId;
    },
    get(id: DurableObjectId) {
      const objectName = id.toString();
      return {
        async fetch(request: Request) {
          forwarded.push({ objectName, request });
          return new Response(JSON.stringify({ ok: true, objectName }), {
            status: 200,
            headers: { "content-type": "application/json" },
          });
        },
      } as unknown as DurableObjectStub;
    },
  } as unknown as DurableObjectNamespace;

  const env: LiveEnv = {
    LIVE_HUB: ns,
    DURANGO_LIVE_CONTROL_SECRET: ["control", "plane", "test", "value"].join("-"),
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([project]),
    ...extra,
  };
  return { env, forwarded };
}

afterEach(() => {
  invalidateProjectConfig("demo-app");
  resetProjectRateLimits();
});

describe("Console Observer WebSocket route (/v1/internal/projects/:slug/ws)", () => {
  test("authenticates valid console_obs HS256 JWT, validates console Origin, and forwards unmetered observer headers", async () => {
    const project = makeProject({ allowedOrigins: ["https://customer-only.example"] });
    const { env, forwarded } = makeMockEnv(project);
    const nowSec = Math.floor(Date.now() / 1000);
    const token = await signHs256Jwt(
      {
        iss: "https://andromedus.dev/console",
        aud: "andromedus-console",
        sub: "owner_123",
        projectId: project.id,
        slug: project.slug,
        hub: "global",
        role: "console_obs",
        iat: nowSec,
        exp: nowSec + 300,
      },
      env.DURANGO_LIVE_CONTROL_SECRET!,
    );

    const res = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/demo-app/ws?hub=shard-2", {
        method: "GET",
        headers: {
          upgrade: "websocket",
          origin: "https://andromedus.dev",
          "sec-websocket-protocol": `${WS_SUBPROTOCOL_V1}, ${WS_SUBPROTOCOL_AUTH_PREFIX}${token}`,
          // Attempt to spoof internal headers from client; router must sanitize
          "x-durango-live-secret-authed": "1",
        },
      }),
      env,
    );

    expect(res.status).toBe(200);
    expect(forwarded).toHaveLength(1);
    expect(forwarded[0]!.objectName).toBe("proj:proj_obs_1:hub:shard-2");
    const fwdHeaders = forwarded[0]!.request.headers;
    expect(fwdHeaders.get("x-durango-live-console-read")).toBe("1");
    expect(fwdHeaders.get(INTERNAL_CONSOLE_OBSERVER_HEADER)).toBe("1");
    expect(fwdHeaders.get(INTERNAL_SUBPROTOCOL_HEADER)).toBe(WS_SUBPROTOCOL_V1);
    expect(fwdHeaders.get("x-durango-live-secret-authed")).toBeNull();
    const ctx = JSON.parse(fwdHeaders.get(INTERNAL_CONTEXT_HEADER)!) as { hub: string; projectId: string };
    expect(ctx.projectId).toBe(project.id);
    expect(ctx.hub).toBe("shard-2");
  });

  test("rejects wrong slug, expired JWT, bad signature, wrong aud/role, missing token, and disallowed origins", async () => {
    const project = makeProject({ allowedOrigins: ["*"] });
    const { env, forwarded } = makeMockEnv(project, {
      LIVE_DOMAIN: "api.andromedus.dev",
      DURANGO_CONTROL_PLANE_URL: "https://andromedus.dev",
    });
    const secret = env.DURANGO_LIVE_CONTROL_SECRET!;
    const nowSec = Math.floor(Date.now() / 1000);

    const makeReq = (token: string | null, origin = "https://www.andromedus.dev") =>
      new Request("https://api.andromedus.dev/v1/internal/projects/demo-app/ws", {
        method: "GET",
        headers: {
          upgrade: "websocket",
          origin,
          ...(token
            ? { "sec-websocket-protocol": `${WS_SUBPROTOCOL_V1}, ${WS_SUBPROTOCOL_AUTH_PREFIX}${token}` }
            : {}),
        },
      });

    const validToken = await signHs256Jwt(
      {
        aud: "andromedus-console",
        sub: "owner_1",
        projectId: project.id,
        slug: "demo-app",
        role: "console_obs",
        exp: nowSec + 300,
      },
      secret,
    );

    // 1. Disallowed Origin rejected even though customer allowedOrigins is "*"
    const badOriginRes = await handleWorkerFetch(makeReq(validToken, "https://evil.example"), env);
    expect(badOriginRes.status).toBe(403);

    // 2. Localhost rejected in prod when LIVE_DOMAIN is prod and not configured as console origin
    const prodLocalhostRes = await handleWorkerFetch(makeReq(validToken, "http://localhost:3000"), env);
    expect(prodLocalhostRes.status).toBe(403);

    // 3. Env-configured console origin is accepted
    const envWithStaging = { ...env, LIVE_CONSOLE_ORIGIN: "https://staging.andromedus.dev" };
    const stagingRes = await handleWorkerFetch(makeReq(validToken, "https://staging.andromedus.dev"), envWithStaging);
    expect(stagingRes.status).toBe(200);

    // 4. Wrong slug rejected with 403
    const wrongSlugToken = await signHs256Jwt(
      {
        aud: "andromedus-console",
        sub: "owner_1",
        projectId: project.id,
        slug: "other-app",
        role: "console_obs",
        exp: nowSec + 300,
      },
      secret,
    );
    expect((await handleWorkerFetch(makeReq(wrongSlugToken), env)).status).toBe(403);

    // 4b. Mismatched projectId (e.g. after slug recreation/transfer) rejected with 403
    const wrongProjectIdToken = await signHs256Jwt(
      {
        aud: "andromedus-console",
        sub: "owner_1",
        projectId: "proj_different_owner",
        slug: "demo-app",
        role: "console_obs",
        exp: nowSec + 300,
      },
      secret,
    );
    expect((await handleWorkerFetch(makeReq(wrongProjectIdToken), env)).status).toBe(403);

    // 4c. Missing projectId rejected with 403
    const missingProjectIdToken = await signHs256Jwt(
      {
        aud: "andromedus-console",
        sub: "owner_1",
        slug: "demo-app",
        role: "console_obs",
        exp: nowSec + 300,
      },
      secret,
    );
    expect((await handleWorkerFetch(makeReq(missingProjectIdToken), env)).status).toBe(403);

    // 5. Expired token rejected with 401
    const expiredToken = await signHs256Jwt(
      {
        aud: "andromedus-console",
        sub: "owner_1",
        projectId: project.id,
        slug: "demo-app",
        role: "console_obs",
        exp: nowSec - 10,
      },
      secret,
    );
    expect((await handleWorkerFetch(makeReq(expiredToken), env)).status).toBe(401);

    // 6. Bad signature rejected with 401
    const badSigToken = await signHs256Jwt(
      {
        aud: "andromedus-console",
        sub: "owner_1",
        projectId: project.id,
        slug: "demo-app",
        role: "console_obs",
        exp: nowSec + 300,
      },
      "wrong-secret-value-for-test-only!",
    );
    expect((await handleWorkerFetch(makeReq(badSigToken), env)).status).toBe(401);

    // 7. Wrong aud rejected with 403
    const wrongAudToken = await signHs256Jwt(
      {
        aud: "some-other-aud",
        sub: "owner_1",
        projectId: project.id,
        slug: "demo-app",
        role: "console_obs",
        exp: nowSec + 300,
      },
      secret,
    );
    expect((await handleWorkerFetch(makeReq(wrongAudToken), env)).status).toBe(403);

    // 8. Wrong role rejected with 403
    const wrongRoleToken = await signHs256Jwt(
      {
        aud: "andromedus-console",
        sub: "owner_1",
        projectId: project.id,
        slug: "demo-app",
        role: "admin",
        exp: nowSec + 300,
      },
      secret,
    );
    expect((await handleWorkerFetch(makeReq(wrongRoleToken), env)).status).toBe(403);

    // 9. Missing token rejected with 401
    expect((await handleWorkerFetch(makeReq(null), env)).status).toBe(401);

    // 10. Existing HTTP internal dashboard proxy still works without collision
    const httpRes = await handleWorkerFetch(
      new Request("https://api.andromedus.dev/v1/internal/projects/demo-app/obs/logs", {
        method: "GET",
        headers: { "x-control-plane-secret": secret },
      }),
      env,
    );
    expect(httpRes.status).toBe(200);
    // Only staging WS + HTTP internal proxy reached the DO
    expect(forwarded).toHaveLength(2);
  });

  test("allows localhost origins in dev runtime", async () => {
    const project = makeProject();
    const { env } = makeMockEnv(project); // no LIVE_DOMAIN -> dev mode
    const nowSec = Math.floor(Date.now() / 1000);
    const token = await signHs256Jwt(
      {
        aud: "andromedus-console",
        sub: "owner_1",
        projectId: project.id,
        slug: "demo-app",
        role: "console_obs",
        exp: nowSec + 300,
      },
      env.DURANGO_LIVE_CONTROL_SECRET!,
    );

    const res = await handleWorkerFetch(
      new Request("http://127.0.0.1:8787/v1/internal/projects/demo-app/ws", {
        method: "GET",
        headers: {
          upgrade: "websocket",
          origin: "http://localhost:3000",
          "sec-websocket-protocol": `${WS_SUBPROTOCOL_V1}, ${WS_SUBPROTOCOL_AUTH_PREFIX}${token}`,
        },
      }),
      env,
    );
    expect(res.status).toBe(200);
  });
});

describe("Hidden unmetered consoleObserver socket mode & zero-overhead obs emissions", () => {
  function setupHub(opts?: { maxConnectionsPerProject?: number; deferObservability?: boolean }) {
    let nowMs = 1_700_000_000_000;
    const sql = createSqliteBackend();
    const sockets: InMemoryWs[] = [];
    const limits = {
      ...resolveProjectLimits("free"),
      ...(opts?.maxConnectionsPerProject !== undefined
        ? { maxConnectionsPerProject: opts.maxConnectionsPerProject }
        : {}),
    };
    const core = new StandaloneLiveHubCore({
      sql,
      sockets: { list: () => sockets },
      alarm: { set: async () => {}, delete: async () => {} },
      now: () => nowMs,
      deferObservability: opts?.deferObservability,
      context: {
        projectId: "proj_1",
        projectSlug: "demo-app",
        hub: "global",
        tier: "free",
        limits,
        authConfig: { mode: "open", allowAnonymous: true },
        signingSecret: "customer-secret",
        status: "active",
      },
    });
    core.initSchema();
    return {
      core,
      sql,
      sockets,
      advanceMs: (ms: number) => {
        nowMs += ms;
      },
      now: () => nowMs,
    };
  }

  test("consoleObserver is invisible in customer presence, stats, analytics, connection limits, and incurs zero billing/metering", async () => {
    const { core, sql, sockets, advanceMs, now } = setupHub({ maxConnectionsPerProject: 1 });

    // Connect 1 console observer
    const obsAtt = core.createAttachment({ id: "owner_1" }, now() + 300_000, undefined, {
      consoleObserver: true,
    });
    const obsWs = new InMemoryWs(obsAtt);
    sockets.push(obsWs);
    core.onConnect(obsWs);

    // Hello must advertise rpc: false for console observers
    expect(obsWs.sentJson()[0]).toMatchObject({ type: "hello", rpc: false });

    // Customer connection limit (1) is STILL available because consoleObserver doesn't count
    expect(core.canAcceptConnection()).toBe(true);

    // Connect 1 customer socket
    const custAtt = core.createAttachment({ id: "user_1", name: "Alice" }, now() + 300_000);
    const custWs = new InMemoryWs(custAtt);
    sockets.push(custWs);
    core.onConnect(custWs);

    // Now customer limit is reached, while another consoleObserver is still allowed
    expect(core.canAcceptConnection()).toBe(false);
    expect(core.canAcceptConnection({ consoleObserver: true })).toBe(true);

    // Subscribe observer to __internal:obs:logs and customer to room:1 with presence
    await core.onMessage(obsWs, JSON.stringify({ type: "subscribe", topic: "__internal:obs:logs" }));
    await core.onMessage(custWs, JSON.stringify({ type: "presence", topic: "room:1", data: { active: true } }));

    // Stats, analytics, and presence must ONLY reflect the 1 customer socket
    const stats = core.getStats();
    expect(stats.connections).toBe(1);
    expect(stats.topics).toEqual({ "room:1": 1 });

    const analytics = core.getObsAnalytics();
    expect(analytics.activeConnections).toBe(1);
    expect(analytics.connectedUsers).toBe(1);

    const presence = core.getObsPresence();
    expect(presence.totalConnections).toBe(1);
    expect(presence.totalSubscriptions).toBe(1);
    expect(presence.rooms).toHaveLength(1);
    expect(core.peersForTopic("room:1")).toHaveLength(1);

    // /obs/usage must also exclude consoleObserver sockets and __internal:obs:* topics
    const usage = core.getObsUsage();
    expect(usage.realtime.activeConnections).toBe(1);
    expect(usage.realtime.totalTopicSubscriptions).toBe(1);

    // Disconnect consoleObserver after 60s -> obs_ws_seconds must remain 0
    advanceMs(60_000);
    const eventsBefore = core.getStats().monthlyEventsUsed ?? 0;
    core.onDisconnect(obsWs);
    sockets.splice(sockets.indexOf(obsWs), 1);

    const wsSecondsRow = sql.exec<{ value: string }>(
      `SELECT value FROM _live_meta WHERE key = 'obs_ws_seconds'`,
    )[0];
    expect(wsSecondsRow).toBeUndefined();
    expect(core.getStats().monthlyEventsUsed ?? 0).toBe(eventsBefore);
  });

  test("consoleObserver is restricted to ping/subscribe/unsubscribe on __internal:obs:* only, and customers cannot subscribe to __internal:obs:*", async () => {
    const { core, sockets, advanceMs, now } = setupHub();

    const obsWs = new InMemoryWs(
      core.createAttachment({ id: "owner_1" }, now() + 10_000, undefined, { consoleObserver: true }),
    );
    const custWs = new InMemoryWs(core.createAttachment({ id: "user_1" }, now() + 10_000));
    sockets.push(obsWs, custWs);
    core.onConnect(obsWs);
    core.onConnect(custWs);
    obsWs.sent = [];
    custWs.sent = [];

    // Customer cannot subscribe to __internal:obs:logs
    await core.onMessage(custWs, JSON.stringify({ type: "subscribe", topic: "__internal:obs:logs" }));
    expect(custWs.sentJson()[0]).toMatchObject({ type: "error", code: "forbidden", topic: "__internal:obs:logs" });

    // Console observer CAN ping and subscribe/unsubscribe on __internal:obs:*
    await core.onMessage(obsWs, "ping");
    expect(obsWs.sent[0]).toBe("pong");
    await core.onMessage(obsWs, JSON.stringify({ type: "ping" }));
    expect(obsWs.sentJson()[0]).toMatchObject({ type: "pong" });
    await core.onMessage(obsWs, JSON.stringify({ type: "subscribe", topic: "__internal:obs:ops" }));
    expect(obsWs.sentJson()[1]).toMatchObject({ type: "subscribed", topic: "__internal:obs:ops", seq: 0, peers: [] });

    // Console observer CANNOT subscribe to customer topic or send presence/rpc/query/auth
    obsWs.sent = [];
    await core.onMessage(obsWs, JSON.stringify({ type: "subscribe", topic: "chat:lobby" }));
    await core.onMessage(obsWs, JSON.stringify({ type: "presence", topic: "__internal:obs:ops", data: { a: 1 } }));
    await core.onMessage(obsWs, JSON.stringify({ type: "rpc_req", id: "r1", kind: "query", path: "tasks:list" }));
    await core.onMessage(obsWs, JSON.stringify({ type: "query_subscribe", subId: "q1", path: "tasks:list" }));
    await core.onMessage(obsWs, JSON.stringify({ type: "auth", token: "new-jwt" }));

    const replies = obsWs.sentJson();
    expect(replies).toHaveLength(5);
    for (const r of replies) {
      expect(r.type).toBe("error");
      expect(r.code).toBe("forbidden");
    }
    expect(obsWs.getAttachment()!.topics).toEqual(["__internal:obs:ops"]);

    // Unsubscribe works
    obsWs.sent = [];
    await core.onMessage(obsWs, JSON.stringify({ type: "unsubscribe", topic: "__internal:obs:ops" }));
    expect(obsWs.sentJson()[0]).toMatchObject({ type: "unsubscribed", topic: "__internal:obs:ops" });
    expect(obsWs.getAttachment()!.topics).toEqual([]);

    // Expired token closes socket with 4001 on next message
    advanceMs(20_000);
    await core.onMessage(obsWs, JSON.stringify({ type: "ping" }));
    expect(obsWs.closedWith?.code).toBe(4001);
  });

  test("emits ephemeral __internal:obs:{logs,ops,data} events when subscribed and does zero work when unsubscribed", async () => {
    const { core, sockets, now } = setupHub();

    // 1. When no consoleObserver is subscribed, payload factory is NEVER invoked (O(1) short-circuit)
    let factoryCalled = 0;
    const deliveredUnsub = core.broadcastConsoleObs("__internal:obs:logs", "logs.updated", () => {
      factoryCalled++;
      return { count: 1 };
    });
    expect(deliveredUnsub).toBe(0);
    expect(factoryCalled).toBe(0);

    // 2. Connect consoleObserver and subscribe to all 3 internal obs topics
    const obsWs = new InMemoryWs(
      core.createAttachment({ id: "owner_1" }, now() + 300_000, undefined, { consoleObserver: true }),
    );
    sockets.push(obsWs);
    core.onConnect(obsWs);
    await core.onMessage(obsWs, JSON.stringify({ type: "subscribe", topic: "__internal:obs:logs" }));
    await core.onMessage(obsWs, JSON.stringify({ type: "subscribe", topic: "__internal:obs:ops" }));
    await core.onMessage(obsWs, JSON.stringify({ type: "subscribe", topic: "__internal:obs:data" }));
    obsWs.sent = [];

    // Logs emission via recordExecLog
    const eventsBeforeLog = core.getStats().monthlyEventsUsed ?? 0;
    core.recordExecLog({ kind: "query", target: "tasks:list", durationMs: 4, ok: true });
    expect(obsWs.sentJson()).toEqual([
      expect.objectContaining({
        type: "event",
        topic: "__internal:obs:logs",
        kind: "ephemeral",
        seq: 0,
        event: "logs.updated",
        payload: { count: 1, latestTs: now() },
      }),
    ]);
    // Zero customer monthly events consumed for console observer emission
    expect(core.getStats().monthlyEventsUsed ?? 0).toBe(eventsBeforeLog);

    // Ops emissions: customer connect/disconnect, job schedule/cancel, queue enqueue, workflow create
    obsWs.sent = [];
    const custWs = new InMemoryWs(core.createAttachment({ id: "u1" }, now() + 300_000));
    sockets.push(custWs);
    core.onConnect(custWs);
    await core.scheduleJob({ id: "job-1", name: "digest", delayMs: 60_000 });
    await core.cancelJob("job-1");
    await core.queueSend({ queue: "emails", body: { to: "a@b.com" } });
    await core.workflowCreate({ id: "wf-1", name: "onboarding", params: {} });
    core.onDisconnect(custWs);

    const opsKinds = obsWs
      .sentJson()
      .filter((m) => m.topic === "__internal:obs:ops")
      .map((m) => (m.payload as Record<string, unknown>).kind);
    expect(opsKinds).toContain("socket.connect");
    expect(opsKinds).toContain("job.scheduled");
    expect(opsKinds).toContain("job.canceled");
    expect(opsKinds).toContain("queue.enqueue");
    expect(opsKinds).toContain("workflow.status");
    expect(opsKinds).toContain("socket.disconnect");

    // Data emissions: applySchema, dbMutate, restoreSnapshot
    obsWs.sent = [];
    core.applySchema({
      version: 1,
      tables: [
        {
          name: "tasks",
          columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
        },
      ],
    });
    core.dbMutate([
      {
        sql: `INSERT INTO "tasks" ("_id", "_creationTime", "title") VALUES (?, ?, ?)`,
        params: ["t1", now(), "Ship it"],
      },
    ]);
    const snap = core.createSnapshot("v1");
    core.restoreSnapshot(snap.id);

    const dataPayloads = obsWs
      .sentJson()
      .filter((m) => m.topic === "__internal:obs:data")
      .map((m) => m.payload as { tables: string[]; schemaChanged?: boolean });
    expect(dataPayloads).toEqual([
      { tables: [], schemaChanged: true },
      { tables: ["tasks"] },
      { tables: ["tasks"], schemaChanged: true },
    ]);

    // Unsubscribe from __internal:obs:data -> subsequent data mutation delivers nothing
    await core.onMessage(obsWs, JSON.stringify({ type: "unsubscribe", topic: "__internal:obs:data" }));
    obsWs.sent = [];
    core.dbMutate([
      {
        sql: `INSERT INTO "tasks" ("_id", "_creationTime", "title") VALUES (?, ?, ?)`,
        params: ["t2", now(), "Quiet"],
      },
    ]);
    expect(obsWs.sentJson().filter((m) => m.topic === "__internal:obs:data")).toHaveLength(0);
  });
});
