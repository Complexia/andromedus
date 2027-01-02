import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { Database } from "bun:sqlite";
import {
  DEFAULT_CONFIG_CACHE_TTL_MS,
  DEFAULT_NEGATIVE_CACHE_TTL_MS,
  PREVIEW_CONFIG_CACHE_TTL_MS,
  getCachedProjectConfig,
  getProjectConfig,
  invalidateProjectConfig,
} from "./config-store";
import { StandaloneLiveHubCore, type LiveSql } from "./hub-core";
import { resolveProjectLimits } from "./limits";
import { handleWorkerFetch, resetRouterEdgeState } from "./router";
import type { LiveEnv, LiveHubRuntimeContext } from "./types";

function createSqliteTracker() {
  const db = new Database(":memory:");
  let execLogWrites = 0;
  const sql: LiveSql = {
    exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
      if (/^\s*(?:INSERT|UPDATE|DELETE)\b[\s\S]*_live_exec_logs\b/i.test(query)) {
        execLogWrites += 1;
      }
      const stmt = db.query(query);
      const isSelect = /^\s*(?:SELECT|PRAGMA|WITH|EXPLAIN)\b/i.test(query);
      if (isSelect || /\bRETURNING\b/i.test(query)) {
        return stmt.all(...(params as [])) as T[];
      }
      stmt.run(...(params as []));
      return [];
    },
    transactionSync<T>(fn: () => T): T {
      return db.transaction(fn)();
    },
  };
  return {
    sql,
    getExecLogWrites: () => execLogWrites,
    resetExecLogWrites: () => { execLogWrites = 0; },
  };
}

function makeCore(sql: LiveSql, now: () => number) {
  const context: LiveHubRuntimeContext = {
    projectId: "proj-phase1",
    projectSlug: "phase1",
    tier: "free",
    hub: "global",
    limits: resolveProjectLimits("free"),
    authConfig: { mode: "open", jwksUrl: null, issuer: null, audience: null, allowAnonymous: true },
    signingSecret: "secret-phase1",
    webhookUrl: null,
    status: "active",
  };
  const core = new StandaloneLiveHubCore({
    sql,
    sockets: { list: () => [] },
    alarm: { set: async () => {}, delete: async () => {} },
    context,
    now,
    deferObservability: true,
  });
  core.initSchema();
  return core;
}

describe("Phase 1 cost optimizations", () => {
  test("a settlement window retains observed latency without persisting a slow log per waiting match", async () => {
    const tracker = createSqliteTracker();
    const now = () => 1_700_000_000_000;
    const core = makeCore(tracker.sql, now);
    const call = { kind: "mutation", target: "game:save", durationMs: 550, ok: true, detail: { batchWaitMs: 500 } };
    tracker.resetExecLogWrites();
    const changes = () => tracker.sql.exec<{ n: number }>("SELECT total_changes() AS n")[0]!.n;
    const before = changes();
    for (let i = 0; i < 256; i++) core.recordExecLog(call);
    await Promise.resolve();
    expect(changes() - before).toBe(1);
    core.flushDeferredObservability("idle");
    expect(tracker.getExecLogWrites()).toBe(0);
    expect(core.getObsLogs({ limit: 1 }).logs[0]).toMatchObject({ durationMs: 550, detail: call.detail });
    core.recordExecLog({ ...call, target: "game:error", ok: false });
    core.recordExecLog({ ...call, target: "game:slow", durationMs: 600 });
    core.recordExecLog({ ...call, target: "game:invalid", detail: { batchWaitMs: 2001 } });
    core.flushDeferredObservability("idle");
    const restarted = makeCore(tracker.sql, now);
    expect(restarted.getObsLogs({ limit: 10 }).logs.map(l => l.target))
      .toEqual(["game:invalid", "game:slow", "game:error"]);
    expect(restarted.getObsAnalytics().functions[0]!.rows.find(r => r.target === call.target))
      .toMatchObject({ calls: 256, durationMs: 550 * 256 });
  });

  test("fast successful exec logs stay in memory with zero SQLite writes while errors and slow calls persist across restarts", async () => {
    const tracker = createSqliteTracker();
    let nowMs = 1_700_000_000_000;
    const core = makeCore(tracker.sql, () => (nowMs += 1));
    tracker.resetExecLogWrites();

    for (let i = 0; i < 80; i++) {
      core.recordExecLog({
        kind: i % 2 === 0 ? "query" : "mutation",
        target: `tasks:op${i}`,
        durationMs: 3,
        ok: true,
        detail: { traceId: `tr-${i}` },
      });
    }

    // Zero SQLite writes for fast successful logs; no pending log flush required.
    expect(tracker.getExecLogWrites()).toBe(0);
    expect(core.hasPendingDeferredFlush()).toBe(false);

    // In-memory ring still serves getObsLogs and /__live/fn/logs including filters and traceId.
    const all = core.getObsLogs({ limit: 100 }).logs;
    expect(all).toHaveLength(80);
    expect(all[0]!.target).toBe("tasks:op79");
    expect(core.getObsLogs({ kind: "query", limit: 100 }).logs).toHaveLength(40);
    expect(core.getObsLogs({ onlyErrors: true, limit: 100 }).logs).toHaveLength(0);

    const fnLogsRes = await core.handleRpc(
      new Request("https://durango-live.internal/__live/fn/logs?traceId=tr-42", {
        headers: { "x-durango-live-secret-authed": "1" },
      }),
    );
    expect(fnLogsRes.status).toBe(200);
    const fnLogs = (await fnLogsRes.json()) as { logs: Array<{ path: string; traceId: string }> };
    expect(fnLogs.logs).toHaveLength(1);
    expect(fnLogs.logs[0]!.path).toBe("tasks:op42");
    expect(tracker.getExecLogWrites()).toBe(0);

    // Errors, slow calls (>=100ms), and durable lifecycle kinds persist to SQLite.
    core.recordExecLog({ kind: "action", target: "mail:send", durationMs: 12, ok: false, status: 500 });
    core.recordExecLog({ kind: "query", target: "reports:heavy", durationMs: 145, ok: true });
    core.recordExecLog({ kind: "workflow", target: "order:fulfill", durationMs: 5, ok: true });
    expect(core.hasPendingDeferredFlush()).toBe(true);
    core.flushDeferredObservability();
    expect(tracker.getExecLogWrites()).toBeGreaterThan(0);

    // After restart, only the persisted error/slow/workflow logs remain in SQLite, and new memory logs get higher IDs.
    const restarted = makeCore(tracker.sql, () => (nowMs += 1));
    tracker.resetExecLogWrites();
    const afterRestart = restarted.getObsLogs({ limit: 100 }).logs;
    expect(afterRestart.map((l) => l.target)).toEqual(["order:fulfill", "reports:heavy", "mail:send"]);

    restarted.recordExecLog({ kind: "query", target: "tasks:afterRestart", durationMs: 2, ok: true });
    expect(tracker.getExecLogWrites()).toBe(0);
    const merged = restarted.getObsLogs({ limit: 100 }).logs;
    expect(merged.map((l) => l.target)).toEqual(["tasks:afterRestart", "order:fulfill", "reports:heavy", "mail:send"]);
    expect(new Set(merged.map((l) => l.id)).size).toBe(4);
  });

  test("edge cache hits do not spawn 25ms DO wakeup timers for small bursts and still flush on threshold or mutation", async () => {
    resetRouterEdgeState();
    invalidateProjectConfig();
    let nowMs = 1_700_000_000_000;
    let fnInvokes = 0;
    let edgeHitRpcs = 0;
    let edgeHitsTotal = 0;

    const publishableKey = "and_pk_phase1_test";
    const projectConfig = {
      id: "proj-edge-hits",
      slug: "edge-hits",
      status: "active",
      tier: "free",
      allowedOrigins: ["*"],
      authConfig: { mode: "open", allowAnonymous: true },
      signingSecret: "sec",
      apiKeys: [{ id: "pk1", role: "publishable", keyHash: createHash("sha256").update(publishableKey).digest("hex") }],
    };

    const waitUntilTasks: Promise<unknown>[] = [];
    const ctx = {
      waitUntil(p: Promise<unknown>) {
        waitUntilTasks.push(p);
      },
      passThroughOnException() {},
    } as unknown as ExecutionContext;

    const env = {
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([projectConfig]),
      LIVE_HUB: {
        idFromName(name: string) { return { name } as unknown as DurableObjectId; },
        get() {
          return {
            async fnInvokeRpc() {
              fnInvokes += 1;
              return {
                status: 200,
                json: JSON.stringify({ value: { ok: true } }),
                cacheable: true,
                tables: ["items"],
                wsActive: false,
              };
            },
            async recordEdgeHitsRpc(_ctx: unknown, count: number) {
              edgeHitRpcs += 1;
              edgeHitsTotal += count;
            },
          };
        },
      },
    } as unknown as LiveEnv;

    const call = (kind: "query" | "mutation") =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/edge-hits/fn/${kind}`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-andromedus-publishable-key": publishableKey,
          },
          body: JSON.stringify({ path: kind === "query" ? "items:list" : "items:add", args: {} }),
        }),
        env,
        { now: () => nowMs },
        ctx,
      );

    // 1 prime + 50 edge cache hits -> 0 background waitUntil tasks, 0 DO wakeups.
    expect((await call("query")).status).toBe(200);
    for (let i = 0; i < 50; i++) {
      expect((await call("query")).status).toBe(200);
    }
    await new Promise((r) => setTimeout(r, 60));
    await Promise.all(waitUntilTasks);
    expect(fnInvokes).toBe(1);
    expect(waitUntilTasks).toHaveLength(0);
    expect(edgeHitRpcs).toBe(0);

    // A mutation explicitly flushes the 50 buffered edge hits.
    expect((await call("mutation")).status).toBe(200);
    expect(edgeHitRpcs).toBe(1);
    expect(edgeHitsTotal).toBe(50);

    // Crossing the 1,024-hit threshold flushes in a single batched RPC.
    expect((await call("query")).status).toBe(200);
    for (let i = 0; i < 1_024; i++) {
      expect((await call("query")).status).toBe(200);
    }
    await Promise.all(waitUntilTasks);
    expect(edgeHitRpcs).toBe(2);
    expect(edgeHitsTotal).toBe(1_074);
  });

  test("registered projects cache config for 5 minutes while anonymous previews and 404s stay at 30 seconds", async () => {
    invalidateProjectConfig();
    let nowMs = 1_000_000;
    let fetches = 0;
    const env = {
      DURANGO_CONTROL_PLANE_URL: "https://control.example",
      DURANGO_LIVE_CONTROL_SECRET: "secret",
    };

    const fetchImpl: typeof fetch = (async (input) => {
      fetches += 1;
      const url = String(input);
      if (url.endsWith("/reg-app")) {
        return Response.json({
          id: "reg-1",
          slug: "reg-app",
          status: "active",
          tier: "free",
          isAnonymous: false,
          allowedOrigins: ["*"],
          authConfig: { mode: "open", allowAnonymous: true },
          signingSecret: "s",
          apiKeys: [],
        });
      }
      if (url.endsWith("/dev-anon")) {
        return Response.json({
          id: "anon-1",
          slug: "dev-anon",
          status: "active",
          tier: "free",
          isAnonymous: true,
          expiresAt: new Date(nowMs + 3_600_000).toISOString(),
          allowedOrigins: ["*"],
          authConfig: { mode: "open", allowAnonymous: true },
          signingSecret: "s",
          apiKeys: [],
        });
      }
      return new Response("not found", { status: 404 });
    }) as typeof fetch;

    expect(DEFAULT_CONFIG_CACHE_TTL_MS).toBe(300_000);
    expect(PREVIEW_CONFIG_CACHE_TTL_MS).toBe(30_000);
    expect(DEFAULT_NEGATIVE_CACHE_TTL_MS).toBe(30_000);

    await getProjectConfig("reg-app", env, { fetchImpl, now: () => nowMs });
    await getProjectConfig("dev-anon", env, { fetchImpl, now: () => nowMs });
    await getProjectConfig("missing-slug", env, { fetchImpl, now: () => nowMs });
    expect(fetches).toBe(3);

    // At +29s: all three remain cached.
    nowMs += 29_000;
    expect(getCachedProjectConfig("reg-app", nowMs)?.id).toBe("reg-1");
    expect(getCachedProjectConfig("dev-anon", nowMs)?.id).toBe("anon-1");
    await getProjectConfig("missing-slug", env, { fetchImpl, now: () => nowMs });
    expect(fetches).toBe(3);

    // At +31s: anonymous preview and 404 expire; registered project stays cached.
    nowMs += 2_000;
    expect(getCachedProjectConfig("reg-app", nowMs)?.id).toBe("reg-1");
    expect(getCachedProjectConfig("dev-anon", nowMs)).toBeNull();
    await getProjectConfig("missing-slug", env, { fetchImpl, now: () => nowMs });
    expect(fetches).toBe(4);

    // At +4m59s: registered project is still cached.
    nowMs = 1_000_000 + 299_000;
    expect(getCachedProjectConfig("reg-app", nowMs)?.id).toBe("reg-1");

    // At +5m: registered project expires.
    nowMs = 1_000_000 + 300_000;
    expect(getCachedProjectConfig("reg-app", nowMs)).toBeNull();
  });
});
