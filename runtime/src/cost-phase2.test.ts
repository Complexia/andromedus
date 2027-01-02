import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { invalidateProjectConfig } from "./config-store";
import { handleWorkerFetch, resetRouterEdgeState } from "./router";
import { UsageBatch } from "./usage-batch";
import type { LiveEnv } from "./types";

describe("Phase 2 cost & scale optimizations", () => {
  test("only solitary cold queries may overlap delivery with the durable report", async () => {
    let now = 1_000_000;
    const sends: boolean[] = [];
    const batch = new UsageBatch(
      async () => ({ grant: 1_000_000 }),
      async (_account, _source, _report, cold) => { sends.push(!!cold); },
      () => {}, () => now,
    );
    const account = { owner: "example", tier: "free", mode: "enforce", revision: 1 } as const;
    for (const [gap, growth, query] of [[32000,0,true],[32000,1,false],[32000,0,false],[1000,0,true]] as const) {
      now += gap;
      const w = await batch.begin(account, "x", { requests: 1 }, growth);
      await batch.finish(w, { kind: "report", units: {} }, query);
    }
    await batch.flushOpen();
    expect(sends).toEqual([true, false, false, false]);
  });

  test("UsageBatch keeps interactive 5-10s traffic in one coarse admission window and settles via alarm without timers", async () => {
    let nowMs = 1_000_000;
    let admissions = 0;
    let reports = 0;
    const batch = new UsageBatch(
      async () => {
        admissions += 1;
        return { grant: 1_000_000 };
      },
      async () => {
        reports += 1;
      },
      () => {},
      () => nowMs,
    );
    const account = { owner: "acct-p2", tier: "free" as const, mode: "enforce" as const, revision: 1 };

    // First cold request settles immediately
    const w0 = await batch.begin(account, "p:global", { requests: 1 }, 0);
    await batch.finish(w0, { kind: "report", units: {} });
    expect(admissions).toBe(1);
    expect(reports).toBe(1);

    // Second request arrives 6 seconds later (within 15s hot window) -> opens reusable grant
    nowMs += 6_000;
    const w1 = await batch.begin(account, "p:global", { requests: 1 }, 0);
    await batch.finish(w1, { kind: "report", units: {} });
    expect(admissions).toBe(2);
    expect(batch.hasOpen()).toBe(true);

    // 10 more interactive requests spaced 8 seconds apart all share that single admission window
    for (let i = 0; i < 10; i++) {
      nowMs += 8_000;
      const w = await batch.begin(account, "p:global", { requests: 1 }, 0);
      await batch.finish(w, { kind: "report", units: {} });
    }
    expect(admissions).toBe(2);
    expect(reports).toBe(1);
    expect(batch.hasOpen()).toBe(true);

    // Once idle past dueAt, durable alarm flushIfDue settles everything in one report
    nowMs = batch.nextFlushAt()!;
    expect(await batch.flushIfDue()).toBe(true);
    expect(reports).toBe(2);
    expect(batch.hasOpen()).toBe(false);
  });

  test("busy sockets rearm less often and settle every message by idle or grant expiry", async () => {
    for (const continuous of [false, true]) {
      let now = 1_000_000;
      const settled: number[] = [];
      const batch = new UsageBatch(
        async () => ({ grant: 1_000_000 }),
        async (_account, _source, report) => { settled.push(report.units.messages ?? 0); },
        () => {}, () => now,
      );
      const account = { owner: "example", tier: "free", mode: "enforce", revision: 1 } as const;
      async function message() {
        const window = await batch.begin(account, "x", { messages: 1 }, 1);
        await batch.finish(window, { kind: "report", units: {} });
      }
      await message();
      now += 250;
      const start = now;
      for (let i = 0; i < 8; i++) {
        now = start + i * 250;
        await message();
        expect(batch.nextFlushAt()).toBe(now + (i < 7 ? 1500 : 8000));
      }
      expect(settled).toEqual([1]);
      let count = 8;
      if (continuous) {
        while (now + 1000 < start + 180_000) {
          now += 1000;
          await message();
          count++;
        }
        expect(batch.nextFlushAt()).toBe(start + 180_000);
      }
      now = batch.nextFlushAt()! - 1;
      expect(await batch.flushIfDue()).toBe(false);
      now++;
      expect(await batch.flushIfDue()).toBe(true);
      expect(await batch.flushIfDue()).toBe(true);
      expect(settled).toEqual([1, count]);
    }
  });

  test("half-second bursts share one hot grant and settle every request on idle", async () => {
    let now = 1_000_000;
    const counts: number[] = [];
    const batch = new UsageBatch(
      async () => ({ grant: 1_000_000 }),
      async (_account, _source, report) => { counts.push(report.units.requests ?? 0); },
      () => {}, () => now,
    );
    const account = { owner: "example", tier: "free", mode: "enforce", revision: 1 } as const;
    for (const gap of [0, 100, 500, 500, 500]) {
      now += gap;
      await batch.flushIfDue();
      const window = await batch.begin(account, "x", { requests: 1 }, 0);
      await batch.finish(window, { kind: "report", units: {} });
    }
    expect(counts).toEqual([1]);
    now += 1_500;
    expect(await batch.flushIfDue()).toBe(true);
    expect(counts).toEqual([1, 4]);
  });

  test("cold isolate routes directly to a synced shard with zero Global Hub calls and pulls on 404 for mutations", async () => {
    resetRouterEdgeState();
    invalidateProjectConfig();
    let nowMs = 1_750_000_000_000;
    const pubKey = "and_pk_phase2_shard";
    const projectConfig = {
      id: "proj-p2-shards",
      slug: "p2shards",
      status: "active",
      tier: "pro",
      limits: { maxShards: 4 },
      shardConfig: { strategy: "manual", shardCount: 4 },
      allowedOrigins: ["*"],
      authConfig: { mode: "open", allowAnonymous: true },
      signingSecret: "sec",
      apiKeys: [{ id: "pk", role: "publishable", keyHash: createHash("sha256").update(pubKey).digest("hex") }],
    };

    const shardReleases = new Map<string, string | null>([
      ["shard-0", "rel-v1"],
      ["shard-1", null], // brand new shard with no deployment yet
    ]);
    let globalExportCalls = 0;
    let globalReleaseCalls = 0;
    let shardSyncCalls = 0;

    const env = {
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([projectConfig]),
      LIVE_HUB: {
        idFromName(name: string) { return { name } as unknown as DurableObjectId; },
        get(id: DurableObjectId) {
          const name = (id as unknown as { name: string }).name;
          const hub = name.split(":hub:")[1]!;
          return {
            async getDeploymentReleaseRpc() {
              globalReleaseCalls += 1;
              return { release: "rel-v1", deploymentEpoch: 1 };
            },
            async exportDeploymentRpc() {
              globalExportCalls += 1;
              return { release: "rel-v1", deploymentEpoch: 1, version: "v1", bundle: "", manifest: {} };
            },
            async syncDeploymentRpc(_ctx: unknown, payload: { release: string }) {
              shardSyncCalls += 1;
              shardReleases.set(hub, payload.release);
              return { ok: true, synced: true, release: payload.release, deploymentEpoch: 1 };
            },
            async fnInvokeRpc() {
              const rel = shardReleases.get(hub);
              if (!rel) {
                return { status: 404, needsDeployment: true, json: JSON.stringify({ error: "not_found", message: "No executable deployment found" }) };
              }
              return { status: 200, json: JSON.stringify({ value: { hub, rel } }), release: rel, wsActive: false };
            },
          };
        },
      },
    } as unknown as LiveEnv;

    const call = (kind: "query" | "mutation", hub: string) =>
      handleWorkerFetch(
        new Request(`https://api.andromedus.dev/v1/projects/p2shards/fn/${kind}`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-andromedus-publishable-key": pubKey,
          },
          body: JSON.stringify({ path: "items:op", args: {}, hub }),
        }),
        env,
        { now: () => nowMs },
      );

    // 1. Cold isolate hits shard-0 (already synced) -> 0 Global Hub calls, 0 syncs!
    const r0 = await call("query", "shard-0");
    expect(r0.status).toBe(200);
    expect(await r0.json()).toEqual({ value: { hub: "shard-0", rel: "rel-v1" } });
    expect(globalExportCalls).toBe(0);
    expect(globalReleaseCalls).toBe(0);
    expect(shardSyncCalls).toBe(0);

    // 2. Cold isolate hits shard-1 (brand new, 404) with a mutation -> pulls deployment once and retries cleanly!
    const r1 = await call("mutation", "shard-1");
    expect(r1.status).toBe(200);
    expect(await r1.json()).toEqual({ value: { hub: "shard-1", rel: "rel-v1" } });
    expect(globalExportCalls).toBe(1);
    expect(shardSyncCalls).toBe(1);

    // 3. Subsequent call on shard-1 within 60s TTL -> zero additional Global Hub calls!
    nowMs += 30_000;
    const r2 = await call("query", "shard-1");
    expect(r2.status).toBe(200);
    expect(globalExportCalls).toBe(1);
    expect(globalReleaseCalls).toBe(0);
    expect(shardSyncCalls).toBe(1);
  });
});

test("a socket write after a long pause settles before hibernation", async () => {
  let now = 1_000_000;
  const account = { owner: "example", tier: "free", mode: "enforce", revision: 1 } as const;
  const reports: number[] = [];
  const batch = new UsageBatch(async () => ({ grant: 1_000_000, canGrow: true }),
    async (_, __, report) => { reports.push(report.units.messages ?? 0); }, () => {}, () => now);
  const request = async (upgrade: boolean) => {
    const units = upgrade ? { requests: 1 } : { messages: 1 };
    const ticket = await batch.begin(account, "p", units, upgrade ? 0 : 1, undefined, upgrade);
    await batch.finish(ticket, { kind: "report", units: {} });
  };
  await request(true);
  now += 12_000;
  await request(true);
  await request(false);
  expect(batch.nextFlushAt()).toBe(now + 8000);
  now += 8000;
  expect(await batch.flushIfDue()).toBeTrue();
  expect(reports).toEqual([0, 1]);
});
