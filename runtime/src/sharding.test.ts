import { describe, expect, test } from "bun:test";
import { resolveProjectLimits, TIER_LIMIT_PRESETS } from "./limits";
import { projectHubObjectName, resolveHubName } from "./sharding";

describe("Multi-tenant DO isolation & deterministic sharding", () => {
  test("strictly isolates project Durable Object names", () => {
    const a = projectHubObjectName("proj_alpha", "global");
    const b = projectHubObjectName("proj_beta", "global");
    expect(a).toBe("proj:proj_alpha:hub:global");
    expect(b).toBe("proj:proj_beta:hub:global");
    expect(a).not.toBe(b);

    expect(() => projectHubObjectName("proj:inject", "global")).toThrow();
    expect(() => projectHubObjectName("proj_alpha", "bad hub!")).toThrow();
  });

  test("deterministically hashes shardKey across maxShards", () => {
    const hub1 = resolveHubName({
      shardKey: "room-42",
      shardConfig: { strategy: "auto", shardCount: 16 },
      maxShards: 4,
    });
    const hub2 = resolveHubName({
      shardKey: "room-42",
      shardConfig: { strategy: "auto", shardCount: 16 },
      maxShards: 4,
    });
    expect(hub1).toBe(hub2);
    expect(hub1).toMatch(/^shard-[0-3]$/);

    // Distribution across many keys respects maxShards cap
    const seen = new Set<string>();
    for (let i = 0; i < 100; i++) {
      const h = resolveHubName({
        shardKey: `tenant-${i}`,
        shardConfig: { strategy: "auto", shardCount: 32 },
        maxShards: 4,
      });
      const idx = Number(h.replace("shard-", ""));
      expect(idx).toBeGreaterThanOrEqual(0);
      expect(idx).toBeLessThan(4);
      seen.add(h);
    }
    expect(seen.size).toBe(4);
  });

  test("auto-shards by topic when strategy is auto and shardCount > 1", () => {
    const h1 = resolveHubName({
      topic: "chat:general",
      shardConfig: { strategy: "auto", shardCount: 8 },
      maxShards: 8,
    });
    expect(h1).toMatch(/^shard-[0-7]$/);

    // Manual strategy without shardKey stays on global
    const manual = resolveHubName({
      topic: "chat:general",
      shardConfig: { strategy: "manual", shardCount: 8 },
      maxShards: 8,
    });
    expect(manual).toBe("global");

    // Explicit hub validated & shard index checked against maxShards
    expect(resolveHubName({ hub: "room:vip", maxShards: 4 })).toBe("room:vip");
    expect(resolveHubName({ hub: "shard-3", maxShards: 4 })).toBe("shard-3");
    expect(() => resolveHubName({ hub: "shard-4", maxShards: 4 })).toThrow(/maxShards/);
  });

  test("tier presets match Free, Pro, and Scale specifications", () => {
    const GIB = 1024 * 1024 * 1024;
    expect(TIER_LIMIT_PRESETS.free).toEqual({
      maxConnectionsPerProject: 50,
      monthlyEvents: 100_000,
      maxPayloadBytes: 64 * 1024,
      maxTopicsPerSocket: 32,
      maxRingEventsPerTopic: 100,
      maxPendingJobs: 250,
      maxShards: 4,
      maxStorageBytes: 1 * GIB,
    });
    expect(TIER_LIMIT_PRESETS.pro).toEqual({
      maxConnectionsPerProject: 2_500,
      monthlyEvents: 10_000_000,
      maxPayloadBytes: 256 * 1024,
      maxTopicsPerSocket: 128,
      maxRingEventsPerTopic: 500,
      maxPendingJobs: 2_500,
      maxShards: 64,
      maxStorageBytes: 50 * GIB,
    });
    expect(TIER_LIMIT_PRESETS.scale).toEqual({
      maxConnectionsPerProject: 25_000,
      monthlyEvents: 100_000_000,
      maxPayloadBytes: 1024 * 1024,
      maxTopicsPerSocket: 512,
      maxRingEventsPerTopic: 2_000,
      maxPendingJobs: 10_000,
      maxShards: 512,
      maxStorageBytes: 500 * GIB,
    });

    const overridden = resolveProjectLimits("free", { maxPendingJobs: 10, maxShards: 2 });
    expect(overridden.maxPendingJobs).toBe(10);
    expect(overridden.maxShards).toBe(2);
    expect(overridden.maxConnectionsPerProject).toBe(50);
  });
});
