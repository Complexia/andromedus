import { describe, expect, test } from "bun:test";
import { resolveProjectLimits, SANDBOX_MAX_STORAGE_BYTES, TIER_LIMIT_PRESETS } from "./limits";
import {
  listPossibleProjectHubs,
  projectHubObjectName,
  resolveBoundedHubForKey,
  resolveHubName,
} from "./sharding";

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

    // Explicit hub validated, custom hub names deterministically bounded to maxShards,
    // and explicit shard-<N> index checked against maxShards
    expect(resolveHubName({ hub: "room:vip", maxShards: 4 })).toMatch(/^shard-[0-3]$/);
    expect(resolveHubName({ hub: "room:vip", maxShards: 1 })).toBe("global");
    expect(resolveHubName({ hub: "global", maxShards: 4 })).toBe("global");
    expect(resolveHubName({ hub: "shard-3", maxShards: 4 })).toBe("shard-3");
    expect(() => resolveHubName({ hub: "shard-4", maxShards: 4 })).toThrow(/maxShards/);

    // Bounded key helper & enumerable shard list for full storage purge
    expect(resolveBoundedHubForKey("wf:abc", 1)).toBe("global");
    expect(resolveBoundedHubForKey("wf:abc", 4)).toMatch(/^shard-[0-3]$/);
    expect(listPossibleProjectHubs(1)).toEqual(["global"]);
    expect(listPossibleProjectHubs(3)).toEqual(["global", "shard-0", "shard-1", "shard-2"]);
  });

  test("Wave 5: canonicalizes shard hub names, maps maxShards<=1 to global, and blocks leading-zero bypasses", () => {
    // When maxShards <= 1, explicit shard-* MUST map to "global" matching listPossibleProjectHubs(1)
    expect(resolveHubName({ hub: "shard-0", maxShards: 1 })).toBe("global");
    expect(resolveHubName({ hub: "shard-00", maxShards: 1 })).toBe("global");
    expect(resolveHubName({ hub: "shard-3", maxShards: 1 })).toBe("global");
    expect(resolveHubName({ shardKey: "k", maxShards: 1 })).toBe("global");

    // Leading-zero shard names never escape canonical shard-0..(maxShards-1)
    const allowed4 = new Set(listPossibleProjectHubs(4));
    for (const candidate of ["shard-00", "shard-01", "shard-000", "shard-0002", "shard-000000"]) {
      const resolved = resolveHubName({ hub: candidate, maxShards: 4 });
      expect(allowed4.has(resolved)).toBe(true);
      expect(resolved).toMatch(/^shard-[0-3]$/);
      // Must NOT return the raw non-canonical leading-zero string
      expect(resolved).not.toBe(candidate);
    }

    // Invariant: for every maxShards and input that resolves, result is in listPossibleProjectHubs(maxShards)
    for (const maxShards of [1, 2, 4, 8, 2000]) {
      const allowed = new Set(listPossibleProjectHubs(maxShards));
      const inputs = [
        { hub: "global" },
        { hub: "shard-0" },
        { hub: "shard-00" },
        { hub: "shard-01" },
        { hub: "custom:room" },
        { shardKey: "user:42" },
        { topic: "chat:lobby", shardConfig: { strategy: "auto" as const, shardCount: 32 } },
        {},
      ];
      for (const inp of inputs) {
        const resolved = resolveHubName({ ...inp, maxShards });
        expect(allowed.has(resolved)).toBe(true);
      }
    }
  });

  test("tier presets match Free, Pro, and Scale specifications", () => {
    const MIB = 1024 * 1024;
    const GIB = 1024 * MIB;
    expect(SANDBOX_MAX_STORAGE_BYTES).toBe(25 * MIB);
    expect(TIER_LIMIT_PRESETS.free).toEqual({
      maxConnectionsPerProject: 50,
      monthlyEvents: 100_000,
      maxPayloadBytes: 64 * 1024,
      maxTopicsPerSocket: 32,
      maxRingEventsPerTopic: 100,
      maxPendingJobs: 250,
      maxShards: 4,
      maxStorageBytes: 256 * MIB,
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
