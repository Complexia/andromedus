import type { LiveProjectLimits, LiveTier } from "./types";

const MIB = 1024 * 1024;
const GIB = 1024 * MIB;
const MAX_PROJECT_SHARDS = 1024;
export const DEFAULT_MAX_STORAGE_BYTES = 256 * MIB;
export const SANDBOX_MAX_STORAGE_BYTES = 25 * MIB;

export const TIER_REQUESTS_PER_MINUTE: Record<LiveTier | "sandbox", number> = {
  sandbox: 300,
  free: 1_200,
  payg: 3_000,
  pro: 12_000,
  scale: 60_000,
};

export const TIER_LIMIT_PRESETS: Record<LiveTier, LiveProjectLimits> = {
  free: {
    maxConnectionsPerProject: 50,
    monthlyEvents: 100_000,
    maxPayloadBytes: 64 * 1024,
    maxTopicsPerSocket: 32,
    maxRingEventsPerTopic: 100,
    maxPendingJobs: 250,
    maxShards: 4,
    maxStorageBytes: 256 * MIB,
  },
  payg: {
    maxConnectionsPerProject: 500, monthlyEvents: 100_000, maxPayloadBytes: 64 * 1024,
    maxTopicsPerSocket: 32, maxRingEventsPerTopic: 100, maxPendingJobs: 250,
    maxShards: 4, maxStorageBytes: 10 * GIB,
  },
  pro: {
    maxConnectionsPerProject: 2_500,
    monthlyEvents: 10_000_000,
    maxPayloadBytes: 256 * 1024,
    maxTopicsPerSocket: 128,
    maxRingEventsPerTopic: 500,
    maxPendingJobs: 2_500,
    maxShards: 64,
    maxStorageBytes: 50 * GIB,
  },
  scale: {
    maxConnectionsPerProject: 25_000,
    monthlyEvents: 100_000_000,
    maxPayloadBytes: 1024 * 1024,
    maxTopicsPerSocket: 512,
    maxRingEventsPerTopic: 2_000,
    maxPendingJobs: 10_000,
    maxShards: 512,
    maxStorageBytes: 500 * GIB,
  },
};

export function isValidTier(value: unknown): value is LiveTier {
  return value === "payg" || value === "free" || value === "pro" || value === "scale";
}

function positiveInt(value: unknown, fallback: number): number {
  if (typeof value === "number" && Number.isFinite(value) && value >= 1) {
    return Math.floor(value);
  }
  return fallback;
}

export function resolveProjectLimits(
  tier: LiveTier = "free",
  overrides?: Partial<LiveProjectLimits> | null,
): LiveProjectLimits {
  const base = TIER_LIMIT_PRESETS[isValidTier(tier) ? tier : "free"];
  if (!overrides) return { ...base };
  return {
    maxConnectionsPerProject: positiveInt(overrides.maxConnectionsPerProject, base.maxConnectionsPerProject),
    monthlyEvents: positiveInt(overrides.monthlyEvents, base.monthlyEvents),
    maxPayloadBytes: positiveInt(overrides.maxPayloadBytes, base.maxPayloadBytes),
    maxTopicsPerSocket: positiveInt(overrides.maxTopicsPerSocket, base.maxTopicsPerSocket),
    maxRingEventsPerTopic: positiveInt(overrides.maxRingEventsPerTopic, base.maxRingEventsPerTopic),
    maxPendingJobs: positiveInt(overrides.maxPendingJobs, base.maxPendingJobs),
    maxShards: positiveInt(overrides.maxShards, base.maxShards),
    maxStorageBytes: positiveInt(overrides.maxStorageBytes, base.maxStorageBytes ?? DEFAULT_MAX_STORAGE_BYTES),
  };
}

/**
 * Total distinct Durable Object hubs a project with `maxShards` can occupy:
 * 1 ("global") when maxShards <= 1, otherwise maxShards + 1 ("global" + shard-0..shard-(maxShards-1)).
 */
export function projectHubSlots(maxShards?: number): number {
  const safe =
    typeof maxShards === "number" && Number.isFinite(maxShards) && maxShards >= 1
      ? Math.min(MAX_PROJECT_SHARDS, Math.floor(maxShards))
      : 1;
  return safe <= 1 ? 1 : safe + 1;
}

/**
 * Divides a project-wide ceiling fairly across all possible hub slots so total
 * usage across (maxShards + 1) hubs cannot multiply beyond the project cap.
 */
export function dividePerHubCeiling(projectCeiling: number, maxShards?: number): number {
  if (!Number.isFinite(projectCeiling) || projectCeiling <= 0) return 0;
  const slots = projectHubSlots(maxShards);
  if (slots <= 1) return Math.floor(projectCeiling);
  return Math.max(1, Math.floor(projectCeiling / slots));
}

/**
 * Returns the per-hub monthly event quota for a project so multi-shard projects
 * cannot multiply their monthly event allowance by (maxShards + 1)x.
 */
export function perHubMonthlyEventsLimit(
  limits: Pick<LiveProjectLimits, "monthlyEvents" | "maxShards">,
  shardCount?: number,
): number {
  return dividePerHubCeiling(limits.monthlyEvents, shardCount ?? limits.maxShards);
}

/**
 * Resolves per-hub effective limits from project-wide limits (single-hub projects
 * with maxShards <= 1 keep the full project ceilings unchanged).
 */
export function resolvePerHubLimits(
  limits: LiveProjectLimits,
  shardCount?: number,
): LiveProjectLimits {
  return {
    ...limits,
    monthlyEvents: perHubMonthlyEventsLimit(limits, shardCount),
  };
}
