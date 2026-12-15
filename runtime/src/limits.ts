import type { LiveProjectLimits, LiveTier } from "./types";

const MIB = 1024 * 1024;
const GIB = 1024 * MIB;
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
