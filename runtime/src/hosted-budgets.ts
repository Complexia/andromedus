import { dividePerHubCeiling, projectHubSlots } from "./limits";
import { LiveError, type LiveEnv, type LiveProjectConfig, type LiveProjectLimits, type LiveProjectShardConfig } from "./types";
import type { LiveSql } from "./hub-core";

const DAY = 86_400_000;
const MIB = 1024 ** 2;
export type HostedBudgetProject = Pick<LiveProjectConfig, "isAnonymous"> &
  Partial<Pick<LiveProjectConfig, "tier">> & {
    limits?: Partial<Pick<LiveProjectLimits, "maxShards">>;
    shardConfig?: Partial<Pick<LiveProjectShardConfig, "shardCount">>;
    hub?: string;
  };
type Account = HostedBudgetProject;

// Lifetime and per-minute quotas protect different resources. These ceilings
// bound a single project's daily activity even across regions and cold starts.
export const HOSTED_DAILY_LIMITS = {
  sandbox: { requests: 25_000, bytes: 512 * MIB, attempts: 5_000, deploys: 150 },
  free: { requests: 100_000, bytes: 2_048 * MIB, attempts: 25_000, deploys: 500 },
  payg: { requests: 500_000, bytes: 25_600 * MIB, attempts: 250_000, deploys: 1_000 },
  pro: { requests: 2_000_000, bytes: 102_400 * MIB, attempts: 1_000_000, deploys: 2_000 },
  scale: { requests: 20_000_000, bytes: 1_024_000 * MIB, attempts: 10_000_000, deploys: 10_000 },
} as const;

export function dailyHostedLimits(project: Account) {
  if (project.isAnonymous) return HOSTED_DAILY_LIMITS.sandbox;
  if (project.tier === "scale" || project.tier === "pro" || project.tier === "payg") {
    return HOSTED_DAILY_LIMITS[project.tier];
  }
  return HOSTED_DAILY_LIMITS.free;
}

/**
 * Per-hub daily ceilings for sharded hubs. Divides per-hub attempt and download
 * quotas by `projectHubSlots(maxShards)` so multi-shard projects cannot multiply
 * their daily allowance by `(maxShards + 1)x`. Single-hub projects (`maxShards <= 1`
 * or omitted) receive the full project ceiling unchanged.
 */
export function hubDailyLimits(project: Account, shardCount?: number) {
  const base = dailyHostedLimits(project);
  // Anonymous sandboxes are strictly single-hub (maxShards = 1).
  if (project.isAnonymous && shardCount === undefined) return base;
  // Single-hub "global" projects without active multi-shard routing keep full project daily ceilings.
  const isGlobalUnsharded =
    shardCount === undefined &&
    project.hub === "global" &&
    (project.shardConfig?.shardCount ?? 1) <= 1;
  if (isGlobalUnsharded) return base;
  const effectiveMaxShards = shardCount ?? project.limits?.maxShards;
  if (projectHubSlots(effectiveMaxShards) <= 1) return base;
  const divideDeploys = shardCount !== undefined || (project.hub !== undefined && project.hub !== "global");
  return {
    requests: dividePerHubCeiling(base.requests, effectiveMaxShards),
    bytes: dividePerHubCeiling(base.bytes, effectiveMaxShards),
    attempts: dividePerHubCeiling(base.attempts, effectiveMaxShards),
    deploys: divideDeploys ? dividePerHubCeiling(base.deploys, effectiveMaxShards) : base.deploys,
  };
}

function limits(project: Account) {
  return dailyHostedLimits(project);
}

function enabled(flag?: string) {
  return flag === "1" || flag?.toLowerCase() === "true";
}

export function previewsDisabled(env: LiveEnv, project: Account) {
  return !!project.isAnonymous && enabled(env.LIVE_DISABLE_ANONYMOUS_PREVIEWS);
}

export function functionsDisabled(env: LiveEnv) {
  return enabled(env.LIVE_DISABLE_HOSTED_FUNCTIONS);
}

export interface DailyUsage {
  day: number;
  count: number;
  bytes: number;
}

// Reserve before work. Failed attempts and cancelled downloads are charged.
// Only one record per meter is retained. Never reset on clock regression.
function reserve(
  prior: DailyUsage | undefined,
  now: number,
  countLimit: number,
  byteLimit: number,
  bytes: number,
  name: string,
): DailyUsage {
  const day = Math.floor(now / DAY);
  const valid = (n: number) => Number.isSafeInteger(n) && n >= 0;
  if (!valid(bytes) || !valid(day) || (prior !== undefined && (
    !prior || !valid(prior.day) || !valid(prior.count) || !valid(prior.bytes)
  ))) throw new LiveError("unavailable", "Daily usage unavailable.");
  const used = prior && prior.day >= day ? prior : { day, count: 0, bytes: 0 };
  if (used.count >= countLimit || used.bytes + bytes > byteLimit) {
    throw new LiveError("limit_exceeded", "Daily " + name + " limit reached. Retry after midnight UTC.");
  }
  return { day: used.day, count: used.count + 1, bytes: used.bytes + bytes };
}

export function reserveRead(prior: DailyUsage | undefined, project: Account, bytes: number, now: number) {
  const cap = limits(project);
  return reserve(prior, now, cap.requests, cap.bytes, bytes, "hosting");
}

// Synchronous SQL and no await make the read/modify/write indivisible with
// respect to other hub requests. Multi-shard hubs divide per-hub daily ceilings
// across `projectHubSlots(maxShards)` so total daily activity stays bounded.
export function chargeHub(
  sql: LiveSql,
  project: Account,
  kind: "attempts" | "deploys" | "downloads",
  now: number,
  bytes = 0,
  shardCount?: number,
) {
  const key = "hosted_daily:" + kind;
  const row = sql.exec<{ value: string }>("SELECT value FROM _live_meta WHERE key = ?", key)[0];
  const previous = row ? JSON.parse(row.value) as DailyUsage : undefined;
  const cap = hubDailyLimits(project, shardCount);
  const usage = kind === "downloads"
    ? reserve(previous, now, cap.requests, cap.bytes, bytes, "storage download")
    : reserve(previous, now, cap[kind], 0, 0, "function " + kind);
  sql.exec(
    "INSERT INTO _live_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    key, JSON.stringify(usage),
  );
}

// The persisted count is an upper bound. Only this live hub may spend the
// unused part. A restart forfeits that headroom rather than minting quota.
// Reservations affect the daily safety limit only, never billable usage.
export class BufferedHubBudget {
  private attempts?: DailyUsage;
  private reserved = 0;
  private run = 0;

  constructor(private readonly sql: LiveSql) {}

  reset(): void {
    this.attempts = undefined;
    this.reserved = this.run = 0;
  }

  charge(
    project: Account,
    kind: "attempts" | "deploys" | "downloads",
    now: number,
    bytes = 0,
    shardCount?: number,
  ): void {
    if (kind !== "attempts") {
      chargeHub(this.sql, project, kind, now, bytes, shardCount);
      return;
    }
    if (!this.attempts) {
      const row = this.sql.exec<{ value: string }>("SELECT value FROM _live_meta WHERE key = ?", "hosted_daily:attempts")[0];
      this.attempts = row ? JSON.parse(row.value) as DailyUsage : undefined;
    }
    const limit = hubDailyLimits(project, shardCount).attempts;
    const next = reserve(this.attempts, now, limit, 0, 0, "function attempts");
    const run = next.day === this.attempts?.day ? this.run + 1 : 1;
    if (run === 1 || next.count > this.reserved) {
      // No speculative capacity for one-off calls. Ramp up only under
      // sustained load. Even at the ceiling never reserve past the cap.
      const target = run === 1 ? 1 : run < 10 ? 8 : run < 138 ? 128 : 512;
      const size = Math.min(target, Math.max(1, Math.floor(limit / 64)));
      this.persist({ ...next, count: Math.min(limit, next.count + size - 1) });
    }
    this.attempts = next;
    this.run = run;
  }

  private persist(usage: DailyUsage) {
    this.sql.exec(
      "INSERT INTO _live_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
      "hosted_daily:attempts",
      JSON.stringify(usage),
    );
    this.reserved = usage.count;
  }

  flush(): void {
    if (this.attempts && this.run && this.reserved !== this.attempts.count) this.persist(this.attempts);
    this.run = 0;
  }
}
