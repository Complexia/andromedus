import { LiveError, type LiveEnv, type LiveProjectConfig } from "./types";
import type { LiveSql } from "./hub-core";

const DAY = 86_400_000;
const MIB = 1024 ** 2;
type Account = Pick<LiveProjectConfig, "isAnonymous"> & Partial<Pick<LiveProjectConfig, "tier">>;

// Lifetime and per-minute quotas protect different resources. These ceilings
// bound a single project's daily activity even across regions and cold starts.
const LIMITS = {
  sandbox: { requests: 25_000, bytes: 512 * MIB, attempts: 5_000, deploys: 150 },
  free: { requests: 100_000, bytes: 2_048 * MIB, attempts: 25_000, deploys: 500 },
  pro: { requests: 2_000_000, bytes: 102_400 * MIB, attempts: 1_000_000, deploys: 2_000 },
  scale: { requests: 20_000_000, bytes: 1_024_000 * MIB, attempts: 10_000_000, deploys: 10_000 },
};

function limits(project: Account) {
  if (project.isAnonymous) return LIMITS.sandbox;
  return project.tier === "scale" || project.tier === "pro" ? LIMITS[project.tier] : LIMITS.free;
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
// respect to other hub requests. Functions use the global hub. Standalone
// storage downloads have a separate budget in each hub holding the files.
export function chargeHub(
  sql: LiveSql,
  project: Account,
  kind: "attempts" | "deploys" | "downloads",
  now: number,
  bytes = 0,
) {
  const key = "hosted_daily:" + kind;
  const row = sql.exec<{ value: string }>("SELECT value FROM _live_meta WHERE key = ?", key)[0];
  const previous = row ? JSON.parse(row.value) as DailyUsage : undefined;
  const cap = limits(project);
  const usage = kind === "downloads"
    ? reserve(previous, now, cap.requests, cap.bytes, bytes, "storage download")
    : reserve(previous, now, cap[kind], 0, 0, "function " + kind);
  sql.exec(
    "INSERT INTO _live_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    key, JSON.stringify(usage),
  );
}

/**
 * Buffered per-hub daily attempt budget tracker for live Durable Objects.
 * Preserves exact daily limits while amortizing _live_meta SQLite writes across
 * hot reads. Always persists immediately on deploys, downloads, near-limit
 * headroom, first increment, periodic batch intervals, or explicit flush.
 */
export class BufferedHubBudget {
  private attempts?: DailyUsage;
  private dirtyAttempts = 0;

  constructor(private readonly sql: LiveSql) {}

  reset(): void {
    this.attempts = undefined;
    this.dirtyAttempts = 0;
  }

  charge(project: Account, kind: "attempts" | "deploys" | "downloads", now: number, bytes = 0): void {
    if (kind !== "attempts") {
      chargeHub(this.sql, project, kind, now, bytes);
      return;
    }
    const key = "hosted_daily:attempts";
    if (!this.attempts) {
      const row = this.sql.exec<{ value: string }>("SELECT value FROM _live_meta WHERE key = ?", key)[0];
      this.attempts = row ? (JSON.parse(row.value) as DailyUsage) : undefined;
    }
    const cap = limits(project);
    const next = reserve(this.attempts, now, cap.attempts, 0, 0, "function attempts");
    this.attempts = next;
    this.dirtyAttempts++;
    const remaining = cap.attempts - next.count;
    if (this.dirtyAttempts >= 64 || remaining <= 64 || next.count === 1) {
      this.flush();
    }
  }

  flush(): void {
    if (!this.dirtyAttempts || !this.attempts) return;
    this.sql.exec(
      "INSERT INTO _live_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
      "hosted_daily:attempts",
      JSON.stringify(this.attempts),
    );
    this.dirtyAttempts = 0;
  }
}
