import type { LiveSql } from "./hub-core";

// Unlike the 500-entry execution log, the cost of reading this window does
// not depend on traffic. Never persist identities or function arguments here.
const HOURS = 7 * 24;
const HOUR = 3_600_000;
const SINCE = "function_analytics_since";

type Hour = {
  ts: number;
  queries: number;
  mutations: number;
  actions: number;
  failures: number;
  durationMs: number;
  authenticatedCalls: number;
};

export function initFunctionAnalytics(sql: LiveSql, now: number) {
  sql.exec(`CREATE TABLE IF NOT EXISTS _live_function_hours (
    ts INTEGER PRIMARY KEY,
    queries INTEGER NOT NULL,
    mutations INTEGER NOT NULL,
    actions INTEGER NOT NULL,
    failures INTEGER NOT NULL,
    durationMs INTEGER NOT NULL,
    authenticatedCalls INTEGER NOT NULL
  )`);
  if (sql.exec("SELECT 1 FROM _live_meta WHERE key = ?", SINCE).length) return;

  // On upgrade only the tail is known. Preserve it, including the partial
  // first hour, and expose the actual coverage boundary to the console.
  sql.exec(`INSERT OR REPLACE INTO _live_function_hours
    SELECT ts - ts % ? AS hour, SUM(kind = 'query'), SUM(kind = 'mutation'), SUM(kind = 'action'),
           SUM(ok = 0), SUM(duration_ms), SUM(user_id IS NOT NULL AND user_id != '')
    FROM _live_exec_logs
    WHERE ts >= ? AND kind IN ('query','mutation','action')
    GROUP BY hour`, HOUR, startOfWindow(now));
  sql.exec(`INSERT INTO _live_meta (key, value)
    SELECT ?, COALESCE(MIN(ts), ?) FROM _live_exec_logs`, SINCE, now);
}

function startOfWindow(now: number) {
  return now - now % HOUR - (HOURS - 1) * HOUR;
}

/** One local upsert per hosted invocation, optionally batched in memory and flushed on read/batch/alarm. */
export class FunctionAnalytics {
  private lastPruneHour?: number;
  private pending = new Map<number, Hour>();
  private pendingCount = 0;

  constructor(private readonly sql: LiveSql, private readonly deferred = false) {}

  record(ts: number, kind: string, durationMs: number, ok: boolean, authenticated: boolean) {
    if (kind !== "query" && kind !== "mutation" && kind !== "action") return;
    const hour = ts - ts % HOUR;
    if (!this.deferred) {
      this.writeBucket({
        ts: hour,
        queries: Number(kind === "query"),
        mutations: Number(kind === "mutation"),
        actions: Number(kind === "action"),
        failures: Number(!ok),
        durationMs,
        authenticatedCalls: Number(authenticated),
      });
      return;
    }
    let bucket = this.pending.get(hour);
    if (!bucket) {
      bucket = { ts: hour, queries: 0, mutations: 0, actions: 0, failures: 0, durationMs: 0, authenticatedCalls: 0 };
      this.pending.set(hour, bucket);
    }
    if (kind === "query") bucket.queries++;
    else if (kind === "mutation") bucket.mutations++;
    else bucket.actions++;
    if (!ok) bucket.failures++;
    bucket.durationMs += durationMs;
    if (authenticated) bucket.authenticatedCalls++;
    this.pendingCount++;
    if (this.pendingCount >= 64) this.flush();
  }

  private writeBucket(b: Hour) {
    this.sql.exec(`INSERT INTO _live_function_hours VALUES (?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(ts) DO UPDATE SET
        queries = queries + excluded.queries,
        mutations = mutations + excluded.mutations,
        actions = actions + excluded.actions,
        failures = failures + excluded.failures,
        durationMs = durationMs + excluded.durationMs,
        authenticatedCalls = authenticatedCalls + excluded.authenticatedCalls`,
      b.ts, b.queries, b.mutations, b.actions, b.failures, b.durationMs, b.authenticatedCalls);
    if (b.ts !== this.lastPruneHour) {
      this.sql.exec("DELETE FROM _live_function_hours WHERE ts < ?", startOfWindow(b.ts));
      this.lastPruneHour = b.ts;
    }
  }

  flush() {
    if (!this.pending.size) return;
    const entries = [...this.pending.values()];
    this.pending.clear();
    this.pendingCount = 0;
    for (const b of entries) this.writeBucket(b);
  }

  clearPending() {
    this.pending.clear();
    this.pendingCount = 0;
  }

  read(now: number) {
    this.flush();
    const start = startOfWindow(now);
    const coverage = this.sql.exec<{ value: string }>(
      "SELECT value FROM _live_meta WHERE key = ?", SINCE,
    )[0];
    const rows = this.sql.exec<Hour>(
      "SELECT * FROM _live_function_hours WHERE ts BETWEEN ? AND ?", start, now,
    );
    const byTime = new Map(rows.map((h) => [h.ts, h]));
    const buckets = Array.from({ length: HOURS }, (_, i) => {
      const ts = start + i * HOUR;
      const hour = byTime.get(ts) ?? {
        ts, queries: 0, mutations: 0, actions: 0, failures: 0, durationMs: 0, authenticatedCalls: 0,
      };
      return { ...hour, calls: hour.queries + hour.mutations + hour.actions };
    });
    return { since: Math.max(start, Number(coverage?.value ?? now)), buckets };
  }
}
