import type { LiveSql } from "./hub-core";

// Unlike the 500-entry execution log, the cost of reading this window does
// not depend on traffic. Never persist identities or function arguments here.
const HOURS = 7 * 24;
const HOUR = 3_600_000;
const NAMED_SINCE = "function_names_since";
const MAX_NAMES = 128;
type FunctionCount = { measured?: number; rowsRead?: number; rowsWritten?: number; target: string; calls: number; failures: number; durationMs: number };
const CHECKPOINT = "function_analytics_pending_v1";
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
  sql.exec(`CREATE TABLE IF NOT EXISTS _live_function_names (
    ts INTEGER NOT NULL, target TEXT NOT NULL, calls INTEGER NOT NULL,
    failures INTEGER NOT NULL, durationMs INTEGER NOT NULL,
    PRIMARY KEY(ts, target)
  )`);
  // Keep the existing five-column INSERT compatible with older runtimes.
  sql.exec(`CREATE TABLE IF NOT EXISTS _live_function_usage (
    ts INTEGER NOT NULL, target TEXT NOT NULL, measured INTEGER NOT NULL,
    rowsRead INTEGER NOT NULL, rowsWritten INTEGER NOT NULL, PRIMARY KEY(ts, target)
  )`);
  // The aggregate counters predate named totals. Don't imply complete
  // historical coverage by treating the retained log tail as all calls.
  sql.exec("INSERT INTO _live_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING", NAMED_SINCE, String(now));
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

/** Keep one cumulative checkpoint for the active hour, then archive it atomically. */
export class FunctionAnalytics {
  private lastPruneHour?: number;
  private pending = new Map<number, Hour>();
  private pendingCount = 0;
  private checkpointed = 0;
  private checkpointQueued = false;
  private named = new Map<number, Map<string, FunctionCount>>();
  private knownHour?: number;
  private knownNames = new Set<string>();

  constructor(private readonly sql: LiveSql, private readonly deferred = false) {}

  record(ts: number, kind: string, durationMs: number, ok: boolean, authenticated: boolean, target = "", detail?: unknown) {
    if (kind !== "query" && kind !== "mutation" && kind !== "action") return;
    const hour = ts - ts % HOUR;
    if (hour !== this.knownHour) {
      if (this.pending.size && !this.pending.has(hour)) this.flush();
      const names = this.sql.exec<{target: string}>("SELECT target FROM _live_function_names WHERE ts = ?", hour);
      this.knownNames = new Set(names.map(row => row.target).filter(Boolean));
      for (const target of this.named.get(hour)?.keys() ?? []) if (target) this.knownNames.add(target);
      this.knownHour = hour;
    }
    // Bound cardinality even if many distinct unknown paths are requested.
    // The empty path is a combined overflow bucket, never a clickable target.
    if (this.knownNames.size >= MAX_NAMES && !this.knownNames.has(target)) target = "";
    if (target) this.knownNames.add(target);
    let names = this.named.get(hour);
    if (!names) this.named.set(hour, names = new Map());
    const item = names.get(target) ?? { target, calls: 0, failures: 0, durationMs: 0 };
    item.calls++;
    const trace = detail as { rowsRead?: number; rowsWritten?: number; batchWaitMs?: number } | undefined;
    if (typeof trace?.rowsRead === "number" && typeof trace.rowsWritten === "number") {
      item.measured = (item.measured ?? 0) + 1;
      item.rowsRead = (item.rowsRead ?? 0) + trace.rowsRead;
      item.rowsWritten = (item.rowsWritten ?? 0) + trace.rowsWritten;
    }
    if (!ok) item.failures++;
    item.durationMs += durationMs;
    names.set(target, item);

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
    if (this.pendingCount % 64 === 0) {
      if (trace?.batchWaitMs === undefined) this.checkpoint();
      // Up to 256 final replies can resolve in the same turn. Checkpoint
      // their cumulative counters once, before yielding to the next event.
      else if (!this.checkpointQueued) {
        this.checkpointQueued = true;
        queueMicrotask(() => {
          this.checkpointQueued = false;
          try { this.checkpoint(); } catch { /* Retain the counters for the next flush. */ }
        });
      }
    }
  }

  // Ordinary idle periods and hibernation do not end a reporting hour.
  // Reuse the existing recovery format so older Workers can still fold it.
  checkpoint() {
    if (this.pendingCount === this.checkpointed) return;
    const bucket = this.pending.values().next().value;
    if (!bucket) return;
    const names = this.named.get(bucket.ts)!;
    if (!this.sql.transactionSync || names.size > 16) return this.flush();
    this.sql.exec(`INSERT INTO _live_meta (key, value) VALUES (?, ?)
      ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      CHECKPOINT, JSON.stringify([bucket, [...names.values()]]));
    this.checkpointed = this.pendingCount;
  }

  recover() {
    if (this.pending.size) return;
    const row = this.sql.exec<{value:string}>("SELECT value FROM _live_meta WHERE key = ?", CHECKPOINT)[0];
    if (!row) return;
    const [bucket, counts]: [Hour, FunctionCount[]] = JSON.parse(row.value);
    this.pending.set(bucket.ts, bucket);
    this.named.set(bucket.ts, new Map(counts.map(item => [item.target, item])));
    this.pendingCount = this.checkpointed = bucket.queries + bucket.mutations + bucket.actions;
    if (!this.deferred || !this.sql.transactionSync) this.flush();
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
    for (const item of this.named.get(b.ts)?.values() ?? []) {
      this.sql.exec(`INSERT INTO _live_function_names VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(ts, target) DO UPDATE SET calls = calls + excluded.calls,
          failures = failures + excluded.failures, durationMs = durationMs + excluded.durationMs`,
        b.ts, item.target, item.calls, item.failures, item.durationMs);
      if (item.measured) this.sql.exec(`INSERT INTO _live_function_usage VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(ts, target) DO UPDATE SET measured = measured + excluded.measured,
          rowsRead = rowsRead + excluded.rowsRead, rowsWritten = rowsWritten + excluded.rowsWritten`,
        b.ts, item.target, item.measured, item.rowsRead, item.rowsWritten);
    }
    if (!this.deferred) this.named.delete(b.ts);
    if (b.ts !== this.lastPruneHour) {
      this.sql.exec("DELETE FROM _live_function_usage WHERE ts < ?", startOfWindow(b.ts));
      this.sql.exec("DELETE FROM _live_function_names WHERE ts < ?", startOfWindow(b.ts));
      this.sql.exec("DELETE FROM _live_function_hours WHERE ts < ?", startOfWindow(b.ts));
      this.lastPruneHour = b.ts;
    }
  }

  flush() {
    if (!this.pending.size) return;
    const write = () => {
      for (const b of this.pending.values()) this.writeBucket(b);
      if (this.checkpointed) this.sql.exec("DELETE FROM _live_meta WHERE key = ?", CHECKPOINT);
    };
    if (this.sql.transactionSync) this.sql.transactionSync(write);
    else write();
    this.named.clear();
    this.checkpointed = 0;
    this.pending.clear();
    this.pendingCount = 0;
  }

  clearPending() {
    this.checkpointed = 0;
    this.named.clear();
    this.knownHour = undefined;
    this.knownNames.clear();
    this.pending.clear();
    this.pendingCount = 0;
  }

  read(now: number) {
    // Include the active checkpoint before ranking functions. A dashboard
    // read must not expand a single durable counter set into three tables.
    this.checkpoint();
    const active = this.pending.values().next().value;
    const counts = active && JSON.stringify([...this.named.get(active.ts)!.values()]);
    const start = startOfWindow(now);
    const coverage = this.sql.exec<{ value: string }>(
      "SELECT value FROM _live_meta WHERE key = ?", SINCE,
    )[0];
    const rows = this.sql.exec<Hour>(
      "SELECT * FROM _live_function_hours WHERE ts BETWEEN ? AND ?", start, now,
    );
    const byTime = new Map(rows.map((h) => [h.ts, h]));
    if (active) {
      const previous = byTime.get(active.ts);
      if (previous) {
        for (const field of ["queries", "mutations", "actions", "failures", "durationMs", "authenticatedCalls"] as const)
          previous[field] += active[field];
      } else byTime.set(active.ts, active);
    }
    const buckets = Array.from({ length: HOURS }, (_, i) => {
      const ts = start + i * HOUR;
      const hour = byTime.get(ts) ?? {
        ts, queries: 0, mutations: 0, actions: 0, failures: 0, durationMs: 0, authenticatedCalls: 0,
      };
      return { ...hour, calls: hour.queries + hour.mutations + hour.actions };
    });
    const namedSince = this.sql.exec<{value: string}>("SELECT value FROM _live_meta WHERE key = ?", NAMED_SINCE)[0];
    const functions = [6, 24, HOURS].map(hours => {
      const from = now - now % HOUR - (hours - 1) * HOUR;
      const include = active && active.ts >= from && active.ts <= now;
      const rows = this.sql.exec<FunctionCount>(
        `SELECT target, SUM(calls) AS calls, SUM(failures) AS failures, SUM(durationMs) AS durationMs,
                SUM(measured) AS measured, SUM(rowsRead) AS rowsRead, SUM(rowsWritten) AS rowsWritten
         FROM (
           SELECT target, calls, failures, durationMs, measured, rowsRead, rowsWritten
           FROM _live_function_names LEFT JOIN _live_function_usage USING (ts, target) WHERE ts BETWEEN ? AND ?
           ${include ? `UNION ALL
             SELECT json_extract(value, '$.target'), json_extract(value, '$.calls'), json_extract(value, '$.failures'),
                    json_extract(value, '$.durationMs'), json_extract(value, '$.measured'),
                    json_extract(value, '$.rowsRead'), json_extract(value, '$.rowsWritten') FROM json_each(?)` : ""}
         ) GROUP BY target ORDER BY calls DESC, target LIMIT 101`, from, now, ...(include ? [counts] : []));
      return { hours, since: Math.max(from, Number(namedSince?.value ?? now)),
        truncated: rows.length > 100, rows: rows.slice(0, 100).map(({measured, rowsRead, rowsWritten, ...row}) =>
          measured ? { ...row, measured, rowsRead, rowsWritten } : row) };
    });
    return { since: Math.max(start, Number(coverage?.value ?? now)), buckets, functions };
  }
}
