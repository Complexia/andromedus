import { dividePerHubCeiling } from "./limits";
import type { LiveSql } from "./hub-core";

export type Reservation = {
  payer: string;
  day: number;
  id: string;
  limit: number;
  maximum: number;
  charged?: number;
  /** Optional project-wide daily cap (cents) enforced centrally across all shards. */
  project?: string;
  projectLimit?: number;
  /** Optional per-subject daily cap (cents) enforced centrally across all shards. */
  subject?: string;
  subjectLimit?: number;
};

/**
 * Scales a per-hub local spend ceiling across `(maxShards + 1)` hubs when local
 * pre-checks are used alongside central `updateBudget` enforcement.
 */
export function scaleHubSpendCap(capCents: number, maxShards?: number): number {
  return dividePerHubCeiling(capCents, maxShards);
}

// This namespace is disjoint from proj:<id>:hub:<hub>. Only the parent Worker
// can address the payer object. There is no public route for its RPC method.
export function payerName(payer: string) {
  return "provider-payer:" + payer;
}

function buildScopes(request: Reservation): Array<[string, number]> | null {
  const scopes: Array<[string, number]> = [];
  if (request.projectLimit !== undefined) {
    if (
      typeof request.project !== "string" ||
      !request.project ||
      !Number.isSafeInteger(request.projectLimit) ||
      request.projectLimit <= 0
    ) {
      return null;
    }
    scopes.push(["project:" + request.project, request.projectLimit]);
  }
  if (request.subjectLimit !== undefined) {
    if (
      typeof request.project !== "string" ||
      !request.project ||
      typeof request.subject !== "string" ||
      !Number.isSafeInteger(request.subjectLimit) ||
      request.subjectLimit <= 0
    ) {
      return null;
    }
    scopes.push(["subject:" + request.project + ":" + request.subject, request.subjectLimit]);
  }
  return scopes;
}

const payerSqlState = new WeakMap<LiveSql, { initialized: boolean; lastCleanedDay: number }>();

export function updateBudget(sql: LiveSql, request: Reservation, now: number): boolean {
  const { day, id, limit, maximum, charged } = request;
  if (
    day !== Math.floor(now / 86_400_000) ||
    ![maximum, limit].every((n) => Number.isSafeInteger(n) && n > 0)
  )
    return false;
  const scopes = buildScopes(request);
  if (scopes === null) return false;
  let state = payerSqlState.get(sql);
  if (!state) {
    state = { initialized: false, lastCleanedDay: -1 };
    payerSqlState.set(sql, state);
  }
  return sql.transactionSync!(() => {
    if (!state.initialized) {
      sql.exec(
        "CREATE TABLE IF NOT EXISTS _payer_daily (day INTEGER PRIMARY KEY, cents INTEGER, ceiling INTEGER)",
      );
      sql.exec("CREATE TABLE IF NOT EXISTS _payer_pending (id TEXT PRIMARY KEY, day INTEGER, maximum INTEGER)");
      sql.exec("CREATE INDEX IF NOT EXISTS _payer_pending_day ON _payer_pending(day)");
      sql.exec(
        "CREATE TABLE IF NOT EXISTS _payer_scope_daily (scope TEXT PRIMARY KEY, day INTEGER, cents INTEGER, ceiling INTEGER)",
      );
      sql.exec("CREATE INDEX IF NOT EXISTS _payer_scope_daily_day ON _payer_scope_daily(day)");
      sql.exec(
        "CREATE TABLE IF NOT EXISTS _payer_pending_scopes (id TEXT NOT NULL, scope TEXT NOT NULL, day INTEGER NOT NULL, PRIMARY KEY (id, scope))",
      );
      sql.exec("CREATE INDEX IF NOT EXISTS _payer_pending_scopes_day ON _payer_pending_scopes(day)");
      state.initialized = true;
    }
    if (charged !== undefined) {
      if (!Number.isSafeInteger(charged) || charged < 0 || charged > maximum) return false;
      const pending = sql.exec(
        "DELETE FROM _payer_pending WHERE id=? AND day=? AND maximum=? RETURNING id",
        id,
        day,
        maximum,
      );
      if (!pending.length) return false;
      const refund = maximum - charged;
      sql.exec("UPDATE _payer_daily SET cents=cents-? WHERE day=?", refund, day);
      const pendingScopes = sql.exec<{ scope: string }>(
        "DELETE FROM _payer_pending_scopes WHERE id=? AND day=? RETURNING scope",
        id,
        day,
      );
      for (const row of pendingScopes) {
        sql.exec(
          "UPDATE _payer_scope_daily SET cents=MAX(0, cents-?) WHERE scope=? AND day=?",
          refund,
          row.scope,
          day,
        );
      }
      return true;
    }
    if (state.lastCleanedDay !== day) {
      sql.exec("DELETE FROM _payer_daily WHERE day<?", day);
      sql.exec("DELETE FROM _payer_scope_daily WHERE day<?", day);
      sql.exec(
        "DELETE FROM _payer_pending WHERE rowid IN (SELECT rowid FROM _payer_pending WHERE day<? LIMIT 16)",
        day,
      );
      sql.exec(
        "DELETE FROM _payer_pending_scopes WHERE rowid IN (SELECT rowid FROM _payer_pending_scopes WHERE day<? LIMIT 32)",
        day,
      );
      state.lastCleanedDay = day;
    }
    // An older Worker with a higher limit cannot undo a lower cap during a rollout.
    sql.exec(
      `INSERT INTO _payer_daily VALUES (?,0,?) ON CONFLICT(day) DO UPDATE
      SET ceiling=MIN(ceiling,excluded.ceiling)`,
      day,
      limit,
    );
    for (const [scope, scopeLimit] of scopes) {
      sql.exec(
        `INSERT INTO _payer_scope_daily VALUES (?,?,0,?) ON CONFLICT(scope) DO UPDATE
        SET day=excluded.day,
            cents=CASE WHEN _payer_scope_daily.day < excluded.day THEN 0 ELSE _payer_scope_daily.cents END,
            ceiling=CASE WHEN _payer_scope_daily.day < excluded.day THEN excluded.ceiling ELSE MIN(_payer_scope_daily.ceiling, excluded.ceiling) END`,
        scope,
        day,
        scopeLimit,
      );
    }
    // Check payer and all scoped ceilings before mutating any spend counters so
    // a rejection never partially debits another scope.
    const payerRow = sql.exec<{ cents: number; ceiling: number }>(
      "SELECT cents, ceiling FROM _payer_daily WHERE day=?",
      day,
    )[0];
    if (!payerRow || payerRow.cents > payerRow.ceiling - maximum) return false;
    for (const [scope] of scopes) {
      const scopeRow = sql.exec<{ cents: number; ceiling: number }>(
        "SELECT cents, ceiling FROM _payer_scope_daily WHERE scope=? AND day=?",
        scope,
        day,
      )[0];
      if (!scopeRow || scopeRow.cents > scopeRow.ceiling - maximum) return false;
    }
    sql.exec("UPDATE _payer_daily SET cents=cents+? WHERE day=?", maximum, day);
    sql.exec("INSERT INTO _payer_pending VALUES (?,?,?)", id, day, maximum);
    for (const [scope] of scopes) {
      sql.exec(
        "UPDATE _payer_scope_daily SET cents=cents+? WHERE scope=? AND day=?",
        maximum,
        scope,
        day,
      );
      sql.exec("INSERT INTO _payer_pending_scopes VALUES (?,?,?)", id, scope, day);
    }
    return true;
  });
}
