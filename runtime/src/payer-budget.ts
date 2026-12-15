import type { LiveSql } from "./hub-core";

export type Reservation = {
  payer: string;
  day: number;
  id: string;
  limit: number;
  maximum: number;
  charged?: number;
};

// This namespace is disjoint from proj:<id>:hub:<hub>. Only the parent Worker
// can address the payer object. There is no public route for its RPC method.
export function payerName(payer: string) {
  return "provider-payer:" + payer;
}

export function updateBudget(sql: LiveSql, request: Reservation, now: number): boolean {
  const { day, id, limit, maximum, charged } = request;
  if (
    day !== Math.floor(now / 86_400_000) ||
    ![maximum, limit].every((n) => Number.isSafeInteger(n) && n > 0)
  )
    return false;
  return sql.transactionSync!(() => {
    sql.exec(
      "CREATE TABLE IF NOT EXISTS _payer_daily (day INTEGER PRIMARY KEY, cents INTEGER, ceiling INTEGER)",
    );
    sql.exec("CREATE TABLE IF NOT EXISTS _payer_pending (id TEXT PRIMARY KEY, day INTEGER, maximum INTEGER)");
    sql.exec("CREATE INDEX IF NOT EXISTS _payer_pending_day ON _payer_pending(day)");
    if (charged !== undefined) {
      if (!Number.isSafeInteger(charged) || charged < 0 || charged > maximum) return false;
      const pending = sql.exec(
        "DELETE FROM _payer_pending WHERE id=? AND day=? AND maximum=? RETURNING id",
        id,
        day,
        maximum,
      );
      if (!pending.length) return false;
      sql.exec("UPDATE _payer_daily SET cents=cents-? WHERE day=?", maximum - charged, day);
      return true;
    }
    sql.exec("DELETE FROM _payer_daily WHERE day<?", day);
    sql.exec(
      "DELETE FROM _payer_pending WHERE rowid IN (SELECT rowid FROM _payer_pending WHERE day<? LIMIT 16)",
      day,
    );
    // An older Worker with a higher limit cannot undo a lower cap during a rollout.
    sql.exec(
      `INSERT INTO _payer_daily VALUES (?,0,?) ON CONFLICT(day) DO UPDATE
      SET ceiling=MIN(ceiling,excluded.ceiling)`,
      day,
      limit,
    );
    const reserved = sql.exec(
      "UPDATE _payer_daily SET cents=cents+? WHERE day=? AND cents<=ceiling-? RETURNING day",
      maximum,
      day,
      maximum,
    );
    if (!reserved.length) return false;
    sql.exec("INSERT INTO _payer_pending VALUES (?,?,?)", id, day, maximum);
    return true;
  });
}
