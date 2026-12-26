import { deliverInvalidations } from "./invalidation-relay.js";
import { invalidateRealtimeTopics, type RealtimeRequestOptions } from "./realtime.js";

export interface InvalidationSource {
  schema?: string;
  table: string;
  /** A trusted, opaque tenant ID column. Never use row content as a topic. */
  tenantColumn: string;
  /** e.g. "team". Must match the scoped runtime configuration. */
  prefix: string;
  suffix: string;
}

function identifier(value: string) {
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(value)) throw new Error("Invalid SQL identifier");
  return '"' + value + '"';
}

/** Apply inside a migration. The outbox contains only topic names, timestamps and sequence IDs. */
export function generateInvalidationSql(source: InvalidationSource): string {
  const { schema = "public", table, tenantColumn, prefix, suffix } = source;
  if (![prefix, suffix].every(s => /^[a-zA-Z][a-zA-Z0-9_-]{0,63}$/.test(s))) {
    throw new Error("Invalid topic component");
  }
  // Keep every generated topic within the runtime limit, including both separators.
  const maxId = Math.min(120, 128 - prefix.length - suffix.length - 2);
  if (maxId < 1) throw new Error("Topic components leave no room for a tenant ID");
  const ns = identifier(schema);
  const relation = ns + "." + identifier(table);
  const tenant = identifier(tenantColumn);
  const outbox = ns + '."_andromedus_invalidations"';
  // One routing rule per source table. Each trigger has a separate, schema-local function.
  const fn = ns + "." + identifier("_amd_hint_" + table);
  return `CREATE TABLE IF NOT EXISTS ${outbox} (
    seq bigserial PRIMARY KEY, topics text[] NOT NULL, published_at timestamptz
  );
  CREATE INDEX IF NOT EXISTS _amd_hint_pending ON ${outbox} (seq) WHERE published_at IS NULL;
  CREATE INDEX IF NOT EXISTS _amd_hint_sent ON ${outbox} (published_at) WHERE published_at IS NOT NULL;
  CREATE OR REPLACE FUNCTION ${fn}() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$
  DECLARE prior_id text; next_id text; hints text[];
  BEGIN
    IF TG_OP <> 'INSERT' THEN prior_id := OLD.${tenant}::text; END IF;
    IF TG_OP <> 'DELETE' THEN next_id := NEW.${tenant}::text; END IF;
    SELECT array_agg(DISTINCT '${prefix}:' || id || ':${suffix}') INTO hints
      FROM unnest(ARRAY[prior_id, next_id]) AS ids(id)
      WHERE id ~ '^[A-Za-z0-9_.-]{1,${maxId}}$';
    IF hints IS NOT NULL THEN
      INSERT INTO ${outbox} (topics) VALUES (hints);
      PERFORM pg_notify('andromedus_invalidations', '');
    END IF;
    RETURN NULL;
  END;
  $$;
  DROP TRIGGER IF EXISTS _amd_hint ON ${relation};
  CREATE TRIGGER _amd_hint AFTER INSERT OR UPDATE OR DELETE ON ${relation}
    FOR EACH ROW EXECUTE FUNCTION ${fn}();`;
}

export interface InvalidationConnection {
  query(sql: string, args?: unknown[]): Promise<{ rows: Record<string, unknown>[]; rowCount?: number | null }>;
}

export interface InvalidationStoreOptions {
  schema?: string;
  table?: string;
  /** Default topic-only table or an existing owner/suffix outbox with epoch-ms timestamps. */
  layout?: "topics" | "audience-ms";
}

type Row = import("./invalidation-relay.js").InvalidationRow;
type Publish = Parameters<typeof deliverInvalidations>[3];

function checkedLimit(size: number) {
  if (!Number.isSafeInteger(size) || size < 1 || size > 5000) throw new Error("Invalid outbox limit");
  return size;
}

/** One adapter per table. Calls never acquire or commit a transaction on behalf of the caller. */
export function createInvalidationStore(options: InvalidationStoreOptions = {}) {
  const table = identifier(options.schema ?? "public") + "." + identifier(options.table ?? "_andromedus_invalidations");
  const audience = options.layout === "audience-ms";
  const columns = audience ? ", owner_user_id, suffixes, created_at" : "";
  return {
    /** Use a checked-out client inside a transaction. Unconfirmed rows stay pending. */
    async flush(tx: InvalidationConnection, opts: {
      batchSize?: number;
      invalidate: Publish;
      resolveAudience?: (owner: string) => Promise<string | null>;
      normalize?: (row: Row) => Row;
      now?: () => number;
    }) {
      if (audience && !opts.resolveAudience) throw new Error("Missing audience resolver");
      const size = checkedLimit(opts.batchSize ?? 200);
      const { rows } = await tx.query(
        `SELECT seq, topics${columns} FROM ${table} WHERE published_at IS NULL ORDER BY seq LIMIT $1 FOR UPDATE SKIP LOCKED`, [size],
      );
      const batch = rows.map(r => {
        const seq = Number(r.seq);
        if (!Number.isSafeInteger(seq) || !Array.isArray(r.topics) ||
            (!audience && (!r.topics.length || !r.topics.every(t => typeof t === "string" && t.length))) ||
            (audience && (!Array.isArray(r.suffixes) || (r.owner_user_id !== null && typeof r.owner_user_id !== "string")))) {
          throw new Error("Invalid outbox row");
        }
        const row = { seq, topics: r.topics, ownerUserId: audience ? r.owner_user_id as string | null : null,
          suffixes: audience ? r.suffixes as string[] : [] };
        return opts.normalize ? { ...opts.normalize(row), seq } : row;
      });
      let maxAgeMs = 0;
      const result = await deliverInvalidations(batch, size, opts.resolveAudience ?? (async () => null), opts.invalidate, async seqs => {
        const now = Math.floor((opts.now ?? Date.now)());
        await tx.query(`UPDATE ${table} SET published_at = ${audience ? "$2" : "now()"}
          WHERE seq = ANY($1::bigint[]) AND published_at IS NULL`, audience ? [seqs, now] : [seqs]);
        if (audience) {
          const published = new Set(seqs);
          for (const r of rows) {
            const at = Number(r.created_at);
            if (published.has(Number(r.seq)) && Number.isSafeInteger(at)) maxAgeMs = Math.max(maxAgeMs, now - at);
          }
        }
      });
      return audience ? { ...result, maxAcknowledgedAgeMs: maxAgeMs } : result;
    },

    /** A capped pending-index scan for periodic monitoring, never part of a flush. */
    async backlog(db: InvalidationConnection, limit = 1000) {
      const { rows } = await db.query(`SELECT count(*) AS pending FROM (
        SELECT seq FROM ${table} WHERE published_at IS NULL ORDER BY seq LIMIT $1
      ) pending_rows`, [checkedLimit(limit) + 1]);
      const count = Number(rows[0]?.pending);
      if (!Number.isSafeInteger(count) || count < 0) throw new Error("Invalid pending count");
      return { pending: Math.min(count, limit), truncated: count > limit };
    },

    /** Pending expiry requires explicit opt-in and an outbox with a creation time. */
    async prune(db: InvalidationConnection, opts: {
      publishedMaxAgeMs?: number; stalePendingMaxAgeMs?: number; limit?: number; now?: () => number;
    } = {}) {
      const limit = checkedLimit(opts.limit ?? 5000);
      const published = opts.publishedMaxAgeMs ?? 86_400_000;
      const pending = opts.stalePendingMaxAgeMs ?? 0;
      if (![published, pending].every(n => Number.isSafeInteger(n) && n >= 0) || (!audience && pending)) {
        throw new Error("Invalid outbox retention");
      }
      const now = Math.floor((opts.now ?? Date.now)());
      async function remove(age: number, stale: boolean) {
        if (!age) return 0;
        const predicate = stale ? "published_at IS NULL AND created_at < $1" :
          audience ? "published_at IS NOT NULL AND published_at < $1" :
          "published_at < now() - $1 * interval '1 millisecond'";
        const res = await db.query(`DELETE FROM ${table} WHERE seq IN (
          SELECT seq FROM ${table} WHERE ${predicate}
          ORDER BY ${stale ? "seq" : "published_at"} LIMIT $2 FOR UPDATE SKIP LOCKED)`, [audience ? now - age : age, limit]);
        return res.rowCount ?? 0;
      }
      const deletedPublished = await remove(published, false);
      const deletedStalePending = await remove(pending, true);
      return { deletedTotal: deletedPublished + deletedStalePending, deletedPublished, deletedStalePending };
    },
  };
}

export async function flushInvalidations(tx: InvalidationConnection, options: RealtimeRequestOptions & {
  schema?: string; batchSize?: number;
}) {
  if (!options.config) throw new Error("Missing realtime server configuration");
  return createInvalidationStore({ schema: options.schema }).flush(tx, {
    batchSize: options.batchSize, invalidate: topics => invalidateRealtimeTopics(topics, options),
  });
}

export async function pruneInvalidations(db: InvalidationConnection, schema = "public") {
  return createInvalidationStore({ schema }).prune(db);
}
