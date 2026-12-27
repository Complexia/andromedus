/** A connection dedicated to an administrative, read-only role. Compatible with pg.Pool. */
interface BrowserPool {
  connect(): Promise<{
    query(sql: string, values?: unknown[]): Promise<{ rows: Record<string, unknown>[] }>;
    release(destroy?: boolean): void;
  }>;
}

export type BrowserTable = {
  schema: string;
  table: string;
  /** Only these columns can be discovered. */
  columns: string[];
  /** Masked columns have metadata but can never be selected, filtered or sorted. */
  masked?: string[];
  realtime?: boolean;
} & ({ mode: "schema" } | { mode: "rows"; /** Unique, stable pagination key. */ key: string });

export type BrowserAccess = { action: "schema" } | { action: "rows"; schema: string; table: string; page: number };
export class BrowserRequestDenied extends Error {
  constructor() { super("Postgres browser request denied"); }
}

function check(ok: unknown): asserts ok {
  if (!ok) throw new BrowserRequestDenied();
}

function identifier(value: unknown): asserts value is string {
  check(typeof value === "string" && /^[A-Za-z_][A-Za-z0-9_]{0,62}$/.test(value) && value !== "__proto__");
}

function quoted(value: string) {
  identifier(value);
  return `"${value}"`;
}

function validate(table: BrowserTable) {
  identifier(table.schema);
  identifier(table.table);
  check(!/^(pg_|information_schema$)/i.test(table.schema));
  check(Array.isArray(table.columns) && table.columns.length > 0 && table.columns.length <= 16);
  table.columns.forEach(identifier);
  check(new Set(table.columns).size === table.columns.length);
  if (table.masked !== undefined) {
    check(Array.isArray(table.masked) && table.masked.every(name => table.columns.includes(name)));
  }
  check(table.mode === "schema" || (table.mode === "rows" &&
    table.columns.includes(table.key) && !table.masked?.includes(table.key)));
}

// Resolve all tables in one query. Never return index expressions or relationships to private columns.
const inspect = `
  WITH visible AS (
    SELECT n.nspname AS schema, c.relname AS "table", a.attname AS name,
           a.attnum, c.oid AS relation, format_type(a.atttypid,a.atttypmod) AS type,
           NOT a.attnotnull AS nullable
    FROM jsonb_to_recordset($1::jsonb) AS t(schema text, "table" text, columns text[])
    JOIN pg_namespace n ON n.nspname = t.schema
    JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t."table" AND c.relkind IN ('r','p','v','m')
    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
      AND a.attname = ANY(t.columns)
  )
  SELECT v.schema, v."table", v.name, v.type, v.nullable,
         EXISTS (SELECT FROM pg_index i WHERE i.indrelid = v.relation AND v.attnum = ANY(i.indkey)
                 AND i.indisprimary) AS primary,
         EXISTS (SELECT FROM pg_index i WHERE i.indrelid = v.relation AND v.attnum = ANY(i.indkey)
                 AND i.indisvalid) AS indexed,
         (SELECT concat(ref.schema, '.', ref."table", '.', ref.name)
          FROM pg_constraint f JOIN visible ref ON ref.relation = f.confrelid
            AND ref.attnum = f.confkey[array_position(f.conkey,v.attnum)]
          WHERE f.contype = 'f' AND f.conrelid = v.relation AND v.attnum = ANY(f.conkey) LIMIT 1) AS reference
  FROM visible v`;

/**
 * Invoke after authenticating the console on your server. Use a pool with only the
 * necessary SELECT grants. A missing row grant defaults to metadata-only access.
 */
export function createPostgresBrowser(options: {
  pool: BrowserPool;
  tables: BrowserTable[];
  audit: (event: BrowserAccess) => void | Promise<void>;
}) {
  check(Array.isArray(options.tables) && options.tables.length <= 64);
  const tables = structuredClone(options.tables);
  tables.forEach(validate);
  check(new Set(tables.map(t => t.schema + "." + t.table)).size === tables.length);
  const limit = 20;

  return async (input: unknown, grants: { rows?: boolean } = {}) => {
    check(typeof input === "object" && input !== null && !Array.isArray(input));
    const body = input as Record<string, unknown>;
    let query: string;
    let params: unknown[];
    if (body.action === "schema") {
      await options.audit({ action: "schema" });
      query = inspect;
      params = [JSON.stringify(tables)];
    } else {
      check(body.action === "rows" && grants.rows === true);
      const config = tables.find(t => t.schema === body.schema && t.table === body.table);
      check(config?.mode === "rows");
      const columns = config.columns.filter(name => !config.masked?.includes(name));
      const { sort = config.key, direction = "asc", page = 0, search = "", filter } = body;
      check(typeof sort === "string" && columns.includes(sort));
      check(direction === "asc" || direction === "desc");
      check(typeof page === "number" && Number.isSafeInteger(page) && page >= 0 && page <= 500);
      check(typeof search === "string" && search.length <= 128 && !search.includes("\0"));
      check(filter === undefined || (typeof filter === "string" && columns.includes(filter)));
      const projection = columns.map(name => `left(src.${quoted(name)}::text, 1025) AS ${quoted(name)}`);
      const predicate = (filter ? [filter] : columns)
        .map(name => `strpos(lower(src.${quoted(name)}::text),lower($1)) > 0`).join(" OR ");
      query = `SELECT ${projection.join(", ")} FROM ${quoted(config.schema)}.${quoted(config.table)} AS src
        ${search ? "WHERE " + predicate : ""}
        ORDER BY src.${quoted(sort)} ${direction}, src.${quoted(config.key)} ASC
        LIMIT ${limit + 1} OFFSET ${page * limit}`;
      params = search ? [search] : [];
      await options.audit({ action: "rows", schema: config.schema, table: config.table, page });
    }

    const client = await options.pool.connect();
    let destroy = false;
    try {
      await client.query("BEGIN READ ONLY");
      await client.query("SET LOCAL search_path TO pg_catalog");
      await client.query("SET LOCAL statement_timeout TO '2500ms'");
      const { rows } = await client.query(query, params);
      if (body.action === "schema") {
        return { tables: tables.map(t => ({
          schema: t.schema, table: t.table, realtime: t.realtime === true,
          mode: grants.rows === true ? t.mode : "schema",
          columns: t.columns.map(name => {
            const meta = rows.find(r => r.schema === t.schema && r.table === t.table && r.name === name);
            check(meta);
            return { ...meta, masked: t.masked?.includes(name) === true };
          }),
        })) };
      }
      return { rows: rows.slice(0, limit), more: rows.length > limit, limit };
    } finally {
      try { await client.query("ROLLBACK"); }
      catch { destroy = true; }
      client.release(destroy);
    }
  };
}
