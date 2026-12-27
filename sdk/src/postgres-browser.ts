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

export type BrowserAccess = { action: "schema" } | { action: "catalog"; page: number } | { action: "rows"; schema: string; table: string; page: number };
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

type BrowserOptions = {
  pool: BrowserPool;
  /** "all" discovers all readable application relations and columns using the connected role. */
  tables: BrowserTable[] | "all";
  audit: (event: BrowserAccess) => void | Promise<void>;
};

/**
 * Invoke after authenticating the console on your server. Use a pool with only the
 * necessary SELECT grants. A missing row grant defaults to metadata-only access.
 */
export function createPostgresBrowser(options: BrowserOptions & { tables: BrowserTable[] }): ReturnType<typeof configuredBrowser>;
export function createPostgresBrowser(options: BrowserOptions & { tables: "all" }): ReturnType<typeof discoverBrowser>;
export function createPostgresBrowser(options: BrowserOptions): ReturnType<typeof configuredBrowser> | ReturnType<typeof discoverBrowser>;
export function createPostgresBrowser(options: BrowserOptions) {
  if (options.tables === "all") return discoverBrowser(options.pool, options.audit);
  return configuredBrowser({ ...options, tables: options.tables });
}

function configuredBrowser(options: BrowserOptions & { tables: BrowserTable[] }) {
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

    return readOnly(options.pool, async client => {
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
    });
  };
}

type BrowserClient = Awaited<ReturnType<BrowserPool["connect"]>>;

async function readOnly<T>(pool: BrowserPool, read: (client: BrowserClient) => Promise<T>) {
  const client = await pool.connect();
  let destroy = false;
  try {
    await client.query("BEGIN READ ONLY");
    await client.query("SET LOCAL search_path TO pg_catalog");
    await client.query("SET LOCAL statement_timeout TO '2500ms'");
    return await read(client);
  } finally {
    try { await client.query("ROLLBACK"); }
    catch { destroy = true; }
    client.release(destroy);
  }
}

// Resolve permissions anew for each page. Only catalog-returned names are ever
// quoted into a query. Postgres still checks SELECT and row policies at read time.
const readable = `
  FROM pg_namespace n
  JOIN pg_class c ON c.relnamespace = n.oid
  JOIN pg_attribute a ON a.attrelid = c.oid
  WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
    AND c.relkind IN ('r','p','v','m') AND a.attnum > 0 AND NOT a.attisdropped
    AND has_schema_privilege(n.oid, 'USAGE')
    AND has_column_privilege(c.oid, a.attnum, 'SELECT')`;

const catalogSql = `SELECT n.nspname AS schema, c.relname AS "table", count(*)::integer AS "columnCount"
  ${readable}
  GROUP BY n.nspname, c.relname
  ORDER BY n.nspname, c.relname LIMIT 1001 OFFSET $1`;

const relationSql = `SELECT n.nspname AS schema, c.relname AS "table", c.relkind AS kind, a.attname AS name,
    has_table_privilege(c.oid, 'SELECT') AS whole,
    format_type(a.atttypid, a.atttypmod) AS type, NOT a.attnotnull AS nullable,
    EXISTS (SELECT FROM pg_opclass op JOIN pg_am am ON am.oid = op.opcmethod
            WHERE am.amname = 'btree' AND op.opcdefault AND op.opcintype = a.atttypid) AS sortable,
    EXISTS (SELECT FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary
            AND a.attnum = ANY(i.indkey)) AS primary,
    EXISTS (SELECT FROM pg_index i WHERE i.indrelid = c.oid AND i.indisvalid
            AND a.attnum = ANY(i.indkey)) AS indexed,
    (SELECT concat(ns.nspname, '.', rel.relname, '.', col.attname)
       FROM pg_constraint f JOIN pg_class rel ON rel.oid = f.confrelid
       JOIN pg_namespace ns ON ns.oid = rel.relnamespace
       JOIN pg_attribute col ON col.attrelid = rel.oid
         AND col.attnum = f.confkey[array_position(f.conkey,a.attnum)]
       WHERE f.contype = 'f' AND f.conrelid = c.oid AND a.attnum = ANY(f.conkey)
         AND ns.nspname !~ '^pg_' AND ns.nspname <> 'information_schema'
         AND has_schema_privilege(ns.oid, 'USAGE')
         AND has_column_privilege(rel.oid, col.attnum, 'SELECT') LIMIT 1) AS reference
  ${readable}
    AND n.nspname::text = $1 AND c.relname::text = $2
  ORDER BY a.attnum`;

function catalogName(name: unknown): asserts name is string {
  check(typeof name === "string" && name.length > 0 && name.length <= 63 && !name.includes("\0"));
}

function escapeName(name: string) {
  return '"' + name.replaceAll('"', '""') + '"';
}

function discoverBrowser(pool: BrowserPool, audit: (event: BrowserAccess) => void | Promise<void>) {
  return async (input: unknown, grants: { rows?: boolean } = {}) => {
    check(typeof input === "object" && input !== null && !Array.isArray(input));
    const { action, schema, table, page = 0, columns, sort, filter, search = "", direction = "asc" } =
      input as Record<string, unknown>;
    const mode = grants.rows === true ? "rows" : "schema";
    if (action === "schema" && schema === undefined && table === undefined) {
      return { tables: [], catalog: true };
    }
    if (action === "catalog") {
      check(typeof page === "number" && page >= 0 && Number.isSafeInteger(page) && Number.isSafeInteger(page * 1000));
      await audit({ action: "catalog", page });
      return readOnly(pool, async client => {
        const { rows } = await client.query(catalogSql, [page * 1000]);
        return { tables: rows.slice(0, 1000).map(r => ({
          schema: String(r.schema), table: String(r.table), columnCount: Number(r.columnCount), mode,
        })), more: rows.length > 1000 };
      });
    }

    const limit = 20;
    catalogName(schema);
    catalogName(table);
    check(!/^(pg_|information_schema$)/.test(schema));
    check(action === "schema" || (action === "rows" && grants.rows === true));
    check(typeof page === "number" && page >= 0 && Number.isSafeInteger(page) && Number.isSafeInteger(page * limit));
    check(typeof search === "string" && search.length <= 128 && !search.includes("\0"));
    check(direction === "asc" || direction === "desc");
    await audit(action === "rows" ? { action, schema, table, page } : { action });
    return readOnly(pool, async client => {
      const { rows: fields } = await client.query(relationSql, [schema, table]);
      const first = fields[0];
      check(first && first.schema === schema && first.table === table);
      if (action === "schema") {
        return { tables: [{ schema, table, mode, columns: fields.map(({ name, type, nullable, primary, indexed, reference }) =>
          ({ name, type, nullable, primary, indexed, reference, masked: false })) }] };
      }

      const visible = new Map(fields.map(f => [String(f.name), f]));
      const names = [...visible.keys()];
      const projection = columns === undefined ? names : columns;
      check(Array.isArray(projection) && projection.length > 0 && projection.length <= 24 &&
        new Set(projection).size === projection.length && projection.every(name => visible.has(name)));
      check(sort === undefined || (typeof sort === "string" && visible.has(sort)));
      check(filter === undefined || (typeof filter === "string" && visible.has(filter)));
      const value = (name: string) => "src." + escapeName(name);
      const order = (name: string) => value(name) + (visible.get(name)?.sortable ? "" : "::text");
      const primary = names.filter(name => visible.get(name)?.primary);
      const tie = primary.length && first.whole ? primary.map(order)
        : first.kind === "v" || !first.whole ? names.map(order)
        : ["src.tableoid", "src.ctid"];
      const ordering = sort === undefined ? tie : [order(sort) + " " + direction, ...tie];
      // Synthetic aliases also preserve legitimate column names such as "__proto__" on object-based drivers.
      const select = projection.map((name, i) => `left(${value(name)}::text, 1025) AS col${i}`);
      const predicate = search ? "WHERE " + (filter ? [filter] : names)
        .map(name => `strpos(lower(${value(name)}::text), lower($1)) > 0`).join(" OR ") : "";
      const { rows } = await client.query(
        `SELECT ${select.join(", ")} FROM ${escapeName(first.schema)}.${escapeName(first.table)} AS src
          ${predicate} ORDER BY ${ordering.join(", ")} LIMIT 21 OFFSET ${limit * page}`,
        search ? [search] : [],
      );
      return {
        rows: rows.slice(0, limit).map(row => Object.fromEntries(projection.map((name, i) => [name, row["col" + i]]))),
        more: rows.length > limit, limit,
      };
    });
  };
}
