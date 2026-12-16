import type { DbSearchInput, DbSearchResult, DbVectorSearchInput, DbVectorSearchResult, LiveSql } from "./hub-core";
import type { RowChange } from "./reactivity";
import type { SchemaColumnSpec, SchemaSnapshot, SchemaTableSpec } from "./schema-sql";
import { LiveError } from "./types";

export interface SearchOperations {
  search(input: DbSearchInput): DbSearchResult;
  vector(input: DbVectorSearchInput): DbVectorSearchResult;
}

type RecordValue = Record<string, unknown>;
type Read = (query: string, params: unknown[]) => RecordValue[];
type Write = { table: SchemaTableSpec; id: string; sql: string; params: unknown[]; kind: RowChange["op"] };

function check(condition: unknown, message: string): asserts condition {
  if (!condition) throw new LiveError("invalid", message);
}

function record(value: unknown): value is RecordValue {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

function encode(column: SchemaColumnSpec, value: unknown): unknown {
  if (value == null) {
    check(column.nullable || column.optional, "Missing required column.");
    return null;
  }
  switch (column.sqlType) {
    case "JSON":
      return JSON.stringify(value);
    case "TEXT":
      check(typeof value === "string", "Expected text.");
      return value;
    case "INTEGER":
      check(Number.isSafeInteger(value), "Expected integer.");
      return value;
    case "REAL":
      check(typeof value === "number" && Number.isFinite(value), "Expected number.");
      return value;
    case "BOOLEAN":
      check(typeof value === "boolean", "Expected boolean.");
      return Number(value);
  }
}

function decode(table: SchemaTableSpec, row: RecordValue): RecordValue {
  const result = Object.create(null) as RecordValue;
  result._id = row._id;
  result._creationTime = row._creationTime;
  for (const c of table.columns) {
    const value = row[c.name];
    if (value == null && c.optional && !c.nullable) continue;
    result[c.name] =
      value == null
        ? null
        : c.sqlType === "JSON"
          ? JSON.parse(String(value))
          : c.sqlType === "BOOLEAN"
            ? Boolean(value)
            : value;
  }
  return result;
}

const ops = new Map([
  ["eq", "="],
  ["lt", "<"],
  ["gt", ">"],
  ["lte", "<="],
  ["gte", ">="],
]);
const idColumn = { name: "_id", sqlType: "TEXT", optional: false, nullable: false } as const;
const timeColumn = { ...idColumn, name: "_creationTime", sqlType: "REAL" } as const;
function column(table: SchemaTableSpec, field: unknown): SchemaColumnSpec {
  const c =
    field === "_id"
      ? idColumn
      : field === "_creationTime"
        ? timeColumn
        : table.columns.find((item) => item.name === field);
  check(c, "Unknown column.");
  return c;
}

/** The only capability available to a hosted function. Never accept SQL, identifiers
 * or binding names directly from a guest. The schema has already been validated. */
// Scoped to one hub and one committed database revision. Cache only the
// serialized result of an exact database operation, never application code,
// identities, storage capabilities, or the result of an authorized handler.
export class ReadCache {
  private items = new Map<string, string>();
  private size = 0;
  clear() {
    this.items.clear();
    this.size = 0;
  }
  get(request: string) {
    return this.items.get(request);
  }
  put(request: string, value: string) {
    const size = request.length + value.length;
    if (size > 32768) return;
    if (this.size + size > 512 * 1024 || this.items.size >= 128) this.clear();
    this.items.set(request, value);
    this.size += size;
  }
}

export class FunctionDatabase {
  readonly reads = new Set<string>();
  readonly writes: Write[] = [];
  sqlStatements = 0;
  rowsRead = 0;
  private remainingSearches = 4;
  private remainingCalls = 100;
  private remainingBytes = 4 * 1024 * 1024;
  private remainingReplay = 500;

  constructor(
    private readonly sql: LiveSql,
    private readonly readRows: Read,
    private readonly schema: SchemaSnapshot,
    private readonly writable: boolean,
    private readonly maxPayload: number,
    private readonly search: SearchOperations,
    private readonly cache?: ReadCache,
  ) {}

  private read(query: string, params: unknown[]) {
    this.sqlStatements++;
    const rows = this.readRows(query, params);
    this.rowsRead += rows.length;
    return rows;
  }

  call(payload: string): string {
    check(typeof payload === "string" && payload.length <= this.maxPayload, "Invalid database operation.");
    const requestBytes = new TextEncoder().encode(payload).length;
    check(requestBytes <= this.maxPayload, "Invalid database operation.");
    check(--this.remainingCalls >= 0, "Function database call limit exceeded.");
    const req: unknown = JSON.parse(payload);
    check(record(req), "Invalid database operation.");
    const table = this.schema.tables.find((t) => t.name === req.table);
    check(table, "Unknown application table.");
    const read =
      req.op === "search" || req.op === "vector" || req.op === "read" || req.op === "count" || req.op === "page";
    const cache = !this.writable && (req.op === "read" || req.op === "page" || req.op === "count")
      ? this.cache : undefined;
    let response = cache?.get(payload);
    if (response === undefined) {
      const result = read ? this.preview(() => this.select(table, req)) : this.stage(table, req);
      response = JSON.stringify(result);
      cache?.put(payload, response);
    } else {
      this.reads.add(table.name);
    }
    this.remainingBytes -= new TextEncoder().encode(response).length + requestBytes;
    check(this.remainingBytes >= 0, "Function database byte limit exceeded.");
    return response;
  }

  // Read-your-writes without holding a SQLite transaction across isolate awaits.
  // The temporary replay is always rolled back before returning control to the guest.
  private preview<T>(read: () => T): T {
    if (!this.writes.length) return read();
    this.sqlStatements += this.writes.length;
    this.remainingReplay -= this.writes.length;
    check(this.remainingReplay >= 0, "Transaction replay limit exceeded.");
    const rollback = new Error("rollback");
    let value: T;
    try {
      this.sql.transactionSync!(() => {
        for (const write of this.writes) this.sql.exec(write.sql, ...write.params);
        value = read();
        throw rollback;
      });
    } catch (err) {
      if (err !== rollback) throw err;
    }
    return value!;
  }

  private select(table: SchemaTableSpec, req: RecordValue): unknown {
    this.reads.add(table.name);
    if (req.op === "vector" || req.op === "search") {
      check(--this.remainingSearches >= 0, "Search limit exceeded.");
      if (req.op === "vector") {
        const { hits } = this.search.vector(req as unknown as DbVectorSearchInput);
        this.rowsRead += hits.length;
        return hits.map((hit) => ({ ...hit, doc: decode(table, hit.doc) }));
      }
      const index = table.searchIndexes?.find((idx) => idx.name === req.indexName);
      check(index && index.searchField === req.searchField, "Unknown search field.");
      const { items } = this.search.search(req as unknown as DbSearchInput);
      this.rowsRead += items.length;
      return items.map((row) => ({ ...decode(table, row), _score: row._score }));
    }
    const conditions: string[] = [];
    const params: unknown[] = [];
    const index = table.indexes.find((idx) => idx.name === req.index);
    if (req.index !== undefined) check(index, "Unknown index.");
    const range = req.range ?? [];
    const where = req.where ?? {};
    check(
      Array.isArray(range) && record(where) && range.length + Object.keys(where).length <= 50,
      "Invalid predicate.",
    );
    const predicates = [...range, ...Object.entries(where).map(([field, value]) => ({ field, value, op: "eq" }))];
    for (const clause of predicates) {
      const c = column(table, clause.field);
      const op = ops.get(clause.op);
      check(op, "Invalid index operator.");
      if (clause.value == null) {
        check(op === "=", "Invalid null comparison.");
        conditions.push(`"${c.name}" IS NULL`);
      } else {
        conditions.push(`"${c.name}" ${op} ?`);
        params.push(encode(c, clause.value));
      }
    }
    // Match local sort semantics, including the ascending ID tiebreaker on
    // descending order. The cursor follows the final returned row, never an offset.
    const fields =
      req.field != null
        ? [column(table, req.field)]
        : [
            ...new Set(
              index?.fields.length === 1 && index.fields[0] === "_id"
                ? ["_id"]
                : [...(index?.fields ?? []), "_creationTime"],
            ),
          ].map((name) => column(table, name));
    const names = fields.map((c) => c.name);
    const tieBreak = !names.includes("_id");
    const desc = req.order === "desc";
    const order = names.map((name) => `"${name}" ${desc ? "DESC" : "ASC"}`);
    if (tieBreak) order.push('"_id" ASC');
    const limit = req.limit ?? 5000;
    check(typeof limit === "number" && Number.isInteger(limit) && limit >= 0 && limit <= 5000, "Invalid limit.");
    const page = req.op === "page";
    if (page) {
      check(
        limit > 0 && limit < 5000 && fields.every((c) => !c.nullable && !c.optional && c.sqlType !== "JSON"),
        "Pagination requires non-null scalar ordering and a page size of 1–4999.",
      );
      if (req.cursor != null) {
        check(typeof req.cursor === "string", "Invalid cursor.");
        const cursor: unknown = JSON.parse(req.cursor);
        check(record(cursor) && cursor.order === order.join(",") && typeof cursor.id === "string", "Invalid cursor.");
        const raw = cursor.values;
        check(Array.isArray(raw) && raw.length === fields.length, "Invalid cursor values.");
        const values = fields.map((field, i) => encode(field, raw[i]));
        const keys = "(" + names.map((name) => `"${name}"`).join(",") + ")";
        const slots = "(" + fields.map(() => "?").join(",") + ")";
        const compare = `${keys} ${desc ? "<" : ">"} ${slots}`;
        conditions.push(tieBreak ? `(${compare} OR (${keys} = ${slots} AND "_id" > ?))` : compare);
        params.push(...values);
        if (tieBreak) params.push(...values, cursor.id);
      }
    }
    const from = `FROM "${table.name}"${conditions.length ? " WHERE " + conditions.join(" AND ") : ""}`;
    if (req.op === "count") return this.read(`SELECT COUNT(*) AS n ${from}`, params)[0]!.n;
    const rows = this.read(`SELECT * ${from} ORDER BY ${order.join(",")} LIMIT ?`, [
      ...params,
      page || req.limit === undefined ? limit + 1 : limit,
    ]);
    const items = rows.slice(0, limit).map((row) => decode(table, row));
    if (!page) {
      check(rows.length <= limit, "Too many results. Use paginate().");
      return items;
    }
    const last = items[items.length - 1];
    const isDone = rows.length <= limit;
    return {
      items,
      isDone,
      nextCursor:
        isDone || !last
          ? null
          : JSON.stringify({ order: order.join(","), values: names.map((name) => last[name]), id: last._id }),
    };
  }

  private stage(table: SchemaTableSpec, req: RecordValue): unknown {
    check(this.writable, "Queries are read-only.");
    const id = req.id ?? (req.op === "insert" ? crypto.randomUUID() : null);
    check(typeof id === "string" && id.length > 0 && id.length <= 256, "Invalid document id.");
    if (req.op === "delete") {
      this.reads.add(table.name);
      if (!this.preview(() => this.find(table, id))) return false;
      this.writes.push({ table, id, kind: "delete", sql: `DELETE FROM "${table.name}" WHERE "_id" = ?`, params: [id] });
      return true;
    }
    const doc = req.value;
    check(record(doc) && Object.keys(doc).every((key) => table.columns.some((c) => c.name === key)), "Invalid fields.");
    const columns = table.columns.map((c) => `"${c.name}"`);
    const values = table.columns.map((c) => encode(c, Object.hasOwn(doc, c.name) ? doc[c.name] : undefined));
    if (req.op === "insert") {
      columns.unshift('"_id"', '"_creationTime"');
      values.unshift(id, Date.now());
      const sql = `INSERT INTO "${table.name}" (${columns.join(",")}) VALUES (${columns.map(() => "?").join(",")})`;
      this.writes.push({ table, id, sql, params: values, kind: "insert" });
      return id;
    }
    check(req.op === "replace" && columns.length, "Invalid write operation.");
    const sql = `UPDATE "${table.name}" SET ${columns.map((c) => c + " = ?").join(",")} WHERE "_id" = ?`;
    this.writes.push({ table, id, sql, params: [...values, id], kind: "update" });
    return null;
  }

  private find(table: SchemaTableSpec, id: string): RecordValue | null {
    const row = this.read(`SELECT * FROM "${table.name}" WHERE "_id" = ?`, [id])[0];
    return row ? decode(table, row) : null;
  }

  apply(): RowChange[] {
    return this.writes.map(({ table, id, kind, sql, params }) => {
      const before = kind === "insert" ? null : this.find(table, id);
      check(kind === "insert" || before, "Document no longer exists.");
      this.sqlStatements++;
      this.sql.exec(sql, ...params);
      const after = kind === "delete" ? null : this.find(table, id);
      return { table: table.name, id, op: kind, before, after };
    });
  }
}
