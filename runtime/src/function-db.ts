import type { DbSearchInput, DbSearchResult, DbVectorSearchInput, DbVectorSearchResult, LiveSql } from "./hub-core";
import { matchesReadDependency, type IndexRangeOp, type ReadDependency, type RowChange } from "./reactivity";
import {
  decodeVectorBlob,
  type SchemaColumnSpec,
  type SchemaSnapshot,
  type SchemaTableSpec,
  type SchemaVectorIndexSpec,
} from "./schema-sql";
import { LiveError } from "./types";

export interface SearchOperations {
  search(input: DbSearchInput): DbSearchResult;
  vector(input: DbVectorSearchInput): DbVectorSearchResult;
}

type RecordValue = Record<string, unknown>;
type Read = (query: string, params: unknown[]) => RecordValue[];
type Write = {
  table: SchemaTableSpec;
  id: string;
  params: unknown[];
} & (
  | { kind: "insert"; sql: string; afterDoc: RecordValue; explicitId?: boolean }
  | { kind: "update"; columns: string[]; afterDoc: RecordValue }
  | { kind: "delete"; sql: string }
);

const sharedEncoder = new TextEncoder();

function utf8Bytes(str: string): number {
  // Fast ASCII check avoids TextEncoder allocation on the hot path.
  let ascii = true;
  for (let i = 0; i < str.length; i++) {
    if (str.charCodeAt(i) > 0x7f) {
      ascii = false;
      break;
    }
  }
  return ascii ? str.length : sharedEncoder.encode(str).byteLength;
}

function check(condition: unknown, message: string): asserts condition {
  if (!condition) throw new LiveError("invalid", message);
}

function record(value: unknown): value is RecordValue {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

const MAX_JSON_VALIDATION_DEPTH = 32;

function isValidFiniteJson(value: unknown, depth = 0): boolean {
  if (depth > MAX_JSON_VALIDATION_DEPTH) return false;
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      if (!isValidFiniteJson(value[i], depth + 1)) return false;
    }
    return true;
  }
  if (record(value)) {
    for (const v of Object.values(value)) {
      if (!isValidFiniteJson(v, depth + 1)) return false;
    }
    return true;
  }
  return false;
}

function validateJsonSchemaNode(
  schema: Record<string, unknown>,
  value: unknown,
  depth = 0,
): { ok: true; value: unknown } | { ok: false } {
  if (depth > MAX_JSON_VALIDATION_DEPTH) return { ok: false };

  if (Object.prototype.hasOwnProperty.call(schema, "const")) {
    return value === schema.const ? { ok: true, value } : { ok: false };
  }

  if (Array.isArray(schema.enum)) {
    return schema.enum.some((item) => item === value) ? { ok: true, value } : { ok: false };
  }

  if (Array.isArray(schema.anyOf)) {
    for (let i = 0; i < schema.anyOf.length; i++) {
      const sub = schema.anyOf[i];
      if (sub && typeof sub === "object" && !Array.isArray(sub)) {
        const res = validateJsonSchemaNode(sub as Record<string, unknown>, value, depth + 1);
        if (res.ok) return res;
      }
    }
    return { ok: false };
  }

  const schemaType = schema.type;
  if (schemaType === "null") {
    return value === null ? { ok: true, value: null } : { ok: false };
  }
  if (schemaType === "boolean") {
    return typeof value === "boolean" ? { ok: true, value } : { ok: false };
  }
  if (schemaType === "string") {
    if (typeof value !== "string") return { ok: false };
    if (typeof schema.minLength === "number" && value.length < schema.minLength) return { ok: false };
    if (typeof schema["x-andromedus-id"] === "string" && value.length === 0) return { ok: false };
    return { ok: true, value };
  }
  if (schemaType === "integer") {
    return typeof value === "number" && Number.isSafeInteger(value) ? { ok: true, value } : { ok: false };
  }
  if (schemaType === "number") {
    return typeof value === "number" && Number.isFinite(value) ? { ok: true, value } : { ok: false };
  }
  if (schemaType === "array") {
    if (!Array.isArray(value)) return { ok: false };
    const itemSchema =
      schema.items && typeof schema.items === "object" && !Array.isArray(schema.items)
        ? (schema.items as Record<string, unknown>)
        : null;
    if (!itemSchema) {
      return isValidFiniteJson(value, depth) ? { ok: true, value } : { ok: false };
    }
    const out = new Array<unknown>(value.length);
    for (let i = 0; i < value.length; i++) {
      const res = validateJsonSchemaNode(itemSchema, value[i], depth + 1);
      if (!res.ok) return { ok: false };
      out[i] = res.value;
    }
    return { ok: true, value: out };
  }
  if (schemaType === "object") {
    if (!record(value)) return { ok: false };
    const obj = value as Record<string, unknown>;
    const required = Array.isArray(schema.required) ? (schema.required as string[]) : null;
    if (required) {
      for (let i = 0; i < required.length; i++) {
        const reqKey = required[i]!;
        if (!Object.prototype.hasOwnProperty.call(obj, reqKey) || obj[reqKey] === undefined) {
          return { ok: false };
        }
      }
    }
    const properties =
      schema.properties && typeof schema.properties === "object" && !Array.isArray(schema.properties)
        ? (schema.properties as Record<string, Record<string, unknown>>)
        : null;
    const addProps = schema.additionalProperties;
    if (properties) {
      const out: Record<string, unknown> = {};
      for (const [propKey, propSchema] of Object.entries(properties)) {
        if (!Object.prototype.hasOwnProperty.call(obj, propKey) || obj[propKey] === undefined) {
          continue;
        }
        const res = validateJsonSchemaNode(propSchema, obj[propKey], depth + 1);
        if (!res.ok) return { ok: false };
        out[propKey] = res.value;
      }
      if (addProps === false) {
        // Match SDK v.object() behavior (strip unknown extra keys after validating known fields)
        return { ok: true, value: out };
      }
      if (addProps && typeof addProps === "object" && !Array.isArray(addProps)) {
        for (const [k, v] of Object.entries(obj)) {
          if (Object.prototype.hasOwnProperty.call(properties, k) || k === "__proto__" || k === "constructor" || k === "prototype") {
            continue;
          }
          const res = validateJsonSchemaNode(addProps as Record<string, unknown>, v, depth + 1);
          if (!res.ok) return { ok: false };
          out[k] = res.value;
        }
        return { ok: true, value: out };
      }
      return { ok: true, value: out };
    }
    if (addProps && typeof addProps === "object" && !Array.isArray(addProps)) {
      const out: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(obj)) {
        if (k === "__proto__" || k === "constructor" || k === "prototype") continue;
        const res = validateJsonSchemaNode(addProps as Record<string, unknown>, v, depth + 1);
        if (!res.ok) return { ok: false };
        out[k] = res.value;
      }
      return { ok: true, value: out };
    }
    return isValidFiniteJson(obj, depth) ? { ok: true, value: obj } : { ok: false };
  }

  // Empty schema `{}` (v.json() / v.any())
  return isValidFiniteJson(value, depth) ? { ok: true, value } : { ok: false };
}

export function validateColumnValue(column: SchemaColumnSpec, value: unknown): unknown {
  if (value === undefined) {
    check(column.optional, `Missing required column "${column.name}".`);
    return undefined;
  }
  if (value === null) {
    check(column.nullable, `Column "${column.name}" cannot be null.`);
    return null;
  }
  if (column.kind === "null") {
    throw new LiveError("invalid", `Column "${column.name}" must be null.`);
  }
  if (column.kind === "id" || column.refTable !== undefined) {
    check(typeof value === "string" && value.length > 0, `Column "${column.name}" requires a non-empty ID string.`);
  }
  let normalized: unknown = value;
  if (column.jsonSchema) {
    const res = validateJsonSchemaNode(column.jsonSchema, value, 0);
    check(res.ok, `Invalid value for column "${column.name}".`);
    normalized = res.value;
  }
  switch (column.sqlType) {
    case "JSON":
      check(isValidFiniteJson(normalized), `Expected valid JSON value for column "${column.name}".`);
      return normalized;
    case "TEXT":
      check(typeof normalized === "string", `Expected text for column "${column.name}".`);
      return normalized;
    case "INTEGER":
      check(Number.isSafeInteger(normalized), `Expected integer for column "${column.name}".`);
      return normalized;
    case "REAL":
      check(typeof normalized === "number" && Number.isFinite(normalized), `Expected number for column "${column.name}".`);
      return normalized;
    case "BOOLEAN":
      check(typeof normalized === "boolean", `Expected boolean for column "${column.name}".`);
      return normalized;
  }
}

export function validateInsertDoc(table: SchemaTableSpec, doc: unknown): RecordValue {
  check(record(doc), "Expected document object.");
  for (const key of Object.keys(doc)) {
    check(table.columns.some((c) => c.name === key), `Unknown column "${key}".`);
  }
  const normalized: RecordValue = {};
  for (let i = 0; i < table.columns.length; i++) {
    const c = table.columns[i]!;
    const raw = Object.prototype.hasOwnProperty.call(doc, c.name) ? doc[c.name] : undefined;
    const val = validateColumnValue(c, raw);
    if (val !== undefined) {
      normalized[c.name] = val;
    }
  }
  return normalized;
}

export function validatePatchDoc(
  table: SchemaTableSpec,
  existingDoc: RecordValue,
  patch: RecordValue,
): RecordValue {
  check(record(patch), "Expected patch object.");
  for (const key of Object.keys(patch)) {
    check(table.columns.some((c) => c.name === key), `Unknown column "${key}".`);
  }
  const merged: RecordValue = {};
  for (let i = 0; i < table.columns.length; i++) {
    const c = table.columns[i]!;
    if (Object.prototype.hasOwnProperty.call(existingDoc, c.name) && existingDoc[c.name] !== undefined) {
      merged[c.name] = existingDoc[c.name];
    }
  }
  for (const [k, v] of Object.entries(patch)) {
    if (v === undefined) {
      delete merged[k];
    } else {
      merged[k] = v;
    }
  }
  return validateInsertDoc(table, merged);
}

function findVectorIndexForColumn(table: SchemaTableSpec, columnName: string): SchemaVectorIndexSpec | undefined {
  const vis = table.vectorIndexes;
  if (!vis || vis.length === 0) return undefined;
  for (let i = 0; i < vis.length; i++) {
    if (vis[i]!.vectorField === columnName) return vis[i]!;
  }
  return undefined;
}

function encode(column: SchemaColumnSpec, value: unknown, table?: SchemaTableSpec): unknown {
  if (value === undefined) {
    check(column.optional, "Missing required column.");
    return null;
  }
  if (value === null) {
    check(column.nullable, "Column cannot be null.");
    return null;
  }
  switch (column.sqlType) {
    case "JSON": {
      if (table) {
        const vi = findVectorIndexForColumn(table, column.name);
        if (vi && Array.isArray(value) && value.length === vi.dimensions) {
          let allFinite = true;
          const f32 = new Float32Array(vi.dimensions);
          for (let i = 0; i < vi.dimensions; i++) {
            const n = value[i];
            if (typeof n !== "number" || !Number.isFinite(n)) {
              allFinite = false;
              break;
            }
            f32[i] = n;
          }
          if (allFinite) {
            return new Uint8Array(f32.buffer);
          }
        }
      }
      return JSON.stringify(value);
    }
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

function decodeColumnValue(c: SchemaColumnSpec, value: unknown): unknown {
  if (value == null) return null;
  if (c.sqlType === "JSON") {
    if (value instanceof Uint8Array || value instanceof ArrayBuffer) {
      return decodeVectorBlob(value);
    }
    if (typeof value === "string") {
      return JSON.parse(value);
    }
    return value;
  }
  if (c.sqlType === "BOOLEAN") {
    return Boolean(value);
  }
  return value;
}

function decode(table: SchemaTableSpec, row: RecordValue): RecordValue {
  const result = Object.create(null) as RecordValue;
  result._id = row._id;
  result._creationTime = row._creationTime;
  for (let i = 0; i < table.columns.length; i++) {
    const c = table.columns[i]!;
    const value = row[c.name];
    if (value == null && c.optional && !c.nullable) continue;
    result[c.name] = decodeColumnValue(c, value);
  }
  return result;
}

function decodeProjected(row: RecordValue, selectedCols: readonly SchemaColumnSpec[]): RecordValue {
  const result = Object.create(null) as RecordValue;
  for (let i = 0; i < selectedCols.length; i++) {
    const c = selectedCols[i]!;
    if (c.name === "_id" || c.name === "_creationTime") {
      result[c.name] = row[c.name];
      continue;
    }
    const value = row[c.name];
    if (value == null && c.optional && !c.nullable) continue;
    result[c.name] = decodeColumnValue(c, value);
  }
  return result;
}

function extractPointReadId(req: RecordValue): string | undefined {
  if (req.op !== "read") return undefined;
  const range = Array.isArray(req.range) ? req.range : [];
  const where = record(req.where) ? req.where : {};
  const whereKeys = Object.keys(where);
  if (range.length === 0 && whereKeys.length === 1 && whereKeys[0] === "_id" && typeof where._id === "string") {
    return where._id;
  }
  if (
    whereKeys.length === 0 &&
    range.length === 1 &&
    record(range[0]) &&
    range[0].op === "eq" &&
    range[0].field === "_id" &&
    typeof range[0].value === "string"
  ) {
    return range[0].value;
  }
  return undefined;
}

export function decodeTableRow(table: SchemaTableSpec, row: RecordValue): RecordValue {
  return decode(table, row);
}

function isClusteredWithoutIdIndex(table: SchemaTableSpec): boolean {
  if (!table.clustered || table.clustered.idIndex !== false) return false;
  const fields = table.clustered.fields;
  return !(fields.length === 1 && fields[0]!.toLowerCase() === "_id");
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

interface ReadCacheEntry {
  value: string;
  size: number;
  dep: ReadDependency;
}

/** The only capability available to a hosted function. Never accept SQL, identifiers
 * or binding names directly from a guest. The schema has already been validated. */
// Scoped to one hub and committed database state with predicate-level invalidation.
// Cache only the serialized result of an exact database operation, never application
// code, identities, storage capabilities, or the result of an authorized handler.
export class ReadCache {
  private items = new Map<string, ReadCacheEntry>();
  private byTable = new Map<string, Set<string>>();
  private size = 0;

  clear() {
    this.items.clear();
    this.byTable.clear();
    this.size = 0;
  }

  invalidateChanges(changes?: readonly RowChange[]) {
    if (!changes || changes.length === 0) {
      this.clear();
      return;
    }
    for (let i = 0; i < changes.length; i++) {
      const change = changes[i]!;
      const keys = this.byTable.get(change.table);
      if (!keys || keys.size === 0) continue;
      for (const key of keys) {
        const entry = this.items.get(key);
        if (!entry) {
          keys.delete(key);
          continue;
        }
        const hitBefore = change.before ? matchesReadDependency(entry.dep, change.before, change.table) : false;
        const hitAfter = change.after ? matchesReadDependency(entry.dep, change.after, change.table) : false;
        if (hitBefore || hitAfter || (!change.before && !change.after)) {
          this.items.delete(key);
          keys.delete(key);
          this.size -= entry.size;
        }
      }
      if (keys.size === 0) this.byTable.delete(change.table);
    }
  }

  get(request: string): ReadCacheEntry | undefined {
    return this.items.get(request);
  }

  put(request: string, value: string, dep: ReadDependency) {
    const size = request.length + value.length;
    if (size > 32768) return;
    const existing = this.items.get(request);
    if (existing) this.size -= existing.size;
    while (this.items.size > 0 && (this.size + size > 1024 * 1024 || this.items.size >= 512)) {
      const oldestKey = this.items.keys().next().value;
      if (oldestKey === undefined) break;
      const oldest = this.items.get(oldestKey);
      this.items.delete(oldestKey);
      if (oldest) {
        this.size -= oldest.size;
        const oldTable = oldest.dep.kind === "raw" ? oldest.dep.tables[0] : oldest.dep.table;
        if (oldTable) {
          const set = this.byTable.get(oldTable);
          if (set) {
            set.delete(oldestKey);
            if (set.size === 0) this.byTable.delete(oldTable);
          }
        }
      }
    }
    this.items.set(request, { value, size, dep });
    this.size += size;
    const tableName = dep.kind === "raw" ? dep.tables[0] : dep.table;
    if (tableName) {
      let set = this.byTable.get(tableName);
      if (!set) {
        set = new Set();
        this.byTable.set(tableName, set);
      }
      set.add(request);
    }
  }
}

const MAX_QUERY_LIMIT = 16384;
const ALLOWED_AGGREGATE_KEYS = new Set(["count", "sum", "avg", "min", "max"]);

export class FunctionDatabase {
  readonly reads = new Set<string>();
  readonly dependencies: ReadDependency[] = [];
  readonly writes: Write[] = [];
  sqlStatements = 0;
  rowsRead = 0;
  rowsWritten = 0;
  private remainingSearches = 4;
  private remainingCalls = 256;
  private remainingBytes = 8 * 1024 * 1024;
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
    const requestBytes = utf8Bytes(payload);
    check(requestBytes <= this.maxPayload, "Invalid database operation.");
    check(--this.remainingCalls >= 0, "Function database call limit exceeded.");
    const req: unknown = JSON.parse(payload);
    check(record(req), "Invalid database operation.");
    const table = this.schema.tables.find((t) => t.name === req.table);
    check(table, "Unknown application table.");
    const read =
      req.op === "search" ||
      req.op === "vector" ||
      req.op === "read" ||
      req.op === "count" ||
      req.op === "aggregate" ||
      req.op === "page";
    const cache =
      !this.writable && (req.op === "read" || req.op === "page" || req.op === "count" || req.op === "aggregate")
        ? this.cache
        : undefined;
    const cached = cache?.get(payload);
    let response: string;
    if (cached === undefined) {
      if (read) {
        const pointId = extractPointReadId(req);
        const { result, dep } = this.preview(table.name, () => this.select(table, req), pointId);
        this.dependencies.push(dep);
        response = JSON.stringify(result);
        cache?.put(payload, response, dep);
      } else {
        response = JSON.stringify(this.stage(table, req));
      }
    } else {
      this.reads.add(table.name);
      this.dependencies.push(cached.dep);
      response = cached.value;
    }
    this.remainingBytes -= utf8Bytes(response) + requestBytes;
    check(this.remainingBytes >= 0, "Function database byte limit exceeded.");
    return response;
  }

  /**
   * Direct structured execution for verified in-DO fast plans.
   * Avoids redundant JSON parse/stringify while preserving identical schema
   * validation, dependency recording, preview semantics, and call limits.
   */
  exec(req: RecordValue): unknown {
    check(--this.remainingCalls >= 0, "Function database call limit exceeded.");
    const table = this.schema.tables.find((t) => t.name === req.table);
    check(table, "Unknown application table.");
    const read =
      req.op === "search" ||
      req.op === "vector" ||
      req.op === "read" ||
      req.op === "count" ||
      req.op === "aggregate" ||
      req.op === "page";
    if (read) {
      const pointId = extractPointReadId(req);
      const { result, dep } = this.preview(table.name, () => this.select(table, req), pointId);
      this.dependencies.push(dep);
      return result;
    }
    return this.stage(table, req);
  }

  // Read-your-writes without holding a SQLite transaction across isolate awaits.
  // The temporary replay is always rolled back before returning control to the guest.
  private preview<T>(tableName: string, read: () => T, pointId?: string): T {
    if (!this.writes.length) return read();
    const relevant = this.writes.filter((w) => w.table.name === tableName);
    if (relevant.length === 0) return read();
    if (pointId !== undefined && !relevant.some((w) => w.id === pointId)) return read();
    this.sqlStatements += relevant.length;
    this.remainingReplay -= relevant.length;
    check(this.remainingReplay >= 0, "Transaction replay limit exceeded.");
    const rollback = new Error("rollback");
    let value: T;
    try {
      this.sql.transactionSync!(() => {
        for (let i = 0; i < relevant.length; i++) {
          this.executeWrite(relevant[i]!);
        }
        value = read();
        throw rollback;
      });
    } catch (err) {
      if (err !== rollback) throw err;
    }
    return value!;
  }

  private select(table: SchemaTableSpec, req: RecordValue): { result: unknown; dep: ReadDependency } {
    this.reads.add(table.name);
    if (req.op === "vector" || req.op === "search") {
      check(--this.remainingSearches >= 0, "Search limit exceeded.");
      const dep: ReadDependency = { kind: "raw", tables: [table.name] };
      if (req.op === "vector") {
        const { hits } = this.search.vector(req as unknown as DbVectorSearchInput);
        this.rowsRead += hits.length;
        return { result: hits.map((hit) => ({ ...hit, doc: decode(table, hit.doc) })), dep };
      }
      const index = table.searchIndexes?.find((idx) => idx.name === req.indexName);
      check(index && index.searchField === req.searchField, "Unknown search field.");
      const { items } = this.search.search(req as unknown as DbSearchInput);
      this.rowsRead += items.length;
      return { result: items.map((row) => ({ ...decode(table, row), _score: row._score })), dep };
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
    const depClauses: IndexRangeOp[] = [];
    const eqEncoded = new Map<string, unknown>();
    let pointId: string | undefined;
    for (const clause of predicates) {
      const c = column(table, clause.field);
      const op = ops.get(clause.op);
      check(op, "Invalid index operator.");
      if (clause.value == null) {
        check(op === "=", "Invalid null comparison.");
        conditions.push(`"${c.name}" IS NULL`);
        depClauses.push({ op: "eq", field: c.name, value: null });
      } else {
        const encoded = encode(c, clause.value);
        conditions.push(`"${c.name}" ${op} ?`);
        params.push(encoded);
        if (op === "=") {
          eqEncoded.set(c.name, encoded);
        }
        depClauses.push({ op: clause.op as IndexRangeOp["op"], field: c.name, value: clause.value });
        if (predicates.length === 1 && c.name === "_id" && clause.op === "eq" && typeof clause.value === "string") {
          pointId = clause.value;
        }
      }
    }
    const dep: ReadDependency = pointId !== undefined && req.op === "read"
      ? { kind: "point", table: table.name, id: pointId }
      : {
          kind: "scan",
          table: table.name,
          ...(depClauses.length > 0 ? { clauses: depClauses } : {}),
        };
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
    const limit = req.limit ?? MAX_QUERY_LIMIT;
    check(
      typeof limit === "number" && Number.isInteger(limit) && limit >= 0 && limit <= MAX_QUERY_LIMIT,
      "Invalid limit.",
    );
    const page = req.op === "page";
    if (page) {
      check(
        limit > 0 && limit < MAX_QUERY_LIMIT && fields.every((c) => !c.nullable && !c.optional && c.sqlType !== "JSON"),
        `Pagination requires non-null scalar ordering and a page size of 1–${MAX_QUERY_LIMIT - 1}.`,
      );
      if (req.cursor != null) {
        check(typeof req.cursor === "string", "Invalid cursor.");
        const cursor: unknown = JSON.parse(req.cursor);
        check(record(cursor) && cursor.order === order.join(",") && typeof cursor.id === "string", "Invalid cursor.");
        const raw = cursor.values;
        check(Array.isArray(raw) && raw.length === fields.length, "Invalid cursor values.");
        const values = fields.map((field, i) => encode(field, raw[i]));
        let prefixLen = 0;
        while (prefixLen < names.length) {
          const colName = names[prefixLen]!;
          if (!eqEncoded.has(colName) || eqEncoded.get(colName) !== values[prefixLen]) break;
          prefixLen++;
        }
        const remNames = names.slice(prefixLen);
        const remValues = values.slice(prefixLen);
        if (remNames.length === 0) {
          if (tieBreak) {
            conditions.push('"_id" > ?');
            params.push(cursor.id);
          } else {
            conditions.push("1 = 0");
          }
        } else if (!tieBreak) {
          if (remNames.length === 1) {
            conditions.push(`"${remNames[0]!}" ${desc ? "<" : ">"} ?`);
            params.push(remValues[0]);
          } else {
            const keys = "(" + remNames.map((name) => `"${name}"`).join(",") + ")";
            const slots = "(" + remNames.map(() => "?").join(",") + ")";
            conditions.push(`${keys} ${desc ? "<" : ">"} ${slots}`);
            params.push(...remValues);
          }
        } else if (!desc) {
          // ASC + ASC _id tie-break collapses into a single row-value seek with no OR.
          const allKeys = "(" + [...remNames, "_id"].map((name) => `"${name}"`).join(",") + ")";
          const allSlots = "(" + [...remNames, "_id"].map(() => "?").join(",") + ")";
          conditions.push(`${allKeys} > ${allSlots}`);
          params.push(...remValues, cursor.id);
        } else if (remNames.length === 1) {
          // DESC + ASC _id tie-break: top-level <= bound enables index seek instead of MULTI-INDEX OR.
          const k = `"${remNames[0]!}"`;
          conditions.push(`(${k} <= ? AND (${k} < ? OR (${k} = ? AND "_id" > ?)))`);
          params.push(remValues[0], remValues[0], remValues[0], cursor.id);
        } else {
          const keys = "(" + remNames.map((name) => `"${name}"`).join(",") + ")";
          const slots = "(" + remNames.map(() => "?").join(",") + ")";
          conditions.push(`(${keys} <= ${slots} AND (${keys} < ${slots} OR (${keys} = ${slots} AND "_id" > ?)))`);
          params.push(...remValues, ...remValues, ...remValues, cursor.id);
        }
      }
    }
    const from = `FROM "${table.name}"${conditions.length ? " WHERE " + conditions.join(" AND ") : ""}`;
    if (req.op === "count") {
      return { result: Number(this.read(`SELECT COUNT(*) AS cnt ${from}`, params)[0]!.cnt), dep };
    }
    if (req.op === "aggregate") {
      const spec = req.aggregate;
      check(record(spec), "Invalid aggregate specification.");
      for (const k of Object.keys(spec)) {
        check(ALLOWED_AGGREGATE_KEYS.has(k), "Invalid aggregate operation.");
      }
      const exprs: string[] = [];
      const outKeys: Array<"count" | "sum" | "avg" | "min" | "max"> = [];
      if (spec.count !== undefined) {
        check(spec.count === true, "Invalid count aggregate.");
        exprs.push("COUNT(*) AS __agg_count");
        outKeys.push("count");
      }
      if (spec.sum !== undefined) {
        const col = column(table, spec.sum);
        check(col.sqlType === "INTEGER" || col.sqlType === "REAL", "sum() requires a numeric column.");
        exprs.push(`SUM("${col.name}") AS __agg_sum`);
        outKeys.push("sum");
      }
      if (spec.avg !== undefined) {
        const col = column(table, spec.avg);
        check(col.sqlType === "INTEGER" || col.sqlType === "REAL", "avg() requires a numeric column.");
        exprs.push(`AVG("${col.name}") AS __agg_avg`);
        outKeys.push("avg");
      }
      if (spec.min !== undefined) {
        const col = column(table, spec.min);
        check(
          col.sqlType === "INTEGER" || col.sqlType === "REAL" || col.sqlType === "TEXT",
          "min() requires a numeric or text column.",
        );
        exprs.push(`MIN("${col.name}") AS __agg_min`);
        outKeys.push("min");
      }
      if (spec.max !== undefined) {
        const col = column(table, spec.max);
        check(
          col.sqlType === "INTEGER" || col.sqlType === "REAL" || col.sqlType === "TEXT",
          "max() requires a numeric or text column.",
        );
        exprs.push(`MAX("${col.name}") AS __agg_max`);
        outKeys.push("max");
      }
      check(exprs.length > 0, "Aggregate requires at least one operation.");
      const row = this.read(`SELECT ${exprs.join(", ")} ${from}`, params)[0] ?? {};
      const result: RecordValue = {};
      for (const k of outKeys) {
        const val = row["__agg_" + k];
        result[k] = val === undefined ? null : val;
      }
      return { result, dep };
    }
    let selectedCols: SchemaColumnSpec[] | undefined;
    if (!page && req.columns !== undefined) {
      check(Array.isArray(req.columns) && req.columns.length > 0 && req.columns.length <= table.columns.length + 2, "Invalid projection columns.");
      const seen = new Set<string>();
      selectedCols = [];
      for (let i = 0; i < req.columns.length; i++) {
        const col = column(table, req.columns[i]);
        if (!seen.has(col.name)) {
          seen.add(col.name);
          selectedCols.push(col);
        }
      }
    }
    const selectList = selectedCols ? selectedCols.map((c) => `"${c.name}"`).join(", ") : "*";
    const rows = this.read(`SELECT ${selectList} ${from} ORDER BY ${order.join(",")} LIMIT ?`, [
      ...params,
      page || req.limit === undefined ? limit + 1 : limit,
    ]);
    const items = rows
      .slice(0, limit)
      .map((row) => (selectedCols ? decodeProjected(row, selectedCols) : decode(table, row)));
    if (!page) {
      check(rows.length <= limit, "Too many results. Use paginate().");
      return { result: items, dep };
    }
    const last = items[items.length - 1];
    const isDone = rows.length <= limit;
    return {
      result: {
        items,
        isDone,
        nextCursor:
          isDone || !last
            ? null
            : JSON.stringify({ order: order.join(","), values: names.map((name) => last[name]), id: last._id }),
      },
      dep,
    };
  }

  private stage(table: SchemaTableSpec, req: RecordValue): unknown {
    check(this.writable, "Queries are read-only.");
    const hasExplicitId = req.id !== undefined && req.id !== null;
    const id = req.id ?? (req.op === "insert" ? crypto.randomUUID() : null);
    check(typeof id === "string" && id.length > 0 && id.length <= 256, "Invalid document id.");
    if (req.op === "delete") {
      this.reads.add(table.name);
      this.dependencies.push({ kind: "point", table: table.name, id });
      if (!this.preview(table.name, () => this.findUniqueForMutation(table, id), id)) return false;
      this.writes.push({ table, id, kind: "delete", sql: `DELETE FROM "${table.name}" WHERE "_id" = ?`, params: [id] });
      return true;
    }
    if (req.op === "patch") {
      check(record(req.patch), "Invalid patch operation.");
      const patchKeys = Object.keys(req.patch);
      for (let i = 0; i < patchKeys.length; i++) {
        check(table.columns.some((c) => c.name === patchKeys[i]), `Unknown column "${patchKeys[i]}".`);
      }
      let doc: RecordValue;
      if (record(req.value)) {
        doc = validateInsertDoc(table, req.value);
      } else {
        const existing = this.preview(table.name, () => this.findUniqueForMutation(table, id), id);
        check(existing, "Document not found.");
        doc = validatePatchDoc(table, existing, req.patch);
      }
      if (isClusteredWithoutIdIndex(table)) {
        const existing = this.preview(table.name, () => this.findUniqueForMutation(table, id), id);
        check(existing, "Document not found.");
      }
      if (patchKeys.length === 0) return null;
      const afterDoc = Object.create(null) as RecordValue;
      afterDoc._id = id;
      const colMap = new Map<string, SchemaColumnSpec>();
      for (let i = 0; i < table.columns.length; i++) {
        const c = table.columns[i]!;
        colMap.set(c.name, c);
        const raw = Object.hasOwn(doc, c.name) ? doc[c.name] : undefined;
        if (raw == null) {
          if (c.nullable || !c.optional) afterDoc[c.name] = null;
        } else {
          afterDoc[c.name] = raw;
        }
      }
      const setColumns: string[] = [];
      const setValues: unknown[] = [];
      for (let i = 0; i < patchKeys.length; i++) {
        const k = patchKeys[i]!;
        const c = colMap.get(k)!;
        setColumns.push(c.name);
        const raw = Object.hasOwn(doc, c.name) ? doc[c.name] : undefined;
        setValues.push(encode(c, raw, table));
      }
      this.writes.push({ table, id, columns: setColumns, params: setValues, kind: "update", afterDoc });
      return null;
    }
    const doc = validateInsertDoc(table, req.value);
    const columns: string[] = [];
    const values: unknown[] = [];
    const afterDoc = Object.create(null) as RecordValue;
    afterDoc._id = id;
    for (let i = 0; i < table.columns.length; i++) {
      const c = table.columns[i]!;
      columns.push(c.name);
      const raw = Object.hasOwn(doc, c.name) ? doc[c.name] : undefined;
      values.push(encode(c, raw, table));
      if (raw == null) {
        if (c.nullable || !c.optional) afterDoc[c.name] = null;
      } else {
        afterDoc[c.name] = raw;
      }
    }
    if (req.op === "insert") {
      if (hasExplicitId && isClusteredWithoutIdIndex(table)) {
        const dup = this.preview(
          table.name,
          () => this.read(`SELECT 1 AS exists_flag FROM "${table.name}" WHERE "_id" = ? LIMIT 1`, [id]).length > 0,
          id,
        );
        if (dup) {
          throw new LiveError("conflict", `Duplicate _id ${JSON.stringify(id)} in clustered table "${table.name}".`);
        }
      }
      const creationTime = Date.now();
      afterDoc._creationTime = creationTime;
      columns.unshift("_id", "_creationTime");
      values.unshift(id, creationTime);
      const sql = `INSERT INTO "${table.name}" (${columns.map(c => `"${c}"`).join(",")}) VALUES (${columns.map(() => "?").join(",")})`;
      this.writes.push({ table, id, sql, params: values, kind: "insert", afterDoc, ...(hasExplicitId ? { explicitId: true } : {}) });
      return id;
    }
    check(req.op === "replace" && columns.length, "Invalid write operation.");
    if (isClusteredWithoutIdIndex(table)) {
      const existing = this.preview(table.name, () => this.findUniqueForMutation(table, id), id);
      check(existing, "Document not found.");
    }
    this.writes.push({ table, id, columns, params: values, kind: "update", afterDoc });
    return null;
  }

  private findUniqueForMutation(table: SchemaTableSpec, id: string): RecordValue | null {
    const row = this.mutationRow(table, id);
    return row ? decode(table, row) : null;
  }

  private mutationRow(table: SchemaTableSpec, id: string): RecordValue | null {
    const limit = isClusteredWithoutIdIndex(table) ? " LIMIT 2" : "";
    const rows = this.read(`SELECT * FROM "${table.name}" WHERE "_id" = ?${limit}`, [id]);
    if (rows.length > 1) {
      throw new LiveError(
        "conflict",
        `Ambiguous _id ${JSON.stringify(id)} matches multiple rows in clustered table "${table.name}" (idIndex: false).`,
      );
    }
    return rows[0] ?? null;
  }

  private executeWrite(write: Write, stored?: RecordValue | null): boolean {
    if (write.kind !== "update") {
      this.sql.exec(write.sql, ...write.params);
      return true;
    }

    // SQLite maintains an index whenever its columns appear in SET, even
    // for unchanged keys. Compare encoded values to the raw row already
    // read inside this commit, never a cached document from an earlier read.
    const assignments: string[] = [];
    const values: unknown[] = [];
    for (let i = 0; i < write.columns.length; i++) {
      const column = write.columns[i]!;
      const value = write.params[i];
      if (stored && stored[column] === value) continue;
      assignments.push(`"${column}" = ?`);
      values.push(value);
    }
    if (!assignments.length) return false;
    this.sql.exec(`UPDATE "${write.table.name}" SET ${assignments.join(",")} WHERE "_id" = ?`, ...values, write.id);
    return true;
  }

  apply(): RowChange[] {
    return this.writes.map((write) => {
      const { table, id, kind } = write;
      if (kind === "insert" && write.explicitId && isClusteredWithoutIdIndex(table)) {
        const dup = this.read(`SELECT 1 AS exists_flag FROM "${table.name}" WHERE "_id" = ? LIMIT 1`, [id]);
        if (dup.length > 0) {
          throw new LiveError("conflict", `Duplicate _id ${JSON.stringify(id)} in clustered table "${table.name}".`);
        }
      }
      const stored = kind === "insert" ? null : this.mutationRow(table, id);
      check(kind === "insert" || stored, "Document no longer exists.");
      const before = stored ? decode(table, stored) : null;
      if (this.executeWrite(write, stored)) {
        this.sqlStatements++;
        this.rowsWritten++;
      }
      // Even an identical replacement keeps its logical change, receipts,
      // commit sequence and subscriber invalidation.
      const after = kind === "delete" ? null : write.afterDoc;
      if (after && before) after._creationTime = before._creationTime;
      return { table: table.name, id, op: kind, before, after, decoded: true, source: "function" as const };
    });
  }
}
