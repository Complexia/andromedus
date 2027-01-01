import { serializeCachePrincipal } from "./auth";
import { matchesReadDependency, type ReadDependency, type RowChange } from "./reactivity";
import type { LiveSocketHandle } from "./hub-core";
import { decodeVectorBlob, type SchemaColumnSpec, type SchemaSnapshot, type SchemaTableSpec } from "./schema-sql";
import type { LiveUser, QueryDeltaOp } from "./types";

export interface SocketQuerySubRecord {
  subId: string;
  path: string;
  args: Record<string, unknown>;
}

export interface LiveQuerySubscriber {
  connId: string;
  subId: string;
  ws: LiveSocketHandle;
}

export interface LiveQueryDeltaSpec {
  table: string;
  order?: { field: string; dir: "asc" | "desc" };
  limit?: number;
  /** If set, project row fields before sending so no extra fields leak to clients. */
  projection?: string[];
  /** Optional column schema metadata for decoding raw SQL row changes before emitting deltas. */
  columns?: readonly SchemaColumnSpec[];
  /** If false or omitted, fall back to full query re-evaluation. */
  eligible: boolean;
}

export interface LiveQueryDeltaResult {
  kind: "delta";
  ops: QueryDeltaOp[];
  order?: { field: string; dir: "asc" | "desc" };
  limit?: number;
}

export type ComputeDeltaResult =
  | LiveQueryDeltaResult
  | { kind: "refetch" }
  | { kind: "noop" };

export interface LiveQueryGroup {
  key: string;
  release: string;
  path: string;
  args: Record<string, unknown>;
  user: LiveUser | null;
  principalIndependent?: boolean;
  dependencies: ReadDependency[];
  deltaSpec?: LiveQueryDeltaSpec;
  indexedKeys: string[];
  version: number;
  subscribers: Map<string, LiveQuerySubscriber>; // key: connId + "\0" + subId
}

function getFieldValue(row: Record<string, unknown>, path: string): unknown {
  if (!path.includes(".")) {
    return Object.prototype.hasOwnProperty.call(row, path) ? row[path] : undefined;
  }
  const parts = path.split(".");
  let current: unknown = row;
  for (let i = 0; i < parts.length; i++) {
    if (current === null || current === undefined || typeof current !== "object") {
      return undefined;
    }
    const part = parts[i]!;
    if (!Object.prototype.hasOwnProperty.call(current, part)) {
      return undefined;
    }
    current = (current as Record<string, unknown>)[part];
  }
  return current;
}

function comparePrimitiveSortValues(a: unknown, b: unknown): number | null {
  const aNil = a === null || a === undefined;
  const bNil = b === null || b === undefined;
  if (aNil && bNil) return 0;
  if (aNil) return -1;
  if (bNil) return 1;
  if (typeof a === "number" && typeof b === "number") {
    if (Number.isNaN(a) || Number.isNaN(b)) return null;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (typeof a === "string" && typeof b === "string") {
    return a < b ? -1 : a > b ? 1 : 0;
  }
  return null;
}

/**
 * Compares two sort values according to SQLite ORDER BY semantics:
 * - ASC:  NULL sorts BEFORE non-null (`null < value` -> -1)
 * - DESC: NULL sorts AFTER non-null (`null` after `value` -> +1)
 */
export function compareSqliteSortValues(
  a: unknown,
  b: unknown,
  dir: "asc" | "desc",
): number | null {
  const rawCmp = comparePrimitiveSortValues(a, b);
  if (rawCmp === null) return null;
  if (rawCmp === 0) return 0;
  return dir === "desc" ? -rawCmp : rawCmp;
}

function resolveTableColumns(
  schema: SchemaSnapshot | SchemaTableSpec | undefined,
  tableName: string,
): readonly SchemaColumnSpec[] | undefined {
  if (!schema) return undefined;
  if ("columns" in schema && Array.isArray(schema.columns)) {
    return schema.columns;
  }
  if ("tables" in schema && Array.isArray(schema.tables)) {
    const lower = tableName.toLowerCase();
    return schema.tables.find((t) => t.name.toLowerCase() === lower)?.columns;
  }
  return undefined;
}

function isStrictStructuredJsonColumn(col: SchemaColumnSpec): boolean {
  if (col.kind === "object" || col.kind === "array" || col.kind === "record") return true;
  const t = col.jsonSchema?.type;
  return t === "object" || t === "array";
}

function decodeRawSqliteRow(
  row: Record<string, unknown>,
  columns: readonly SchemaColumnSpec[],
): { ok: true; row: Record<string, unknown> } | { ok: false } {
  const out: Record<string, unknown> = { ...row };
  for (let i = 0; i < columns.length; i++) {
    const col = columns[i]!;
    if (!Object.prototype.hasOwnProperty.call(row, col.name)) continue;
    const raw = row[col.name];
    if (raw === null || raw === undefined) {
      if (col.optional && !col.nullable) {
        delete out[col.name];
      } else {
        out[col.name] = null;
      }
      continue;
    }
    if (col.sqlType === "BOOLEAN") {
      if (typeof raw === "boolean") {
        out[col.name] = raw;
      } else if (typeof raw === "number") {
        out[col.name] = Boolean(raw);
      } else {
        return { ok: false };
      }
    } else if (col.sqlType === "JSON") {
      if (raw instanceof Uint8Array || raw instanceof ArrayBuffer) {
        const decoded = decodeVectorBlob(raw);
        if (!decoded) return { ok: false };
        out[col.name] = decoded;
      } else if (typeof raw === "string") {
        try {
          out[col.name] = JSON.parse(raw);
        } catch {
          return { ok: false };
        }
      } else {
        out[col.name] = raw;
      }
    }
  }
  return { ok: true, row: out };
}

function normalizeChangeRow(
  row: Record<string, unknown> | null,
  change: RowChange,
  columns: readonly SchemaColumnSpec[] | undefined,
): { ok: true; row: Record<string, unknown> | null } | { ok: false } {
  if (!row) return { ok: true, row: null };
  if (change.decoded === true || change.source === "function") {
    return { ok: true, row };
  }
  if (change.source === "raw_sql") {
    if (!columns) return { ok: false };
    return decodeRawSqliteRow(row, columns);
  }
  if (!columns || columns.length === 0) {
    return { ok: true, row };
  }

  let needsDecode = false;
  for (let i = 0; i < columns.length; i++) {
    const col = columns[i]!;
    if (!Object.prototype.hasOwnProperty.call(row, col.name)) continue;
    const val = row[col.name];
    if (val === null && col.optional && !col.nullable) {
      needsDecode = true;
      continue;
    }
    if (val === null || val === undefined) continue;
    if (col.sqlType === "BOOLEAN" && typeof val === "number") {
      needsDecode = true;
    } else if (col.sqlType === "JSON" && (val instanceof Uint8Array || val instanceof ArrayBuffer)) {
      needsDecode = true;
    } else if (col.sqlType === "JSON" && typeof val === "string") {
      if (isStrictStructuredJsonColumn(col)) {
        needsDecode = true;
      } else {
        // Ambiguous JSON string on an undecoded row (could be raw SQLite JSON text or a JS string) -> refetch safely.
        return { ok: false };
      }
    }
  }

  if (!needsDecode) {
    return { ok: true, row };
  }
  return decodeRawSqliteRow(row, columns);
}

function isFieldEqualityConstrained(
  dep: Extract<ReadDependency, { kind: "scan" }>,
  field: string,
): boolean {
  if (dep.clauses) {
    for (let i = 0; i < dep.clauses.length; i++) {
      const c = dep.clauses[i]!;
      if (c.op === "eq" && c.field === field) return true;
    }
  }
  if (dep.where && Object.prototype.hasOwnProperty.call(dep.where, field)) {
    return true;
  }
  return false;
}

function withRowId(
  row: Record<string, unknown> | null | undefined,
  fallbackId: string,
): Record<string, unknown> | null {
  if (!row || typeof row !== "object" || Array.isArray(row)) return null;
  if (row._id !== undefined || !fallbackId) return row;
  return { ...row, _id: fallbackId };
}

function resolveRowId(row: Record<string, unknown> | null | undefined, fallbackId: string): string {
  if (row) {
    if (row._id !== undefined && row._id !== null && String(row._id).length > 0) {
      return String(row._id);
    }
    if (row.id !== undefined && row.id !== null && String(row.id).length > 0) {
      return String(row.id);
    }
  }
  return fallbackId;
}

/**
 * Computes compact row-level delta operations for a reactive query group given a batch of row changes.
 * Returns:
 * - `{ kind: "delta", ops, order?, limit? }` when the change can be applied client-side with 0 re-evaluation
 * - `{ kind: "noop" }` when no change affects the group's predicate
 * - `{ kind: "refetch" }` when a full re-evaluation is required (ineligible query, table-wide change,
 *   delete/eviction on a bounded top-N list, etc.)
 */
export function computeDelta(
  group: LiveQueryGroup,
  changes: readonly RowChange[],
  schema?: SchemaSnapshot | SchemaTableSpec,
): ComputeDeltaResult {
  const spec = group.deltaSpec;
  if (!spec || !spec.eligible) {
    return { kind: "refetch" };
  }
  if (group.dependencies.length !== 1) {
    return { kind: "refetch" };
  }
  const dep = group.dependencies[0]!;
  if (dep.kind !== "scan") {
    return { kind: "refetch" };
  }
  if (dep.table.toLowerCase() !== spec.table.toLowerCase()) {
    return { kind: "refetch" };
  }
  if (dep.cursor !== undefined && dep.cursor !== null) {
    return { kind: "refetch" };
  }
  // Guard 1: A projected list that omits the sort field cannot be re-sorted client-side
  // against existing rows whose sort keys were omitted from the initial snapshot.
  if (
    spec.order &&
    spec.projection &&
    spec.projection.length > 0 &&
    !spec.projection.includes(spec.order.field)
  ) {
    return { kind: "refetch" };
  }
  // Guard 2: Sorting by a constant equality-constrained column (other than unique `_id`)
  // would collapse every row to a tie and scramble order by `_id` instead of SQLite's true tie-breaker.
  if (
    spec.order &&
    spec.order.field !== "_id" &&
    isFieldEqualityConstrained(dep, spec.order.field)
  ) {
    return { kind: "refetch" };
  }
  if (changes.length === 0) {
    return { kind: "noop" };
  }

  const tableColumns = spec.columns ?? resolveTableColumns(schema, spec.table);
  const targetTableLower = spec.table.toLowerCase();
  const hasLimit = spec.limit !== undefined && spec.limit > 0;
  const ops: QueryDeltaOp[] = [];

  for (let i = 0; i < changes.length; i++) {
    const change = changes[i]!;
    if (change.table.toLowerCase() !== targetTableLower) {
      continue;
    }
    if (!change.before && !change.after) {
      // Table-wide / raw SQL / snapshot / truncate change
      return { kind: "refetch" };
    }

    const decodedBefore = normalizeChangeRow(withRowId(change.before, change.id), change, tableColumns);
    const decodedAfter = normalizeChangeRow(withRowId(change.after, change.id), change, tableColumns);
    if (!decodedBefore.ok || !decodedAfter.ok) {
      return { kind: "refetch" };
    }
    const beforeRow = decodedBefore.row;
    const afterRow = decodedAfter.row;
    const beforeMatch = Boolean(beforeRow && matchesReadDependency(dep, beforeRow, change.table));
    const afterMatch = Boolean(afterRow && matchesReadDependency(dep, afterRow, change.table));

    if (!beforeMatch && !afterMatch) {
      continue;
    }

    if (beforeMatch && !afterMatch) {
      // Row deleted or moved out of predicate
      if (hasLimit) {
        // An older row previously beyond `limit` may now enter the top-N window
        return { kind: "refetch" };
      }
      const delId = resolveRowId(beforeRow, change.id);
      if (!delId) {
        return { kind: "refetch" };
      }
      ops.push({ op: "delete", id: delId });
      continue;
    }

    // afterMatch is guaranteed true here, so afterRow is non-null
    const rowAfter = afterRow!;
    const id = resolveRowId(rowAfter, change.id);
    if (!id) {
      return { kind: "refetch" };
    }

    let sortKey: string | number | null | undefined;
    if (spec.order) {
      const rawSort = getFieldValue(rowAfter, spec.order.field);
      if (rawSort === undefined || rawSort === null) {
        sortKey = null;
      } else if (typeof rawSort === "string" || typeof rawSort === "number") {
        if (typeof rawSort === "number" && Number.isNaN(rawSort)) {
          return { kind: "refetch" };
        }
        sortKey = rawSort;
      } else {
        return { kind: "refetch" };
      }

      if (beforeMatch && hasLimit && beforeRow) {
        const beforeSort = getFieldValue(beforeRow, spec.order.field);
        if (beforeSort !== rawSort) {
          const dirCmp = compareSqliteSortValues(rawSort, beforeSort, spec.order.dir);
          // Demoted toward the tail of a bounded top-N window -> refetch to avoid missing #N+1
          if (dirCmp === null || dirCmp > 0) {
            return { kind: "refetch" };
          }
        }
      }
    }

    let row: Record<string, unknown>;
    if (spec.projection && spec.projection.length > 0) {
      const projected: Record<string, unknown> = {};
      for (let p = 0; p < spec.projection.length; p++) {
        const field = spec.projection[p]!;
        if (Object.prototype.hasOwnProperty.call(rowAfter, field)) {
          projected[field] = rowAfter[field];
        }
      }
      row = projected;
    } else {
      row = rowAfter;
    }

    ops.push(
      spec.order
        ? { op: "upsert", id, sortKey, row }
        : { op: "upsert", id, row },
    );
  }

  if (ops.length === 0) {
    return { kind: "noop" };
  }

  return {
    kind: "delta",
    ops,
    ...(spec.order ? { order: spec.order } : {}),
    ...(spec.limit !== undefined ? { limit: spec.limit } : {}),
  };
}

/**
 * Serializes the shared suffix of a `query_delta` frame ONCE so broadcasting to N
 * subscribers only prepends `{"type":"query_delta","subId":...` per distinct `subId`.
 */
export function serializeDeltaSuffix(
  version: number,
  delta: Pick<LiveQueryDeltaResult, "ops" | "order" | "limit">,
): string {
  let suffix = `,"version":${version},"ops":${JSON.stringify(delta.ops)}`;
  if (delta.order) {
    suffix += `,"order":${JSON.stringify(delta.order)}`;
  }
  if (delta.limit !== undefined) {
    suffix += `,"limit":${delta.limit}`;
  }
  suffix += "}";
  return suffix;
}

// Only diff the serialized result of an authorized query. This also covers
// user-specific projections that cannot use the SQL change fast path.
function keyedRows(json: string) {
  const values: unknown = JSON.parse(json);
  if (!Array.isArray(values) || !values.length || values.length > 512) return;
  const rows = new Map<string, Record<string, unknown>>();
  for (const row of values) {
    const id = row?._id;
    if (typeof id !== "string" || !id || rows.has(id)) return;
    rows.set(id, row);
  }
  return rows;
}

function diffRows(previous: string, current: string): LiveQueryDeltaResult | undefined {
  const before = keyedRows(previous);
  const after = keyedRows(current);
  if (!before || !after) return;
  const ops: QueryDeltaOp[] = [];
  const retained: string[] = [];
  for (const id of before.keys()) {
    if (after.has(id)) retained.push(id);
    else ops.push({ op: "delete", id });
  }
  let index = 0;
  for (const [id, row] of after) {
    // Existing clients update in place and append new rows. Never infer a
    // sort order, or materialize a different array than the query returned.
    if (index < retained.length && retained[index] !== id) return;
    index++;
    if (!before.has(id) || JSON.stringify(before.get(id)) !== JSON.stringify(row))
      ops.push({ op: "upsert", id, row });
    if (ops.length > 32) return;
  }
  return { kind: "delta", ops };
}

/**
 * Server-managed reactive query fanout registry.
 * Groups sockets sharing identical (release, path, canonicalArgs, principal) so
 * a matching commit evaluates each affected query ONCE and pushes a pre-serialized
 * JSON frame directly over WebSocket to every authorized subscriber in O(N).
 */
export class LiveQueryRegistry {
  // Bound retained JSON to 2 Mi code units per hub. A cold start or eviction
  // just sends a snapshot. Never persist this cache in socket attachments.
  private readonly snapshots = new Map<LiveQueryGroup, string>();

  private rememberSnapshot(group: LiveQueryGroup, json: string): void {
    this.snapshots.delete(group);
    if (group.deltaSpec?.eligible || json.length > 65536 || !json.startsWith("[{") ||
        !json.includes('"_id":') || this.groups.get(group.key) !== group) return;
    if (this.snapshots.size >= 32) this.snapshots.delete(this.snapshots.keys().next().value!);
    this.snapshots.set(group, json);
  }

  initialSnapshot(group: LiveQueryGroup, json: string): void {
    // A concurrent subscriber can see a different value. Rebase everyone
    // with a full result on the next refresh in that case.
    if (group.subscribers.size === 1) this.rememberSnapshot(group, json);
    else if (this.snapshots.get(group) !== json) this.snapshots.delete(group);
  }

  invalidateSnapshot(group: LiveQueryGroup): void {
    this.snapshots.delete(group);
  }

  resultDelta(group: LiveQueryGroup, json: string): LiveQueryDeltaResult | undefined {
    const previous = this.snapshots.get(group);
    this.rememberSnapshot(group, json);
    if (!previous || !this.snapshots.has(group)) return;
    const delta = diffRows(previous, json);
    return delta && serializeDeltaSuffix(group.version + 1, delta).length < json.length ? delta : undefined;
  }

  private readonly groups = new Map<string, LiveQueryGroup>();
  private readonly eqIndex = new Map<string, Set<string>>();
  private readonly tableWide = new Map<string, Set<string>>();
  private readonly byConn = new Map<string, Map<string, string>>(); // connId -> subId -> groupKey
  private hydrated = false;

  get activeGroupCount(): number {
    return this.groups.size;
  }

  get isHydrated(): boolean {
    return this.hydrated;
  }

  markHydrated(): void {
    this.hydrated = true;
  }

  clear(): void {
    this.snapshots.clear();
    this.groups.clear();
    this.eqIndex.clear();
    this.tableWide.clear();
    this.byConn.clear();
    this.hydrated = false;
  }

  static groupKey(
    release: string,
    path: string,
    serializedArgs: string,
    user: LiveUser | null,
    principalIndependent = false,
  ): string {
    return `${release}\0${path}\0${serializedArgs}\0${principalIndependent ? "*" : serializeCachePrincipal(user)}`;
  }

  private indexGroup(group: LiveQueryGroup): void {
    this.unindexGroup(group);
    if (group.dependencies.length === 0) return;
    for (let i = 0; i < group.dependencies.length; i++) {
      const dep = group.dependencies[i]!;
      if (dep.kind === "point") {
        const idxKey = `${dep.table}\0_id\0${dep.id}`;
        let set = this.eqIndex.get(idxKey);
        if (!set) this.eqIndex.set(idxKey, (set = new Set()));
        set.add(group.key);
        group.indexedKeys.push("E:" + idxKey);
      } else if (dep.kind === "scan") {
        const eqClause = dep.clauses?.find(
          (c) =>
            c.op === "eq" &&
            (typeof c.value === "string" || typeof c.value === "number" || typeof c.value === "boolean"),
        );
        if (eqClause) {
          const idxKey = `${dep.table}\0${eqClause.field}\0${String(eqClause.value)}`;
          let set = this.eqIndex.get(idxKey);
          if (!set) this.eqIndex.set(idxKey, (set = new Set()));
          set.add(group.key);
          group.indexedKeys.push("E:" + idxKey);
        } else {
          let set = this.tableWide.get(dep.table);
          if (!set) this.tableWide.set(dep.table, (set = new Set()));
          set.add(group.key);
          group.indexedKeys.push("T:" + dep.table);
        }
      } else if (dep.kind === "raw") {
        for (let j = 0; j < dep.tables.length; j++) {
          const t = dep.tables[j]!;
          let set = this.tableWide.get(t);
          if (!set) this.tableWide.set(t, (set = new Set()));
          set.add(group.key);
          group.indexedKeys.push("T:" + t);
        }
      }
    }
  }

  private unindexGroup(group: LiveQueryGroup): void {
    for (let i = 0; i < group.indexedKeys.length; i++) {
      const ik = group.indexedKeys[i]!;
      const isEq = ik.startsWith("E:");
      const raw = ik.slice(2);
      const map = isEq ? this.eqIndex : this.tableWide;
      const bucket = map.get(raw);
      if (bucket) {
        bucket.delete(group.key);
        if (bucket.size === 0) map.delete(raw);
      }
    }
    group.indexedKeys.length = 0;
  }

  subscribe(params: {
    connId: string;
    subId: string;
    ws: LiveSocketHandle;
    release: string;
    path: string;
    args: Record<string, unknown>;
    serializedArgs: string;
    user: LiveUser | null;
    principalIndependent?: boolean;
    dependencies: ReadDependency[];
    deltaSpec?: LiveQueryDeltaSpec;
  }): LiveQueryGroup {
    // Replace any existing subscription with the same (connId, subId)
    this.unsubscribe(params.connId, params.subId);

    const principalIndependent = params.principalIndependent === true;
    const key = LiveQueryRegistry.groupKey(
      params.release,
      params.path,
      params.serializedArgs,
      params.user,
      principalIndependent,
    );
    let group = this.groups.get(key);
    if (!group) {
      group = {
        key,
        release: params.release,
        path: params.path,
        args: params.args,
        user: principalIndependent ? null : params.user,
        ...(principalIndependent ? { principalIndependent: true } : {}),
        dependencies: params.dependencies,
        ...(params.deltaSpec !== undefined ? { deltaSpec: params.deltaSpec } : {}),
        indexedKeys: [],
        version: 1,
        subscribers: new Map(),
      };
      this.groups.set(key, group);
      this.indexGroup(group);
    } else {
      if (params.dependencies.length > 0 && group.dependencies.length === 0) {
        group.dependencies = params.dependencies;
        this.indexGroup(group);
      }
      if (params.deltaSpec !== undefined && group.deltaSpec === undefined) {
        group.deltaSpec = params.deltaSpec;
      }
    }
    group.subscribers.set(params.connId + "\0" + params.subId, {
      connId: params.connId,
      subId: params.subId,
      ws: params.ws,
    });
    let connSubs = this.byConn.get(params.connId);
    if (!connSubs) this.byConn.set(params.connId, (connSubs = new Map()));
    connSubs.set(params.subId, key);
    return group;
  }

  updateDependencies(
    group: LiveQueryGroup,
    dependencies: ReadDependency[],
    deltaSpec?: LiveQueryDeltaSpec | null,
  ): void {
    group.dependencies = dependencies;
    if (deltaSpec !== undefined) {
      group.deltaSpec = deltaSpec ?? undefined;
    }
    this.indexGroup(group);
  }

  /** Alias for `updateDependencies` supporting optional `deltaSpec`. */
  updateGroupDependencies(
    group: LiveQueryGroup,
    dependencies: ReadDependency[],
    deltaSpec?: LiveQueryDeltaSpec | null,
  ): void {
    this.updateDependencies(group, dependencies, deltaSpec);
  }

  computeDelta(
    group: LiveQueryGroup,
    changes: readonly RowChange[],
    schema?: SchemaSnapshot | SchemaTableSpec,
  ): ComputeDeltaResult {
    return computeDelta(group, changes, schema);
  }

  /**
   * Broadcasts a compact `query_delta` frame to all subscribers in `group` (or an
   * auth-filtered `targets` subset), serializing the shared payload suffix ONCE in O(1)
   * and reusing the full encoded frame across subscribers sharing the same `subId`.
   */
  broadcastDelta(
    group: LiveQueryGroup,
    delta: LiveQueryDeltaResult,
    targets?: readonly LiveQuerySubscriber[],
  ): number {
    const list = targets ?? [...group.subscribers.values()];
    if (list.length === 0) return 0;

    group.version += 1;
    const sharedSuffix = serializeDeltaSuffix(group.version, delta);

    let cachedSubId: string | undefined;
    let cachedFrame: string | undefined;
    let delivered = 0;

    for (let i = 0; i < list.length; i++) {
      const target = list[i]!;
      let frame: string;
      if (target.subId === cachedSubId && cachedFrame !== undefined) {
        frame = cachedFrame;
      } else {
        frame = `{"type":"query_delta","subId":${JSON.stringify(target.subId)}${sharedSuffix}`;
        cachedSubId = target.subId;
        cachedFrame = frame;
      }
      try {
        target.ws.send(frame);
        delivered += 1;
      } catch {
        this.unsubscribe(target.connId, target.subId);
      }
    }

    return delivered;
  }

  unsubscribe(connId: string, subId: string): boolean {
    const connSubs = this.byConn.get(connId);
    if (!connSubs) return false;
    const key = connSubs.get(subId);
    if (!key) return false;
    connSubs.delete(subId);
    if (connSubs.size === 0) this.byConn.delete(connId);
    const group = this.groups.get(key);
    if (group) {
      group.subscribers.delete(connId + "\0" + subId);
      if (group.subscribers.size === 0) {
        this.unindexGroup(group);
        this.snapshots.delete(group);
        this.groups.delete(key);
      }
    }
    return true;
  }

  disconnect(connId: string): void {
    const connSubs = this.byConn.get(connId);
    if (!connSubs) return;
    for (const [subId, key] of connSubs) {
      const group = this.groups.get(key);
      if (group) {
        group.subscribers.delete(connId + "\0" + subId);
        if (group.subscribers.size === 0) {
          this.unindexGroup(group);
          this.snapshots.delete(group);
          this.groups.delete(key);
        }
      }
    }
    this.byConn.delete(connId);
  }

  getAllGroups(): LiveQueryGroup[] {
    return [...this.groups.values()];
  }

  matchChanges(changes?: readonly RowChange[]): LiveQueryGroup[] {
    if (this.groups.size === 0) return [];
    if (!changes || changes.length === 0) return [...this.groups.values()];

    const matchedKeys = new Set<string>();
    for (let i = 0; i < changes.length; i++) {
      const change = changes[i]!;
      const candidates = new Set<string>();
      const wide = this.tableWide.get(change.table);
      if (wide) {
        for (const k of wide) candidates.add(k);
      }
      const addRowEqKeys = (row: Record<string, unknown> | null | undefined) => {
        if (!row) return;
        for (const field in row) {
          const val = row[field];
          if (typeof val === "string" || typeof val === "number" || typeof val === "boolean") {
            const set = this.eqIndex.get(`${change.table}\0${field}\0${String(val)}`);
            if (set) {
              for (const k of set) candidates.add(k);
            }
            // Raw SQLite stores BOOLEAN columns as 0/1; also probe boolean eqIndex buckets.
            if (val === 0 || val === 1) {
              const boolSet = this.eqIndex.get(`${change.table}\0${field}\0${val === 1 ? "true" : "false"}`);
              if (boolSet) {
                for (const k of boolSet) candidates.add(k);
              }
            }
          }
        }
      };
      addRowEqKeys(change.before);
      addRowEqKeys(change.after);
      for (const key of candidates) {
        if (matchedKeys.has(key)) continue;
        const group = this.groups.get(key);
        if (!group) continue;
        let hit = !change.before && !change.after;
        if (!hit) {
          const cols = group.deltaSpec?.columns;
          const decodedBefore = normalizeChangeRow(change.before ?? null, change, cols);
          const decodedAfter = normalizeChangeRow(change.after ?? null, change, cols);
          if (!decodedBefore.ok || !decodedAfter.ok) {
            hit = true;
          } else {
            for (let d = 0; d < group.dependencies.length; d++) {
              const dep = group.dependencies[d]!;
              if (
                (decodedBefore.row && matchesReadDependency(dep, decodedBefore.row, change.table)) ||
                (decodedAfter.row && matchesReadDependency(dep, decodedAfter.row, change.table))
              ) {
                hit = true;
                break;
              }
            }
          }
        }
        if (hit) matchedKeys.add(key);
      }
    }

    const out: LiveQueryGroup[] = [];
    for (const key of matchedKeys) {
      const g = this.groups.get(key);
      if (g) out.push(g);
    }
    return out;
  }
}
