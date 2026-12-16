import { matchesReadDependency, type ReadDependency, type RowChange } from "./reactivity";
import type { LiveSocketHandle } from "./hub-core";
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
  if (changes.length === 0) {
    return { kind: "noop" };
  }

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

    const beforeRow = withRowId(change.before, change.id);
    const afterRow = withRowId(change.after, change.id);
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
          const cmp = comparePrimitiveSortValues(rawSort, beforeSort);
          // Demoted toward the tail of a bounded top-N window -> refetch to avoid missing #N+1
          if (cmp === null || (spec.order.dir === "desc" ? cmp < 0 : cmp > 0)) {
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

/**
 * Server-managed reactive query fanout registry.
 * Groups sockets sharing identical (release, path, canonicalArgs, principal) so
 * a matching commit evaluates each affected query ONCE and pushes a pre-serialized
 * JSON frame directly over WebSocket to every authorized subscriber in O(N).
 */
export class LiveQueryRegistry {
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
    this.groups.clear();
    this.eqIndex.clear();
    this.tableWide.clear();
    this.byConn.clear();
    this.hydrated = false;
  }

  static groupKey(release: string, path: string, serializedArgs: string, user: LiveUser | null): string {
    return `${release}\0${path}\0${serializedArgs}\0${user ? JSON.stringify(user) : ""}`;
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
    dependencies: ReadDependency[];
    deltaSpec?: LiveQueryDeltaSpec;
  }): LiveQueryGroup {
    // Replace any existing subscription with the same (connId, subId)
    this.unsubscribe(params.connId, params.subId);

    const key = LiveQueryRegistry.groupKey(params.release, params.path, params.serializedArgs, params.user);
    let group = this.groups.get(key);
    if (!group) {
      group = {
        key,
        release: params.release,
        path: params.path,
        args: params.args,
        user: params.user,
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

  computeDelta(group: LiveQueryGroup, changes: readonly RowChange[]): ComputeDeltaResult {
    return computeDelta(group, changes);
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
          for (let d = 0; d < group.dependencies.length; d++) {
            const dep = group.dependencies[d]!;
            if (
              (change.before && matchesReadDependency(dep, change.before, change.table)) ||
              (change.after && matchesReadDependency(dep, change.after, change.table))
            ) {
              hit = true;
              break;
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
