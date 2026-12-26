// Isomorphic, zero-dependency row-level reactivity engine for Andromedus Phase 3.
// Shared between the runtime/dev-server (predicate matching & delta generation)
// and browser/React clients (deterministic cache patching via applyRowDiffToCache).

import type {
  FilterExpression,
  FilterValueExpr,
  IndexRangeOp,
  PaginateResult,
} from "./functions.js";

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

export const SUBSCRIPTION_TOPIC_PREFIX = "__fn:sub:";
export const TABLE_TOPIC_PREFIX = "__fn:table:";
export const ROW_DIFF_EVENT = "row.diff";
export const DEFAULT_SUBSCRIPTION_TTL_MS = 5 * 60 * 1000;

// ---------------------------------------------------------------------------
// Canonical Read-Set, Write-Set & Row-Diff Types
// ---------------------------------------------------------------------------

export interface QueryOrder {
  field: string;
  direction: "asc" | "desc";
}

export interface RowChange {
  table: string;
  op: "insert" | "update" | "delete";
  id: string;
  before: Record<string, unknown> | null;
  after: Record<string, unknown> | null;
  commitSeq?: number;
  ts: number;
}

export type ReadDependency =
  | { kind: "point"; table: string; id: string }
  | {
      kind: "scan";
      table: string;
      indexName?: string;
      clauses?: readonly IndexRangeOp[];
      where?: Record<string, unknown>;
      filter?: FilterExpression;
      order?: QueryOrder;
      limit?: number;
      cursor?: string | null;
      resultShape: "single" | "list" | "paginated" | "count";
    }
  | { kind: "raw"; tables: string[] };

export type ReactivityMode =
  | "row_single"
  | "row_list"
  | "row_first"
  | "row_paginated"
  | "invalidate";

export interface QueryReactivitySpec {
  /** Event cursor captured while reading the query snapshot. */
  startSeq?: number;
  subscriptionId: string;
  subscriptionTopic: string; // `__fn:sub:<subscriptionId>`
  mode: ReactivityMode;
  table?: string;
  order?: QueryOrder;
  limit?: number;
  /** Number of rows currently in the initial result (used to detect limit-shrink edge case). */
  resultCount?: number;
  /** Whether pagination already reached the end (isDone). */
  isDone?: boolean;
  readSet: ReadDependency[];
  tables: string[];
}

export type RowDiffOp =
  | { op: "set"; id: string; row: Record<string, unknown> | null }
  | { op: "upsert"; id: string; row: Record<string, unknown> }
  | { op: "remove"; id: string };

export interface RowDiffPayload {
  table: string;
  mode: Exclude<ReactivityMode, "invalidate">;
  commitSeq: number;
  ops: RowDiffOp[];
}

export interface RegisterSubscriptionInput {
  /** Optional server-only owner of a local function subscription. */
  principal?: string;
  fnPath: string;
  argsKey: string;
  readSet: readonly ReadDependency[];
  mode: ReactivityMode;
  table?: string;
  order?: QueryOrder;
  limit?: number;
  resultCount?: number;
  isDone?: boolean;
  /** Optional known _id of the current row_first result for tighter in-place update detection. */
  firstRowId?: string | null;
  ttlMs?: number;
}

export interface ActiveSubscription extends QueryReactivitySpec {
  principal?: string;
  fnPath: string;
  argsKey: string;
  firstRowId?: string | null;
  registeredAt: number;
  lastSeenAt: number;
  ttlMs: number;
}

export interface ReactiveDeltaDispatch {
  topic: string;
  event: typeof ROW_DIFF_EVENT;
  payload: RowDiffPayload;
}

export interface ReactiveDispatchPlan {
  deltas: ReactiveDeltaDispatch[];
  invalidations: string[];
  matchedSubscriptionIds: string[];
  legacyTableTopics: string[];
}

export interface ReactivityEngineStats {
  activeSubscriptions: number;
  indexedTables: number;
  totalChangesProcessed: number;
  totalDeltasPushed: number;
  totalInvalidationsPushed: number;
  totalSkippedNonMatching: number;
}

export interface ReactivityEngineOptions {
  defaultTtlMs?: number;
  now?: () => number;
}

export type ApplyRowDiffResult =
  | { handled: true; next: unknown }
  | { handled: false };

// ---------------------------------------------------------------------------
// Deterministic Isomorphic Hashing & Topic Helpers (zero node:* imports)
// ---------------------------------------------------------------------------

const FNV64_OFFSET_BASIS = 0xcbf29ce484222325n;
const FNV64_PRIME = 0x100000001b3n;
const MASK_64 = 0xffffffffffffffffn;

/**
 * Pure-JS UTF-8 FNV-1a 64-bit hash with SplitMix64 avalanche finalization.
 * Produces a deterministic 16-hex-character digest across browsers, Node, Bun, and Workers.
 */
export function hashString64Hex(input: string): string {
  let hash = FNV64_OFFSET_BASIS;

  for (let i = 0; i < input.length; i++) {
    let codePoint = input.charCodeAt(i);
    // Decode UTF-16 surrogate pair when present so UTF-8 bytes match standard encoders
    if (codePoint >= 0xd800 && codePoint <= 0xdbff && i + 1 < input.length) {
      const low = input.charCodeAt(i + 1);
      if (low >= 0xdc00 && low <= 0xdfff) {
        codePoint = ((codePoint - 0xd800) << 10) + (low - 0xdc00) + 0x10000;
        i++;
      }
    }

    if (codePoint < 0x80) {
      hash ^= BigInt(codePoint);
      hash = (hash * FNV64_PRIME) & MASK_64;
    } else if (codePoint < 0x800) {
      hash ^= BigInt(0xc0 | (codePoint >> 6));
      hash = (hash * FNV64_PRIME) & MASK_64;
      hash ^= BigInt(0x80 | (codePoint & 0x3f));
      hash = (hash * FNV64_PRIME) & MASK_64;
    } else if (codePoint < 0x10000) {
      hash ^= BigInt(0xe0 | (codePoint >> 12));
      hash = (hash * FNV64_PRIME) & MASK_64;
      hash ^= BigInt(0x80 | ((codePoint >> 6) & 0x3f));
      hash = (hash * FNV64_PRIME) & MASK_64;
      hash ^= BigInt(0x80 | (codePoint & 0x3f));
      hash = (hash * FNV64_PRIME) & MASK_64;
    } else {
      hash ^= BigInt(0xf0 | (codePoint >> 18));
      hash = (hash * FNV64_PRIME) & MASK_64;
      hash ^= BigInt(0x80 | ((codePoint >> 12) & 0x3f));
      hash = (hash * FNV64_PRIME) & MASK_64;
      hash ^= BigInt(0x80 | ((codePoint >> 6) & 0x3f));
      hash = (hash * FNV64_PRIME) & MASK_64;
      hash ^= BigInt(0x80 | (codePoint & 0x3f));
      hash = (hash * FNV64_PRIME) & MASK_64;
    }
  }

  // SplitMix64 finalizer for strong bit dispersion across similar keys
  hash ^= hash >> 30n;
  hash = (hash * 0xbf58476d1ce4e5b9n) & MASK_64;
  hash ^= hash >> 27n;
  hash = (hash * 0x94d049bb133111ebn) & MASK_64;
  hash ^= hash >> 31n;

  return hash.toString(16).padStart(16, "0");
}

/**
 * Deterministic, URL/topic-safe subscription ID (`s_<16-hex>`).
 * Identical `(fnPath, argsKey)` pairs always map to the same subscription slot.
 */
export function computeSubscriptionId(fnPath: string, argsKey: string): string {
  return `s_${hashString64Hex(`${fnPath}\0${argsKey}`)}`;
}

/**
 * Returns the pub/sub topic for a subscription ID (`__fn:sub:<subscriptionId>`).
 */
export function subscriptionTopicForId(subscriptionId: string): string {
  return `${SUBSCRIPTION_TOPIC_PREFIX}${subscriptionId}`;
}

/**
 * Produces a deterministic canonical JSON string with sorted object keys.
 */
export function canonicalizeArgsKey(value: unknown): string {
  if (value === undefined) return "undefined";
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => (item === undefined ? "null" : canonicalizeArgsKey(item))).join(",")}]`;
  }
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record).sort();
  const entries: string[] = [];
  for (const key of keys) {
    const v = record[key];
    if (v === undefined) continue;
    entries.push(`${JSON.stringify(key)}:${canonicalizeArgsKey(v)}`);
  }
  return `{${entries.join(",")}}`;
}

// ---------------------------------------------------------------------------
// Pure Value Comparison & Field Path Helpers
// ---------------------------------------------------------------------------

function deepEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (typeof a === "number" && typeof b === "number" && Number.isNaN(a) && Number.isNaN(b)) {
    return true;
  }
  if (a === null || b === null || a === undefined || b === undefined) return false;
  if (typeof a !== typeof b) return false;
  if (typeof a !== "object") return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      if (!deepEqual(a[i], b[i])) return false;
    }
    return true;
  }
  const aRec = a as Record<string, unknown>;
  const bRec = b as Record<string, unknown>;
  const aKeys = Object.keys(aRec);
  const bKeys = Object.keys(bRec);
  if (aKeys.length !== bKeys.length) return false;
  for (const key of aKeys) {
    if (!Object.prototype.hasOwnProperty.call(bRec, key)) return false;
    if (!deepEqual(aRec[key], bRec[key])) return false;
  }
  return true;
}

/**
 * Compares two values with clean SQLite/JS ordering semantics:
 * null/undefined sort first, then numbers, booleans (false < true), strings, and fallback JSON.
 */
export function compareSqlValues(a: unknown, b: unknown): number {
  const aNil = a === null || a === undefined;
  const bNil = b === null || b === undefined;
  if (aNil && bNil) return 0;
  if (aNil) return -1;
  if (bNil) return 1;

  if (typeof a === "number" && typeof b === "number") {
    if (Number.isNaN(a) && Number.isNaN(b)) return 0;
    if (Number.isNaN(a)) return -1;
    if (Number.isNaN(b)) return 1;
    return a < b ? -1 : a > b ? 1 : 0;
  }

  if (typeof a === "boolean" && typeof b === "boolean") {
    return a === b ? 0 : a ? 1 : -1;
  }

  if (typeof a === "string" && typeof b === "string") {
    return a < b ? -1 : a > b ? 1 : 0;
  }

  const aStr = typeof a === "string" ? a : (JSON.stringify(a) ?? String(a));
  const bStr = typeof b === "string" ? b : (JSON.stringify(b) ?? String(b));
  return aStr < bStr ? -1 : aStr > bStr ? 1 : 0;
}

/**
 * Reads a field from a row, supporting both direct keys and dotted nested paths (e.g. "author.id").
 */
export function getFieldPath(row: Record<string, unknown>, path: string): unknown {
  if (!path.includes(".") || Object.prototype.hasOwnProperty.call(row, path)) {
    return row[path];
  }
  const parts = path.split(".");
  let current: unknown = row;
  for (const part of parts) {
    if (current === null || current === undefined || typeof current !== "object") {
      return undefined;
    }
    current = (current as Record<string, unknown>)[part];
  }
  return current;
}

function evalFilterValue(row: Record<string, unknown>, expr: FilterValueExpr): unknown {
  if (expr.type === "field") {
    return getFieldPath(row, expr.path);
  }
  return expr.value;
}

function matchesComparison(
  op: "gt" | "gte" | "lt" | "lte",
  left: unknown,
  right: unknown,
): boolean {
  if (left === null || left === undefined || right === null || right === undefined) {
    return false;
  }
  if (
    (typeof left === "number" && Number.isNaN(left)) ||
    (typeof right === "number" && Number.isNaN(right))
  ) {
    return false;
  }
  const cmp = compareSqlValues(left, right);
  switch (op) {
    case "gt":
      return cmp > 0;
    case "gte":
      return cmp >= 0;
    case "lt":
      return cmp < 0;
    case "lte":
      return cmp <= 0;
  }
}

// ---------------------------------------------------------------------------
// Pure Predicate Matcher
// ---------------------------------------------------------------------------

/**
 * Evaluates a recursive `FilterExpression` AST against a row document.
 */
export function evaluateFilterExpression(
  expr: FilterExpression,
  row: Record<string, unknown>,
): boolean {
  switch (expr.type) {
    case "eq":
      return deepEqual(evalFilterValue(row, expr.left), evalFilterValue(row, expr.right));
    case "neq":
      return !deepEqual(evalFilterValue(row, expr.left), evalFilterValue(row, expr.right));
    case "gt":
      return matchesComparison(
        "gt",
        evalFilterValue(row, expr.left),
        evalFilterValue(row, expr.right),
      );
    case "gte":
      return matchesComparison(
        "gte",
        evalFilterValue(row, expr.left),
        evalFilterValue(row, expr.right),
      );
    case "lt":
      return matchesComparison(
        "lt",
        evalFilterValue(row, expr.left),
        evalFilterValue(row, expr.right),
      );
    case "lte":
      return matchesComparison(
        "lte",
        evalFilterValue(row, expr.left),
        evalFilterValue(row, expr.right),
      );
    case "in": {
      const lhs = evalFilterValue(row, expr.left);
      return expr.values.some((v) => deepEqual(lhs, v));
    }
    case "contains": {
      const lhs = evalFilterValue(row, expr.left);
      if (typeof lhs === "string") return lhs.includes(expr.value);
      if (Array.isArray(lhs)) return lhs.some((v) => deepEqual(v, expr.value));
      return false;
    }
    case "startsWith": {
      const lhs = evalFilterValue(row, expr.left);
      return typeof lhs === "string" && lhs.startsWith(expr.value);
    }
    case "isNull": {
      const val = evalFilterValue(row, expr.expr);
      return val === null || val === undefined;
    }
    case "isNotNull": {
      const val = evalFilterValue(row, expr.expr);
      return val !== null && val !== undefined;
    }
    case "and":
      return expr.clauses.every((c) => evaluateFilterExpression(c, row));
    case "or":
      return expr.clauses.some((c) => evaluateFilterExpression(c, row));
    case "not":
      return !evaluateFilterExpression(expr.expr, row);
  }
}

/**
 * Returns true if `dep` references `table`.
 */
export function dependencyTouchesTable(dep: ReadDependency, table: string): boolean {
  switch (dep.kind) {
    case "point":
      return dep.table === table;
    case "scan":
      return dep.table === table;
    case "raw":
      return dep.tables.includes(table);
  }
}

/**
 * Extracts a deduplicated, deterministically sorted list of table names from a read set.
 */
export function extractTablesFromReadSet(readSet: readonly ReadDependency[]): string[] {
  const tables = new Set<string>();
  for (const dep of readSet) {
    if (dep.kind === "raw") {
      for (const t of dep.tables) {
        if (t) tables.add(t);
      }
    } else if (dep.table) {
      tables.add(dep.table);
    }
  }
  return Array.from(tables).sort();
}

/**
 * Evaluates whether a single row satisfies a `ReadDependency`.
 * Pass `rowTable` when matching rows across heterogeneous tables to enforce table scoping.
 */
export function matchesReadDependency(
  dep: ReadDependency,
  row: Record<string, unknown>,
  rowTable?: string,
): boolean {
  if (dep.kind === "point") {
    if (rowTable !== undefined && rowTable !== dep.table) return false;
    return row._id === dep.id;
  }

  if (dep.kind === "raw") {
    if (rowTable !== undefined) {
      return dep.tables.includes(rowTable);
    }
    // Conservative safe fallback when table is not specified
    return dep.tables.length > 0;
  }

  // dep.kind === "scan"
  if (rowTable !== undefined && rowTable !== dep.table) return false;

  if (dep.clauses) {
    for (const clause of dep.clauses) {
      const val = getFieldPath(row, clause.field);
      if (clause.op === "eq") {
        if (!deepEqual(val, clause.value)) return false;
      } else if (!matchesComparison(clause.op, val, clause.value)) {
        return false;
      }
    }
  }

  if (dep.where) {
    for (const [key, expected] of Object.entries(dep.where)) {
      const actual = getFieldPath(row, key);
      if (!deepEqual(actual, expected)) return false;
    }
  }

  if (dep.filter) {
    if (!evaluateFilterExpression(dep.filter, row)) return false;
  }

  return true;
}

// ---------------------------------------------------------------------------
// Subscription Registry & Delta Computer (ReactivityEngine)
// ---------------------------------------------------------------------------

interface EvaluatedRowChange {
  change: RowChange;
  beforeMatched: boolean;
  afterMatched: boolean;
}

interface CoalescedRowTransition {
  id: string;
  table: string;
  initialBeforeMatched: boolean;
  finalAfterMatched: boolean;
  finalAfter: Record<string, unknown> | null;
}

function hasNonFirstPageCursor(readSet: readonly ReadDependency[]): boolean {
  for (const dep of readSet) {
    if (dep.kind === "scan" && dep.cursor !== undefined && dep.cursor !== null && dep.cursor !== "") {
      return true;
    }
  }
  return false;
}

function toSpec(sub: ActiveSubscription): QueryReactivitySpec {
  const spec: QueryReactivitySpec = {
    subscriptionId: sub.subscriptionId,
    subscriptionTopic: sub.subscriptionTopic,
    mode: sub.mode,
    readSet: [...sub.readSet],
    tables: [...sub.tables],
  };
  if (sub.table !== undefined) spec.table = sub.table;
  if (sub.order !== undefined) spec.order = { ...sub.order };
  if (sub.limit !== undefined) spec.limit = sub.limit;
  if (sub.resultCount !== undefined) spec.resultCount = sub.resultCount;
  if (sub.isDone !== undefined) spec.isDone = sub.isDone;
  return spec;
}

function coalesceTransitions(
  matchedChanges: readonly EvaluatedRowChange[],
): CoalescedRowTransition[] {
  const map = new Map<string, CoalescedRowTransition>();
  const order: string[] = [];

  for (const item of matchedChanges) {
    const key = `${item.change.table}\0${item.change.id}`;
    const existing = map.get(key);
    if (!existing) {
      map.set(key, {
        id: item.change.id,
        table: item.change.table,
        initialBeforeMatched: item.beforeMatched,
        finalAfterMatched: item.afterMatched,
        finalAfter: item.change.after,
      });
      order.push(key);
    } else {
      existing.finalAfterMatched = item.afterMatched;
      existing.finalAfter = item.change.after;
    }
  }

  const result: CoalescedRowTransition[] = [];
  for (const key of order) {
    const entry = map.get(key);
    if (entry) result.push(entry);
  }
  return result;
}

export class ReactivityEngine {
  private readonly subscriptions = new Map<string, ActiveSubscription>();
  private nextExpiry = Infinity;
  private readonly byEquality = new Map<string, Map<string, Map<unknown, Set<string>>>>();
  private readonly broad = new Map<string, Set<string>>();
  private readonly tableIndex = new Map<string, Set<string>>();
  private readonly defaultTtlMs: number;
  private readonly nowFn: () => number;

  private nextCommitSeq = 1;
  private totalChangesProcessed = 0;
  private totalDeltasPushed = 0;
  private totalInvalidationsPushed = 0;
  private totalSkippedNonMatching = 0;

  constructor(options?: ReactivityEngineOptions) {
    this.defaultTtlMs = options?.defaultTtlMs ?? DEFAULT_SUBSCRIPTION_TTL_MS;
    this.nowFn = options?.now ?? (() => Date.now());
  }

  /**
   * Registers or refreshes an active query subscription.
   * Identical `(fnPath, argsKey)` pairs share one deterministic subscription slot and topic.
   */
  register(input: RegisterSubscriptionInput): QueryReactivitySpec {
    const now = this.nowFn();
    const subscriptionId = computeSubscriptionId(input.fnPath, input.argsKey);
    const subscriptionTopic = subscriptionTopicForId(subscriptionId);
    const readSet = [...input.readSet];

    const tableSet = new Set<string>(extractTablesFromReadSet(readSet));
    if (input.table) {
      tableSet.add(input.table);
    }
    const tables = Array.from(tableSet).sort();
    const resolvedTable = input.table ?? (tables.length === 1 ? tables[0] : undefined);

    const existing = this.subscriptions.get(subscriptionId);
    if (existing) {
      this.removeFromTableIndex(subscriptionId, existing.tables);
    }

    const active: ActiveSubscription = {
      subscriptionId,
      subscriptionTopic,
      fnPath: input.fnPath,
      principal: input.principal,
      argsKey: input.argsKey,
      mode: input.mode,
      table: resolvedTable,
      order: input.order ? { ...input.order } : undefined,
      limit: input.limit,
      resultCount: input.resultCount,
      isDone: input.isDone,
      firstRowId: input.firstRowId,
      readSet,
      tables,
      registeredAt: existing ? existing.registeredAt : now,
      lastSeenAt: now,
      ttlMs: input.ttlMs ?? existing?.ttlMs ?? this.defaultTtlMs,
    };

    this.nextExpiry = Math.min(this.nextExpiry, now + active.ttlMs);
    this.subscriptions.set(subscriptionId, active);
    this.addToTableIndex(subscriptionId, tables);

    return toSpec(active);
  }

  /**
   * Refreshes the liveness timestamp of an existing subscription.
   */
  touch(subscriptionId: string): void {
    const sub = this.subscriptions.get(subscriptionId);
    if (!sub) return;
    sub.lastSeenAt = this.nowFn();
  }

  /**
   * Removes a subscription and cleans up its inverted table index entries.
   */
  unregister(subscriptionId: string): boolean {
    const sub = this.subscriptions.get(subscriptionId);
    if (!sub) return false;
    this.removeFromTableIndex(subscriptionId, sub.tables);
    this.subscriptions.delete(subscriptionId);
    return true;
  }

  /**
   * Prunes subscriptions whose TTL has elapsed as of `now` (defaults to engine clock).
   */
  pruneExpired(now?: number): number {
    const current = now ?? this.nowFn();
    if (current < this.nextExpiry) return 0;
    this.nextExpiry = Infinity;
    const expiredIds: string[] = [];
    for (const [id, sub] of this.subscriptions) {
      if (current - sub.lastSeenAt >= sub.ttlMs) {
        expiredIds.push(id);
      } else {
        this.nextExpiry = Math.min(this.nextExpiry, sub.lastSeenAt + sub.ttlMs);
      }
    }
    for (const id of expiredIds) {
      this.unregister(id);
    }
    return expiredIds.length;
  }

  /**
   * Matches a committed batch of row changes against active subscriptions and computes
   * targeted `row.diff` deltas and fallback invalidation topics.
   */
  matchChanges(changes: readonly RowChange[], commitSeq?: number): ReactiveDispatchPlan {
    if (changes.length === 0) {
      return {
        deltas: [],
        invalidations: [],
        matchedSubscriptionIds: [],
        legacyTableTopics: [],
      };
    }

    this.totalChangesProcessed += changes.length;

    let seq: number;
    if (commitSeq !== undefined) {
      seq = commitSeq;
      if (seq >= this.nextCommitSeq) {
        this.nextCommitSeq = seq + 1;
      }
    } else {
      let maxFromChanges: number | undefined;
      for (const change of changes) {
        if (change.commitSeq !== undefined) {
          if (maxFromChanges === undefined || change.commitSeq > maxFromChanges) {
            maxFromChanges = change.commitSeq;
          }
        }
      }
      if (maxFromChanges !== undefined) {
        seq = maxFromChanges;
        if (seq >= this.nextCommitSeq) {
          this.nextCommitSeq = seq + 1;
        }
      } else {
        seq = this.nextCommitSeq++;
      }
    }

    const changesByTable = new Map<string, RowChange[]>();
    for (const change of changes) {
      let bucket = changesByTable.get(change.table);
      if (!bucket) {
        bucket = [];
        changesByTable.set(change.table, bucket);
      }
      bucket.push(change);
    }

    const touchedTables = Array.from(changesByTable.keys()).sort();
    const legacyTableTopics = touchedTables.map((t) => `${TABLE_TOPIC_PREFIX}${t}`);

    // Each dependency is an alternative. Include both sides of moves between buckets.
    const candidateIds = new Set<string>();
    for (const table of touchedTables) {
      for (const id of this.broad.get(table) ?? []) candidateIds.add(id);
      for (const [field, values] of this.byEquality.get(table) ?? []) {
        for (const change of changesByTable.get(table)!) {
          for (const row of [change.before, change.after]) {
            if (!row) continue;
            for (const id of values.get(getFieldPath(row, field)) ?? []) candidateIds.add(id);
          }
        }
      }
    }
    if (touchedTables.length === 1) {
      this.totalSkippedNonMatching += (this.tableIndex.get(touchedTables[0]!)?.size ?? 0) - candidateIds.size;
    }

    const deltas: ReactiveDeltaDispatch[] = [];
    const invalidations: string[] = [];
    const matchedSubscriptionIds: string[] = [];

    for (const subId of candidateIds) {
      const sub = this.subscriptions.get(subId);
      if (!sub) continue;

      const relevantChanges = this.collectRelevantChanges(sub, changes, changesByTable);
      if (relevantChanges.length === 0) continue;

      const matchedChanges: EvaluatedRowChange[] = [];
      for (const change of relevantChanges) {
        let beforeMatched = false;
        let afterMatched = false;
        for (const dep of sub.readSet) {
          if (!dependencyTouchesTable(dep, change.table)) continue;
          if (!beforeMatched && change.before !== null) {
            if (matchesReadDependency(dep, change.before, change.table)) {
              beforeMatched = true;
            }
          }
          if (!afterMatched && change.after !== null) {
            if (matchesReadDependency(dep, change.after, change.table)) {
              afterMatched = true;
            }
          }
          if (beforeMatched && afterMatched) break;
        }
        if (beforeMatched || afterMatched) {
          matchedChanges.push({ change, beforeMatched, afterMatched });
        }
      }

      if (matchedChanges.length === 0) {
        this.totalSkippedNonMatching += 1;
        continue;
      }

      // Mode: invalidate
      if (sub.mode === "invalidate") {
        matchedSubscriptionIds.push(sub.subscriptionId);
        invalidations.push(sub.subscriptionTopic);
        this.totalInvalidationsPushed += 1;
        continue;
      }

      // Mode: row_single (e.g. ctx.db.get(table, id))
      if (sub.mode === "row_single") {
        matchedSubscriptionIds.push(sub.subscriptionId);
        const transitions = coalesceTransitions(matchedChanges);
        if (transitions.length !== 1) {
          // Unexpected multi-row match for a single-doc subscription: safely invalidate
          invalidations.push(sub.subscriptionTopic);
          this.totalInvalidationsPushed += 1;
          continue;
        }
        const only = transitions[0]!;
        const op: RowDiffOp =
          only.finalAfterMatched && only.finalAfter !== null
            ? { op: "set", id: only.id, row: only.finalAfter }
            : { op: "set", id: only.id, row: null };
        sub.resultCount = op.row !== null ? 1 : 0;
        deltas.push({
          topic: sub.subscriptionTopic,
          event: ROW_DIFF_EVENT,
          payload: {
            table: sub.table ?? only.table,
            mode: "row_single",
            commitSeq: seq,
            ops: [op],
          },
        });
        this.totalDeltasPushed += 1;
        continue;
      }

      // Mode: row_first
      if (sub.mode === "row_first") {
        matchedSubscriptionIds.push(sub.subscriptionId);
        const firstDelta = this.computeRowFirstDelta(sub, matchedChanges, seq);
        if (firstDelta) {
          deltas.push(firstDelta);
          this.totalDeltasPushed += 1;
        } else {
          invalidations.push(sub.subscriptionTopic);
          this.totalInvalidationsPushed += 1;
        }
        continue;
      }

      // Mode: row_list or row_paginated
      // Non-first-page cursor safety rule: page 2+ cursor boundaries must stay consistent
      if (hasNonFirstPageCursor(sub.readSet)) {
        matchedSubscriptionIds.push(sub.subscriptionId);
        invalidations.push(sub.subscriptionTopic);
        this.totalInvalidationsPushed += 1;
        continue;
      }

      const transitions = coalesceTransitions(matchedChanges);
      const ops: RowDiffOp[] = [];
      let addedCount = 0;
      let removedCount = 0;
      let hasRemove = false;
      let firstTable: string | undefined;

      for (const tr of transitions) {
        if (tr.finalAfterMatched && tr.finalAfter !== null) {
          ops.push({ op: "upsert", id: tr.id, row: tr.finalAfter });
          if (!tr.initialBeforeMatched) addedCount += 1;
          if (!firstTable) firstTable = tr.table;
        } else if (tr.initialBeforeMatched && !tr.finalAfterMatched) {
          ops.push({ op: "remove", id: tr.id });
          removedCount += 1;
          hasRemove = true;
          if (!firstTable) firstTable = tr.table;
        }
      }

      if (ops.length === 0) {
        // e.g. row was inserted and deleted within the same transaction before commit
        this.totalSkippedNonMatching += 1;
        continue;
      }

      matchedSubscriptionIds.push(sub.subscriptionId);

      // Limit-shrink safety rule: if deleting from a full limited window (where more rows
      // may exist beyond the limit), fall back to invalidation so row #(N+1) slides in.
      if (
        sub.limit !== undefined &&
        !sub.isDone &&
        hasRemove &&
        (sub.resultCount ?? 0) >= sub.limit
      ) {
        invalidations.push(sub.subscriptionTopic);
        this.totalInvalidationsPushed += 1;
        continue;
      }

      // Update resultCount heuristically for subsequent batches
      if (sub.resultCount !== undefined) {
        let nextCount = Math.max(0, sub.resultCount + addedCount - removedCount);
        if (sub.limit !== undefined && nextCount > sub.limit) {
          nextCount = sub.limit;
        }
        sub.resultCount = nextCount;
      }

      deltas.push({
        topic: sub.subscriptionTopic,
        event: ROW_DIFF_EVENT,
        payload: {
          table: sub.table ?? firstTable ?? "",
          mode: sub.mode,
          commitSeq: seq,
          ops,
        },
      });
      this.totalDeltasPushed += 1;
    }

    return {
      deltas,
      invalidations,
      matchedSubscriptionIds,
      legacyTableTopics,
    };
  }

  getSubscription(subscriptionId: string): ActiveSubscription | undefined {
    return this.subscriptions.get(subscriptionId);
  }

  getSubscriptionsForTable(table: string): ActiveSubscription[] {
    const ids = this.tableIndex.get(table);
    if (!ids) return [];
    const subs: ActiveSubscription[] = [];
    for (const id of ids) {
      const sub = this.subscriptions.get(id);
      if (sub) subs.push(sub);
    }
    return subs;
  }

  getStats(): ReactivityEngineStats {
    return {
      activeSubscriptions: this.subscriptions.size,
      indexedTables: this.tableIndex.size,
      totalChangesProcessed: this.totalChangesProcessed,
      totalDeltasPushed: this.totalDeltasPushed,
      totalInvalidationsPushed: this.totalInvalidationsPushed,
      totalSkippedNonMatching: this.totalSkippedNonMatching,
    };
  }

  clear(): void {
    this.subscriptions.clear();
    this.tableIndex.clear();
    this.broad.clear();
    this.byEquality.clear();
    this.nextExpiry = Infinity;
  }

  // One necessary primitive equality per dependency suffices. Full predicates
  // still run on the shortlist, including filters, ranges and structured values.
  private indexDependencies(id: string, add: boolean) {
    for (const dep of this.subscriptions.get(id)!.readSet) {
      const clause = dep.kind === "scan" ? dep.clauses?.find(c => c.op === "eq") : undefined;
      const pair = dep.kind === "point" ? [ "_id", dep.id ] as const
        : clause ? [clause.field, clause.value] as const
        : dep.kind === "scan" && dep.where ? Object.entries(dep.where)[0] : undefined;
      if (dep.kind === "raw" || !pair || (pair[1] !== null && typeof pair[1] === "object")) {
        for (const table of dep.kind === "raw" ? dep.tables : [dep.table]) {
          const ids = this.broad.get(table) ?? new Set<string>();
          if (add) this.broad.set(table, ids.add(id));
          else if (ids.delete(id) && !ids.size) this.broad.delete(table);
        }
        continue;
      }
      const [field, value] = pair;
      const fields = this.byEquality.get(dep.table) ?? new Map<string, Map<unknown, Set<string>>>();
      const values = fields.get(field) ?? new Map<unknown, Set<string>>();
      const ids = values.get(value) ?? new Set<string>();
      if (add) {
        this.byEquality.set(dep.table, fields.set(field, values.set(value, ids.add(id))));
      } else {
        ids.delete(id);
        if (!ids.size) values.delete(value);
        if (!values.size) fields.delete(field);
        if (!fields.size) this.byEquality.delete(dep.table);
      }
    }
  }

  private addToTableIndex(subscriptionId: string, tables: readonly string[]): void {
    this.indexDependencies(subscriptionId, true);
    for (const table of tables) {
      let set = this.tableIndex.get(table);
      if (!set) {
        set = new Set<string>();
        this.tableIndex.set(table, set);
      }
      set.add(subscriptionId);
    }
  }

  private removeFromTableIndex(subscriptionId: string, tables: readonly string[]): void {
    this.indexDependencies(subscriptionId, false);
    for (const table of tables) {
      const set = this.tableIndex.get(table);
      if (!set) continue;
      set.delete(subscriptionId);
      if (set.size === 0) {
        this.tableIndex.delete(table);
      }
    }
  }

  private collectRelevantChanges(
    sub: ActiveSubscription,
    allChanges: readonly RowChange[],
    changesByTable: ReadonlyMap<string, RowChange[]>,
  ): readonly RowChange[] {
    if (sub.tables.length === 1) {
      return changesByTable.get(sub.tables[0]!) ?? [];
    }
    const tableSet = new Set(sub.tables);
    return allChanges.filter((c) => tableSet.has(c.table));
  }

  private computeRowFirstDelta(
    sub: ActiveSubscription,
    matchedChanges: readonly EvaluatedRowChange[],
    seq: number,
  ): ReactiveDeltaDispatch | null {
    // Any removal from predicate could expose a different row as first()
    for (const m of matchedChanges) {
      if (m.beforeMatched && !m.afterMatched) {
        return null;
      }
    }

    // Multiple matched rows in one batch: fall back to invalidate for 100% correctness
    if (matchedChanges.length !== 1) {
      return null;
    }

    const only = matchedChanges[0]!;
    const { change, beforeMatched, afterMatched } = only;

    // Single insert into a previously empty result -> guaranteed to be the new first() row
    if (!beforeMatched && afterMatched && change.after !== null) {
      if (sub.resultCount === 0) {
        sub.resultCount = 1;
        sub.firstRowId = change.id;
        return {
          topic: sub.subscriptionTopic,
          event: ROW_DIFF_EVENT,
          payload: {
            table: sub.table ?? change.table,
            mode: "row_first",
            commitSeq: seq,
            ops: [{ op: "set", id: change.id, row: change.after }],
          },
        };
      }
      return null;
    }

    // Single in-place update of a matching row
    if (beforeMatched && afterMatched && change.before !== null && change.after !== null) {
      // If we know the current firstRowId and a different row updated, fall back safely
      if (sub.firstRowId !== undefined && sub.firstRowId !== null && sub.firstRowId !== change.id) {
        return null;
      }

      // Check if any ordering field changed
      const sortField = sub.order?.field ?? "_creationTime";
      if (!deepEqual(getFieldPath(change.before, sortField), getFieldPath(change.after, sortField))) {
        return null;
      }
      if (
        sub.order !== undefined &&
        !deepEqual(change.before._creationTime, change.after._creationTime)
      ) {
        return null;
      }

      return {
        topic: sub.subscriptionTopic,
        event: ROW_DIFF_EVENT,
        payload: {
          table: sub.table ?? change.table,
          mode: "row_first",
          commitSeq: seq,
          ops: [{ op: "set", id: change.id, row: change.after }],
        },
      };
    }

    return null;
  }
}

// ---------------------------------------------------------------------------
// Client-Side Cache Patcher
// ---------------------------------------------------------------------------

function isRecordWithId(value: unknown): value is Record<string, unknown> & { _id: string } {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    typeof (value as Record<string, unknown>)._id === "string"
  );
}

function isPaginatedResultLike(
  value: unknown,
): value is PaginateResult<Record<string, unknown>> & Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const obj = value as Record<string, unknown>;
  return (
    Array.isArray(obj.items) &&
    (obj.nextCursor === null || typeof obj.nextCursor === "string") &&
    typeof obj.isDone === "boolean"
  );
}

/**
 * Type guard verifying a wire payload conforms to `RowDiffPayload`.
 */
export function isRowDiffPayload(value: unknown): value is RowDiffPayload {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const obj = value as Record<string, unknown>;
  if (typeof obj.table !== "string") return false;
  if (
    obj.mode !== "row_single" &&
    obj.mode !== "row_list" &&
    obj.mode !== "row_first" &&
    obj.mode !== "row_paginated"
  ) {
    return false;
  }
  if (typeof obj.commitSeq !== "number") return false;
  if (!Array.isArray(obj.ops)) return false;
  for (const op of obj.ops) {
    if (typeof op !== "object" || op === null) return false;
    const rec = op as Record<string, unknown>;
    if (typeof rec.id !== "string") return false;
    if (rec.op === "remove") continue;
    if (rec.op === "upsert" && typeof rec.row === "object" && rec.row !== null) continue;
    if (rec.op === "set" && (rec.row === null || typeof rec.row === "object")) continue;
    return false;
  }
  return true;
}

function compareRowsByOrder(
  a: Record<string, unknown>,
  b: Record<string, unknown>,
  order?: QueryOrder,
): number {
  const orderField = order?.field ?? "_creationTime";
  const mult = order?.direction === "desc" ? -1 : 1;
  const primary = compareSqlValues(getFieldPath(a, orderField), getFieldPath(b, orderField));
  if (primary !== 0) return primary * mult;
  if (orderField !== "_id") {
    const tie = compareSqlValues(a._id, b._id);
    if (tie !== 0) return tie;
  }
  return 0;
}

function patchRowArray(
  previousItems: readonly unknown[],
  ops: readonly RowDiffOp[],
  order?: QueryOrder,
  limit?: number,
): { handled: true; next: Record<string, unknown>[] } | { handled: false } {
  // Keep the sorted, unchanged subsequence and insert just the changed rows.
  // Large patches and noncanonical caches still use the full sort below.
  if (ops.length <= 8 && previousItems.length > 16) {
    const updates = new Map(ops.map(op => [op.id, op.op === "remove" ? null : op.row]));
    const next: Record<string, unknown>[] = [];
    const seen = new Set<string>();
    let sorted = true;
    for (const item of previousItems) {
      if (!isRecordWithId(item)) return { handled: false };
      if (updates.has(item._id)) continue;
      if (seen.has(item._id) || (next.length && compareRowsByOrder(next[next.length - 1]!, item, order) > 0)) {
        sorted = false;
        break;
      }
      seen.add(item._id);
      next.push(item);
    }
    if (sorted) {
      for (const row of updates.values()) {
        if (!row) continue;
        let lo = 0, hi = next.length;
        while (lo < hi) {
          const mid = (lo + hi) >>> 1;
          if (compareRowsByOrder(next[mid]!, row, order) <= 0) lo = mid + 1;
          else hi = mid;
        }
        next.splice(lo, 0, row);
      }
      if (limit !== undefined && limit >= 0 && next.length > limit) next.length = limit;
      return { handled: true, next };
    }
  }
  const byId = new Map<string, Record<string, unknown>>();
  for (const item of previousItems) {
    if (!isRecordWithId(item)) {
      return { handled: false };
    }
    byId.set(item._id, item);
  }

  for (const op of ops) {
    if (op.op === "remove") {
      byId.delete(op.id);
    } else if (op.op === "upsert") {
      byId.set(op.id, op.row);
    } else if (op.op === "set") {
      if (op.row === null) {
        byId.delete(op.id);
      } else {
        byId.set(op.id, op.row);
      }
    }
  }

  let next = Array.from(byId.values()).sort((a, b) => compareRowsByOrder(a, b, order));

  if (limit !== undefined && limit >= 0 && next.length > limit) {
    next = next.slice(0, limit);
  }

  return { handled: true, next };
}

/**
 * Pure client-side cache patcher for `useLiveQuery`.
 * Applies a `RowDiffPayload` directly to cached query data without a round-trip refetch.
 * Returns `{ handled: false }` whenever the cache shape is incompatible so the caller
 * can safely fall back to refetching.
 */
export function applyRowDiffToCache(
  previous: unknown,
  payload: RowDiffPayload,
  spec?: Pick<QueryReactivitySpec, "mode" | "order" | "limit" | "table">,
): ApplyRowDiffResult {
  if (!isRowDiffPayload(payload)) {
    return { handled: false };
  }

  if (spec?.table && payload.table && spec.table !== payload.table) {
    return { handled: false };
  }

  if (spec?.mode && spec.mode !== "invalidate" && spec.mode !== payload.mode) {
    return { handled: false };
  }

  if (payload.ops.length === 0) {
    return { handled: true, next: previous };
  }

  if (payload.mode === "row_single" || payload.mode === "row_first") {
    let next: unknown = previous;
    let applied = false;
    for (const op of payload.ops) {
      if (op.op === "set") {
        next = op.row;
        applied = true;
      } else if (op.op === "upsert") {
        next = op.row;
        applied = true;
      } else if (op.op === "remove") {
        next = null;
        applied = true;
      }
    }
    return applied ? { handled: true, next } : { handled: false };
  }

  if (payload.mode === "row_list") {
    if (!Array.isArray(previous)) {
      return { handled: false };
    }
    return patchRowArray(previous, payload.ops, spec?.order, spec?.limit);
  }

  if (payload.mode === "row_paginated") {
    if (!isPaginatedResultLike(previous)) {
      return { handled: false };
    }
    const patched = patchRowArray(previous.items, payload.ops, spec?.order, spec?.limit);
    if (!patched.handled) {
      return { handled: false };
    }
    return {
      handled: true,
      next: {
        ...previous,
        items: patched.next,
      },
    };
  }

  return { handled: false };
}

// ---------------------------------------------------------------------------
// Phase 4: Multi-Page Reactive Cursor Pagination Patcher
// ---------------------------------------------------------------------------

export interface PaginatedPage<T = Record<string, unknown>> {
  items: T[];
  nextCursor: string | null;
  isDone: boolean;
}

/**
 * Flattens multi-page cursor pagination results into a single array,
 * deduplicating items across page boundaries by `_id` while preserving order.
 */
export function flattenPaginatedPages<T extends { _id?: string }>(
  pages: readonly PaginatedPage<T>[],
): T[] {
  const result: T[] = [];
  const seen = new Set<string>();
  for (const page of pages) {
    if (!page || !Array.isArray(page.items)) continue;
    for (const item of page.items) {
      const id = item && typeof item === "object" ? item._id : undefined;
      if (typeof id === "string") {
        if (seen.has(id)) continue;
        seen.add(id);
      }
      result.push(item);
    }
  }
  return result;
}

function findItemInPages<T extends Record<string, unknown>>(
  pages: readonly PaginatedPage<T>[],
  id: string,
): { pageIndex: number; itemIndex: number; item: T } | null {
  for (let p = 0; p < pages.length; p++) {
    const items = pages[p]!.items;
    for (let i = 0; i < items.length; i++) {
      const item = items[i]!;
      if (item._id === id) {
        return { pageIndex: p, itemIndex: i, item };
      }
    }
  }
  return null;
}

function removeItemFromPages<T extends Record<string, unknown>>(
  pages: PaginatedPage<T>[],
  id: string,
): void {
  for (const page of pages) {
    if (page.items.some((item) => item._id === id)) {
      page.items = page.items.filter((item) => item._id !== id);
    }
  }
}

function findLastLoadedItem<T extends Record<string, unknown>>(
  pages: readonly PaginatedPage<T>[],
): T | null {
  for (let p = pages.length - 1; p >= 0; p--) {
    const items = pages[p]!.items;
    if (items.length > 0) {
      return items[items.length - 1]!;
    }
  }
  return null;
}

function findTargetPageIndex<T extends Record<string, unknown>>(
  pages: readonly PaginatedPage<T>[],
  row: T,
  order?: QueryOrder,
): number {
  for (let p = 0; p < pages.length; p++) {
    const items = pages[p]!.items;
    if (items.length === 0) continue;
    const pageTail = items[items.length - 1]!;
    if (compareRowsByOrder(row, pageTail, order) <= 0) {
      return p;
    }
  }
  return pages.length - 1;
}

function insertSortedIntoPage<T extends Record<string, unknown>>(
  page: PaginatedPage<T>,
  row: T,
  order?: QueryOrder,
): void {
  const rowId = typeof row._id === "string" ? row._id : undefined;
  const items =
    rowId !== undefined ? page.items.filter((item) => item._id !== rowId) : [...page.items];

  let insertAt = items.length;
  for (let i = 0; i < items.length; i++) {
    if (compareRowsByOrder(row, items[i]!, order) <= 0) {
      insertAt = i;
      break;
    }
  }
  items.splice(insertAt, 0, row);
  page.items = items;
}

/**
 * Pure multi-page reactive cursor pagination cache patcher for `useLivePaginatedQuery`.
 *
 * - Updates to items already in any loaded page update in-place (or re-sort cleanly across pages
 *   if the sort key changed) without creating duplicates.
 * - Deletes remove items cleanly from whichever page held them with zero cursor shift.
 * - Inserts within the loaded sort boundary (or anywhere when `lastPage.isDone === true`) are
 *   placed into the exact sorted page/position; inserts beyond an unloaded tail (`!lastPage.isDone`)
 *   are ignored cleanly until `loadMore()` fetches future pages.
 */
export function applyRowDiffToPaginatedPages<
  T extends Record<string, unknown> = Record<string, unknown>,
>(
  pages: readonly PaginatedPage<T>[],
  payload: RowDiffPayload,
  spec: Pick<QueryReactivitySpec, "order"> = {},
): { handled: true; pages: PaginatedPage<T>[] } | { handled: false } {
  if (!isRowDiffPayload(payload) || !Array.isArray(pages)) {
    return { handled: false };
  }

  if (pages.length === 0) {
    return payload.ops.length === 0 ? { handled: true, pages: [] } : { handled: false };
  }

  for (const page of pages) {
    if (!page || !Array.isArray(page.items) || typeof page.isDone !== "boolean") {
      return { handled: false };
    }
    for (const item of page.items) {
      if (!isRecordWithId(item)) {
        return { handled: false };
      }
    }
  }

  const nextPages: PaginatedPage<T>[] = pages.map((p) => ({
    ...p,
    items: [...p.items],
  }));

  if (payload.ops.length === 0) {
    return { handled: true, pages: nextPages };
  }

  const order = spec?.order;
  let boundaryTail: T | null = findLastLoadedItem(nextPages);

  for (const op of payload.ops) {
    if (op.op === "remove" || (op.op === "set" && op.row === null)) {
      removeItemFromPages(nextPages, op.id);
      continue;
    }

    const rawRow = op.row;
    if (!isRecordWithId(rawRow)) {
      return { handled: false };
    }
    const row = rawRow as T;
    const existing = findItemInPages(nextPages, op.id);

    if (existing !== null) {
      if (compareRowsByOrder(existing.item, row, order) === 0) {
        // Sort key unchanged: update in-place and ensure no duplicates in other pages
        nextPages[existing.pageIndex]!.items[existing.itemIndex] = row;
        for (let p = 0; p < nextPages.length; p++) {
          const items = nextPages[p]!.items;
          if (p === existing.pageIndex) {
            nextPages[p]!.items = items.filter(
              (item, idx) => idx === existing.itemIndex || item._id !== op.id,
            );
          } else if (items.some((item) => item._id === op.id)) {
            nextPages[p]!.items = items.filter((item) => item._id !== op.id);
          }
        }
      } else {
        // Sort key changed: remove old occurrence and re-insert into the proper sorted page
        removeItemFromPages(nextPages, op.id);
        const targetIdx = findTargetPageIndex(nextPages, row, order);
        insertSortedIntoPage(nextPages[targetIdx]!, row, order);
        const currentTail = findLastLoadedItem(nextPages);
        if (
          currentTail !== null &&
          (boundaryTail === null || compareRowsByOrder(currentTail, boundaryTail, order) > 0)
        ) {
          boundaryTail = currentTail;
        }
      }
      continue;
    }

    // Insert of an item not yet present in any loaded page
    const lastPage = nextPages[nextPages.length - 1]!;
    if (lastPage.isDone) {
      const targetIdx = findTargetPageIndex(nextPages, row, order);
      insertSortedIntoPage(nextPages[targetIdx]!, row, order);
      const currentTail = findLastLoadedItem(nextPages);
      if (
        currentTail !== null &&
        (boundaryTail === null || compareRowsByOrder(currentTail, boundaryTail, order) > 0)
      ) {
        boundaryTail = currentTail;
      }
    } else if (boundaryTail !== null && compareRowsByOrder(row, boundaryTail, order) <= 0) {
      const targetIdx = findTargetPageIndex(nextPages, row, order);
      insertSortedIntoPage(nextPages[targetIdx]!, row, order);
    }
    // Otherwise: sorts after the unloaded tail with !isDone -> ignore cleanly until loadMore()
  }

  return { handled: true, pages: nextPages };
}
