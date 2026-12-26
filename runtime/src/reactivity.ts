import { validateTableName } from "./schema-sql";
import { LiveError } from "./types";

// ---------------------------------------------------------------------------
// Wire Types (aligned with Andromedus Phase 3 SDK reactivity contract)
// ---------------------------------------------------------------------------

export type RowChangeOp = "insert" | "update" | "delete";

export interface RowChange {
  table: string;
  op: RowChangeOp;
  id: string;
  before?: Record<string, unknown> | null;
  after?: Record<string, unknown> | null;
  ts?: number;
  /** True when `before`/`after` have already been decoded via table schema (booleans/JSON/optional fields). */
  decoded?: boolean;
  /** Origin of the row change (e.g. `"raw_sql"` when captured from SQLite directly without schema decoding). */
  source?: "function" | "raw_sql";
}

export type IndexRangeOp =
  | { readonly op: "eq"; readonly field: string; readonly value: unknown }
  | { readonly op: "gt"; readonly field: string; readonly value: unknown }
  | { readonly op: "gte"; readonly field: string; readonly value: unknown }
  | { readonly op: "lt"; readonly field: string; readonly value: unknown }
  | { readonly op: "lte"; readonly field: string; readonly value: unknown };

export type FilterValueExpr =
  | { readonly type: "field"; readonly path: string }
  | { readonly type: "literal"; readonly value: unknown };

export type FilterExpression =
  | { readonly type: "eq"; readonly left: FilterValueExpr; readonly right: FilterValueExpr }
  | { readonly type: "neq"; readonly left: FilterValueExpr; readonly right: FilterValueExpr }
  | { readonly type: "gt"; readonly left: FilterValueExpr; readonly right: FilterValueExpr }
  | { readonly type: "gte"; readonly left: FilterValueExpr; readonly right: FilterValueExpr }
  | { readonly type: "lt"; readonly left: FilterValueExpr; readonly right: FilterValueExpr }
  | { readonly type: "lte"; readonly left: FilterValueExpr; readonly right: FilterValueExpr }
  | { readonly type: "in"; readonly left: FilterValueExpr; readonly values: readonly unknown[] }
  | { readonly type: "contains"; readonly left: FilterValueExpr; readonly value: string }
  | { readonly type: "startsWith"; readonly left: FilterValueExpr; readonly value: string }
  | { readonly type: "isNull"; readonly expr: FilterValueExpr }
  | { readonly type: "isNotNull"; readonly expr: FilterValueExpr }
  | { readonly type: "and"; readonly clauses: readonly FilterExpression[] }
  | { readonly type: "or"; readonly clauses: readonly FilterExpression[] }
  | { readonly type: "not"; readonly expr: FilterExpression };

export type ReadDependency =
  | {
      readonly kind: "point";
      readonly table: string;
      readonly id: string;
    }
  | {
      readonly kind: "scan";
      readonly table: string;
      readonly index?: string;
      readonly clauses?: readonly IndexRangeOp[];
      readonly where?: Record<string, unknown>;
      readonly filter?: FilterExpression;
      readonly order?: "asc" | "desc";
      readonly orderBy?: string;
      readonly limit?: number;
      readonly cursor?: string | null;
    }
  | {
      readonly kind: "raw";
      readonly tables: readonly string[];
    };

export type ReactivityMode = "row_single" | "row_list" | "row_paginated" | "invalidate";

export interface QueryReactivitySpec {
  subscriptionId: string;
  subscriptionTopic: string;
  functionName?: string;
  argsHash?: string;
  mode: ReactivityMode;
  tables: string[];
  dependencies: ReadDependency[];
  order?: "asc" | "desc";
  orderBy?: string;
  limit?: number;
  cursor?: string | null;
  resultCount?: number;
  createdAt: number;
  lastTouchedAt: number;
  expiresAt: number;
}

export interface RegisterReactivityInput {
  subscriptionId?: string;
  functionName?: string;
  argsHash?: string;
  mode?: ReactivityMode;
  dependencies: readonly ReadDependency[];
  tables?: readonly string[];
  order?: "asc" | "desc";
  orderBy?: string;
  limit?: number;
  cursor?: string | null;
  resultCount?: number;
  ttlMs?: number;
}

export type RowDiffOp =
  | { op: "upsert"; table: string; id: string; doc: Record<string, unknown> }
  | { op: "remove"; table: string; id: string }
  | { op: "set"; doc: Record<string, unknown> | null };

export interface RowDiffPayload {
  subscriptionId: string;
  mode: Exclude<ReactivityMode, "invalidate">;
  commitSeq: number;
  ops: RowDiffOp[];
  order?: "asc" | "desc";
  orderBy?: string;
  limit?: number;
}

export interface ReactivityDeltaEvent {
  subscriptionId: string;
  topic: string;
  event: "row.diff";
  payload: RowDiffPayload;
}

export interface ReactivityMatchResult {
  deltas: ReactivityDeltaEvent[];
  invalidations: string[];
  matchedSubscriptionIds: string[];
  legacyTableTopics: string[];
}

export interface ReactivityStats {
  activeSubscriptions: number;
  totalChangesProcessed: number;
  totalDeltasPushed: number;
  totalInvalidationsPushed: number;
  totalSkippedNonMatching: number;
}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

export const DEFAULT_SUBSCRIPTION_TTL_MS = 10 * 60_000;
export const MAX_SUBSCRIPTION_TTL_MS = 24 * 60 * 60_000;
export const MIN_SUBSCRIPTION_TTL_MS = 1_000;
export const SUBSCRIPTION_TOPIC_PREFIX = "__fn:sub:";
export const TABLE_TOPIC_PREFIX = "__fn:table:";
export const MAX_DEPENDENCIES_PER_SUBSCRIPTION = 64;
export const MAX_ACTIVE_SUBSCRIPTIONS = 1_000;
export const MAX_FILTER_AST_DEPTH = 16;
export const MAX_FILTER_AST_NODES = 128;
export const MAX_VALUE_RECURSION_DEPTH = 16;

const SUBSCRIPTION_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
const VALID_REACTIVITY_MODES = new Set<ReactivityMode>([
  "row_single",
  "row_list",
  "row_paginated",
  "invalidate",
]);
const VALID_INDEX_OPS = new Set(["eq", "gt", "gte", "lt", "lte"]);

const textEncoder = new TextEncoder();

// ---------------------------------------------------------------------------
// Deterministic FNV-1a 64-bit Subscription ID
// ---------------------------------------------------------------------------

const FNV1A_64_OFFSET = 0xcbf29ce484222325n;
const FNV1A_64_PRIME = 0x100000001b3n;
const FNV1A_64_MASK = 0xffffffffffffffffn;

export function fnv1a64Hex(input: string): string {
  const bytes = textEncoder.encode(input);
  let hash = FNV1A_64_OFFSET;
  for (let i = 0; i < bytes.length; i++) {
    hash ^= BigInt(bytes[i]!);
    hash = (hash * FNV1A_64_PRIME) & FNV1A_64_MASK;
  }
  return hash.toString(16).padStart(16, "0");
}

function canonicalizeValue(value: unknown, depth = 0): unknown {
  if (depth > MAX_VALUE_RECURSION_DEPTH) {
    throw new LiveError(
      "invalid",
      `Reactivity dependency value exceeds maximum nesting depth (${MAX_VALUE_RECURSION_DEPTH}).`,
    );
  }
  if (value === null || typeof value !== "object") {
    return value;
  }
  if (Array.isArray(value)) {
    return value.map((item) => canonicalizeValue(item, depth + 1));
  }
  const record = value as Record<string, unknown>;
  const sortedKeys = Object.keys(record).sort();
  const out: Record<string, unknown> = {};
  for (const key of sortedKeys) {
    const entry = record[key];
    if (entry !== undefined) {
      out[key] = canonicalizeValue(entry, depth + 1);
    }
  }
  return out;
}

export function computeSubscriptionId(input: {
  functionName?: string;
  argsHash?: string;
  mode: ReactivityMode;
  dependencies: readonly ReadDependency[];
  order?: "asc" | "desc";
  orderBy?: string;
  limit?: number;
  cursor?: string | null;
}): string {
  const canonical = JSON.stringify(
    canonicalizeValue({
      functionName: input.functionName ?? null,
      argsHash: input.argsHash ?? null,
      mode: input.mode,
      dependencies: input.dependencies,
      order: input.order ?? null,
      orderBy: input.orderBy ?? null,
      limit: input.limit ?? null,
      cursor: input.cursor ?? null,
    }),
  );
  return `s_${fnv1a64Hex(canonical)}`;
}

export function subscriptionTopicForId(subscriptionId: string): string {
  return `${SUBSCRIPTION_TOPIC_PREFIX}${subscriptionId}`;
}

// ---------------------------------------------------------------------------
// Value equality, comparison & field path lookup (aligned with SDK)
// ---------------------------------------------------------------------------

function normalizeNullable(value: unknown): unknown {
  return value === undefined ? null : value;
}

function deepEqual(a: unknown, b: unknown, depth = 0): boolean {
  if (a === b) return true;
  if (depth > MAX_VALUE_RECURSION_DEPTH) return false;
  if (a === null || b === null || a === undefined || b === undefined) return false;
  if (typeof a !== typeof b) return false;
  if (typeof a !== "object") return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      if (!deepEqual(a[i], b[i], depth + 1)) return false;
    }
    return true;
  }
  const aObj = a as Record<string, unknown>;
  const bObj = b as Record<string, unknown>;
  const aKeys = Object.keys(aObj);
  const bKeys = Object.keys(bObj);
  if (aKeys.length !== bKeys.length) return false;
  for (const key of aKeys) {
    if (!Object.prototype.hasOwnProperty.call(bObj, key)) return false;
    if (!deepEqual(aObj[key], bObj[key], depth + 1)) return false;
  }
  return true;
}

function compareSortValues(a: unknown, b: unknown): number {
  const aNil = a === null || a === undefined;
  const bNil = b === null || b === undefined;
  if (aNil && bNil) return 0;
  if (aNil) return -1;
  if (bNil) return 1;
  if (typeof a === "number" && typeof b === "number") {
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (typeof a === "boolean" && typeof b === "boolean") {
    return a === b ? 0 : a ? 1 : -1;
  }
  if (typeof a === "string" && typeof b === "string") {
    return a < b ? -1 : a > b ? 1 : 0;
  }
  const aStr = typeof a === "string" ? a : JSON.stringify(a);
  const bStr = typeof b === "string" ? b : JSON.stringify(b);
  return aStr < bStr ? -1 : aStr > bStr ? 1 : 0;
}

function getFieldPath(row: Record<string, unknown>, path: string): unknown {
  if (!path.includes(".")) {
    return Object.prototype.hasOwnProperty.call(row, path) ? row[path] : undefined;
  }
  const parts = path.split(".");
  let current: unknown = row;
  for (const part of parts) {
    if (current === null || current === undefined || typeof current !== "object") {
      return undefined;
    }
    if (!Object.prototype.hasOwnProperty.call(current, part)) {
      return undefined;
    }
    current = (current as Record<string, unknown>)[part];
  }
  return current;
}

function evalFilterValue(row: Record<string, unknown>, expr: FilterValueExpr | unknown): unknown {
  if (expr && typeof expr === "object" && !Array.isArray(expr)) {
    const obj = expr as Record<string, unknown>;
    if (obj.type === "field" && typeof obj.path === "string") {
      return getFieldPath(row, obj.path);
    }
    if (obj.type === "literal" && "value" in obj) {
      return obj.value;
    }
  }
  return expr;
}

function matchesComparison(op: "gt" | "gte" | "lt" | "lte", left: unknown, right: unknown): boolean {
  if (left === null || left === undefined || right === null || right === undefined) {
    return false;
  }
  const cmp = compareSortValues(left, right);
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
// Predicate & ReadDependency Matching
// ---------------------------------------------------------------------------

export function matchesFilterExpression(
  row: Record<string, unknown>,
  expr: FilterExpression,
  depth = 0,
): boolean {
  if (depth > MAX_FILTER_AST_DEPTH) return false;
  if (!expr || typeof expr !== "object") return false;
  // Support both canonical SDK AST (`{ type, left, right }`) and shorthand (`{ op/type, field, value }`)
  const raw = expr as unknown as Record<string, unknown>;
  const kind = (typeof raw.type === "string" ? raw.type : typeof raw.op === "string" ? raw.op : "") as string;

  const resolveLeft = (): unknown => {
    if ("left" in raw) {
      return typeof raw.left === "string" ? getFieldPath(row, raw.left) : evalFilterValue(row, raw.left);
    }
    if (typeof raw.field === "string") {
      return getFieldPath(row, raw.field);
    }
    return undefined;
  };

  const resolveRight = (): unknown => {
    if ("right" in raw) {
      return evalFilterValue(row, raw.right);
    }
    return raw.value;
  };

  switch (kind) {
    case "eq":
      return deepEqual(normalizeNullable(resolveLeft()), normalizeNullable(resolveRight()));
    case "neq":
      return !deepEqual(normalizeNullable(resolveLeft()), normalizeNullable(resolveRight()));
    case "gt":
      return matchesComparison("gt", resolveLeft(), resolveRight());
    case "gte":
      return matchesComparison("gte", resolveLeft(), resolveRight());
    case "lt":
      return matchesComparison("lt", resolveLeft(), resolveRight());
    case "lte":
      return matchesComparison("lte", resolveLeft(), resolveRight());
    case "in": {
      const lhs = normalizeNullable(resolveLeft());
      const values = Array.isArray(raw.values) ? raw.values : Array.isArray(raw.value) ? raw.value : [];
      return values.some((v) => deepEqual(lhs, normalizeNullable(v)));
    }
    case "contains": {
      const lhs = resolveLeft();
      const needle = raw.value;
      if (typeof lhs === "string" && typeof needle === "string") return lhs.includes(needle);
      if (Array.isArray(lhs)) return lhs.some((v) => deepEqual(v, needle));
      return false;
    }
    case "startsWith": {
      const lhs = resolveLeft();
      return typeof lhs === "string" && typeof raw.value === "string" && lhs.startsWith(raw.value);
    }
    case "isNull": {
      const val = "expr" in raw
        ? typeof raw.expr === "string"
          ? getFieldPath(row, raw.expr)
          : evalFilterValue(row, raw.expr)
        : resolveLeft();
      return val === null || val === undefined;
    }
    case "isNotNull": {
      const val = "expr" in raw
        ? typeof raw.expr === "string"
          ? getFieldPath(row, raw.expr)
          : evalFilterValue(row, raw.expr)
        : resolveLeft();
      return val !== null && val !== undefined;
    }
    case "and": {
      const clauses = Array.isArray(raw.clauses)
        ? (raw.clauses as FilterExpression[])
        : Array.isArray(raw.children)
          ? (raw.children as FilterExpression[])
          : [];
      return clauses.every((c) => matchesFilterExpression(row, c, depth + 1));
    }
    case "or": {
      const clauses = Array.isArray(raw.clauses)
        ? (raw.clauses as FilterExpression[])
        : Array.isArray(raw.children)
          ? (raw.children as FilterExpression[])
          : [];
      return clauses.some((c) => matchesFilterExpression(row, c, depth + 1));
    }
    case "not": {
      const inner = (raw.expr ?? raw.child) as FilterExpression | undefined;
      return inner ? !matchesFilterExpression(row, inner, depth + 1) : false;
    }
    default:
      return false;
  }
}

export function matchesIndexClauses(row: Record<string, unknown>, clauses: readonly IndexRangeOp[]): boolean {
  for (const clause of clauses) {
    const val = getFieldPath(row, clause.field);
    if (clause.op === "eq") {
      if (!deepEqual(normalizeNullable(val), normalizeNullable(clause.value))) return false;
    } else if (!matchesComparison(clause.op, val, clause.value)) {
      return false;
    }
  }
  return true;
}

export function matchesWhere(row: Record<string, unknown>, where: Record<string, unknown>): boolean {
  for (const [key, expected] of Object.entries(where)) {
    if (!deepEqual(normalizeNullable(getFieldPath(row, key)), normalizeNullable(expected))) return false;
  }
  return true;
}

export function matchesReadDependency(
  dep: ReadDependency,
  row: Record<string, unknown> | null | undefined,
  rowTable?: string,
): boolean {
  if (dep.kind === "raw") {
    if (!rowTable) return true;
    const lower = rowTable.toLowerCase();
    return dep.tables.some((t) => t.toLowerCase() === lower);
  }

  if (!row || typeof row !== "object") return false;

  if (rowTable && dep.table.toLowerCase() !== rowTable.toLowerCase()) {
    return false;
  }

  if (dep.kind === "point") {
    const rowId = row._id !== undefined ? row._id : row.id;
    return typeof rowId === "string" ? rowId === dep.id : String(rowId ?? "") === dep.id;
  }

  // kind === "scan"
  if (dep.clauses && dep.clauses.length > 0) {
    if (!matchesIndexClauses(row, dep.clauses)) return false;
  }
  if (dep.where && !matchesWhere(row, dep.where)) {
    return false;
  }
  if (dep.filter && !matchesFilterExpression(row, dep.filter)) {
    return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Input validation helpers
// ---------------------------------------------------------------------------

function validateFilterExpressionAst(
  raw: unknown,
  depth: number,
  state: { nodes: number },
  depIndex: number,
): FilterExpression {
  if (depth > MAX_FILTER_AST_DEPTH) {
    throw new LiveError(
      "invalid",
      `Scan dependency at index ${depIndex} filter exceeds maximum nesting depth (${MAX_FILTER_AST_DEPTH}).`,
    );
  }
  state.nodes += 1;
  if (state.nodes > MAX_FILTER_AST_NODES) {
    throw new LiveError(
      "invalid",
      `Scan dependency at index ${depIndex} filter exceeds maximum node count (${MAX_FILTER_AST_NODES}).`,
    );
  }
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new LiveError("invalid", `Scan dependency at index ${depIndex} filter must be an object.`);
  }
  const obj = raw as Record<string, unknown>;
  const kind = typeof obj.type === "string" ? obj.type : typeof obj.op === "string" ? obj.op : "";
  if (kind === "and" || kind === "or") {
    const clauses = Array.isArray(obj.clauses)
      ? obj.clauses
      : Array.isArray(obj.children)
        ? obj.children
        : [];
    for (const child of clauses) {
      validateFilterExpressionAst(child, depth + 1, state, depIndex);
    }
  } else if (kind === "not") {
    const inner = obj.expr ?? obj.child;
    if (inner !== undefined) {
      validateFilterExpressionAst(inner, depth + 1, state, depIndex);
    }
  }
  return raw as FilterExpression;
}

function normalizeDependency(raw: unknown, index: number): ReadDependency {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new LiveError("invalid", `Dependency at index ${index} must be an object.`);
  }
  const obj = raw as Record<string, unknown>;
  const kind = obj.kind;

  if (kind === "point") {
    const table = validateTableName(obj.table as string);
    if (typeof obj.id !== "string" || obj.id.trim().length === 0 || obj.id.length > 256) {
      throw new LiveError("invalid", `Point dependency at index ${index} requires a non-empty string id.`);
    }
    return { kind: "point", table, id: obj.id };
  }

  if (kind === "scan") {
    const table = validateTableName(obj.table as string);
    let clauses: IndexRangeOp[] | undefined;
    if (obj.clauses !== undefined) {
      if (!Array.isArray(obj.clauses)) {
        throw new LiveError("invalid", `Scan dependency at index ${index} clauses must be an array.`);
      }
      clauses = obj.clauses.map((c, ci) => {
        if (!c || typeof c !== "object" || Array.isArray(c)) {
          throw new LiveError("invalid", `Clause ${ci} in scan dependency ${index} must be an object.`);
        }
        const co = c as Record<string, unknown>;
        if (typeof co.op !== "string" || !VALID_INDEX_OPS.has(co.op)) {
          throw new LiveError("invalid", `Invalid index clause op ${JSON.stringify(co.op)} in scan dependency ${index}.`);
        }
        if (typeof co.field !== "string" || co.field.length === 0) {
          throw new LiveError("invalid", `Clause ${ci} in scan dependency ${index} requires a non-empty field.`);
        }
        return {
          op: co.op as IndexRangeOp["op"],
          field: co.field,
          value: co.value === undefined ? null : co.value,
        };
      });
    }

    let where: Record<string, unknown> | undefined;
    if (obj.where !== undefined) {
      if (!obj.where || typeof obj.where !== "object" || Array.isArray(obj.where)) {
        throw new LiveError("invalid", `Scan dependency at index ${index} where must be a plain object.`);
      }
      where = {};
      for (const [k, v] of Object.entries(obj.where as Record<string, unknown>)) {
        where[k] = v === undefined ? null : v;
      }
    }

    let filter: FilterExpression | undefined;
    if (obj.filter !== undefined) {
      filter = validateFilterExpressionAst(obj.filter, 1, { nodes: 0 }, index);
    }

    let order: "asc" | "desc" | undefined;
    if (obj.order !== undefined) {
      if (obj.order !== "asc" && obj.order !== "desc") {
        throw new LiveError("invalid", `Scan dependency at index ${index} order must be "asc" or "desc".`);
      }
      order = obj.order;
    }

    let orderBy: string | undefined;
    if (obj.orderBy !== undefined) {
      if (typeof obj.orderBy !== "string" || obj.orderBy.length === 0) {
        throw new LiveError("invalid", `Scan dependency at index ${index} orderBy must be a non-empty string.`);
      }
      orderBy = obj.orderBy;
    }

    let limit: number | undefined;
    if (obj.limit !== undefined) {
      if (typeof obj.limit !== "number" || !Number.isInteger(obj.limit) || obj.limit <= 0) {
        throw new LiveError("invalid", `Scan dependency at index ${index} limit must be a positive integer.`);
      }
      limit = obj.limit;
    }

    let cursor: string | null | undefined;
    if (obj.cursor !== undefined) {
      if (obj.cursor !== null && typeof obj.cursor !== "string") {
        throw new LiveError("invalid", `Scan dependency at index ${index} cursor must be a string or null.`);
      }
      cursor = obj.cursor;
    }

    return {
      kind: "scan",
      table,
      ...(typeof obj.index === "string" && obj.index.length > 0 ? { index: obj.index } : {}),
      ...(clauses ? { clauses } : {}),
      ...(where ? { where } : {}),
      ...(filter ? { filter } : {}),
      ...(order ? { order } : {}),
      ...(orderBy ? { orderBy } : {}),
      ...(limit !== undefined ? { limit } : {}),
      ...(cursor !== undefined ? { cursor } : {}),
    };
  }

  if (kind === "raw") {
    if (!Array.isArray(obj.tables) || obj.tables.length === 0) {
      throw new LiveError("invalid", `Raw dependency at index ${index} requires a non-empty tables array.`);
    }
    const tables = obj.tables.map((t) => validateTableName(t as string));
    return { kind: "raw", tables };
  }

  throw new LiveError("invalid", `Unknown dependency kind ${JSON.stringify(kind)} at index ${index}.`);
}

function collectDependencyTables(
  dependencies: readonly ReadDependency[],
  explicitTables?: readonly string[],
): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  const add = (name: string) => {
    const valid = validateTableName(name);
    const lower = valid.toLowerCase();
    if (!seen.has(lower)) {
      seen.add(lower);
      out.push(valid);
    }
  };
  for (const dep of dependencies) {
    if (dep.kind === "raw") {
      for (const t of dep.tables) add(t);
    } else {
      add(dep.table);
    }
  }
  if (explicitTables) {
    for (const t of explicitTables) add(t);
  }
  return out;
}

function inferDefaultMode(dependencies: readonly ReadDependency[], tables: readonly string[]): ReactivityMode {
  if (dependencies.length === 0 || tables.length > 1) return "invalidate";
  if (dependencies.some((d) => d.kind === "raw")) return "invalidate";
  if (dependencies.length === 1 && dependencies[0]!.kind === "point") return "row_single";
  if (dependencies.length === 1 && dependencies[0]!.kind === "scan") {
    const scan = dependencies[0]!;
    if (scan.cursor !== undefined && scan.cursor !== null) return "row_paginated";
    return "row_list";
  }
  return "invalidate";
}

function normalizeRowWithId(
  row: Record<string, unknown> | null | undefined,
  id: string,
): Record<string, unknown> | null {
  if (!row || typeof row !== "object" || Array.isArray(row)) return null;
  if (row._id !== undefined) return row;
  return { ...row, _id: id };
}

function scanHasPredicates(dep: Extract<ReadDependency, { kind: "scan" }>): boolean {
  return Boolean(
    (dep.clauses && dep.clauses.length > 0) ||
      (dep.where && Object.keys(dep.where).length > 0) ||
      dep.filter,
  );
}

// ---------------------------------------------------------------------------
// EdgeReactivityRegistry
// ---------------------------------------------------------------------------

export class EdgeReactivityRegistry {
  private readonly subscriptions = new Map<string, QueryReactivitySpec>();
  private readonly tableIndex = new Map<string, Set<string>>();
  private readonly now: () => number;
  private earliestExpiry = Infinity;

  private totalChangesProcessed = 0;
  private totalDeltasPushed = 0;
  private totalInvalidationsPushed = 0;
  private totalSkippedNonMatching = 0;

  constructor(now?: () => number) {
    this.now = now ?? (() => Date.now());
  }

  register(input: RegisterReactivityInput): QueryReactivitySpec {
    if (!input || typeof input !== "object" || Array.isArray(input)) {
      throw new LiveError("invalid", "Reactivity registration requires a JSON object.");
    }
    if (!Array.isArray(input.dependencies) || input.dependencies.length === 0) {
      throw new LiveError("invalid", "Reactivity registration requires a non-empty dependencies array.");
    }
    if (input.dependencies.length > MAX_DEPENDENCIES_PER_SUBSCRIPTION) {
      throw new LiveError(
        "invalid",
        `Reactivity registration exceeds max dependencies (${MAX_DEPENDENCIES_PER_SUBSCRIPTION}).`,
      );
    }

    const dependencies = input.dependencies.map((d, i) => normalizeDependency(d, i));
    const tables = collectDependencyTables(dependencies, input.tables);
    if (tables.length === 0) {
      throw new LiveError("invalid", "Reactivity registration must reference at least one table.");
    }

    let mode: ReactivityMode;
    if (input.mode !== undefined) {
      if (!VALID_REACTIVITY_MODES.has(input.mode)) {
        throw new LiveError("invalid", `Invalid reactivity mode ${JSON.stringify(input.mode)}.`);
      }
      mode = input.mode;
    } else {
      mode = inferDefaultMode(dependencies, tables);
    }

    const firstScan = dependencies.find((d): d is Extract<ReadDependency, { kind: "scan" }> => d.kind === "scan");

    const order = input.order ?? firstScan?.order;
    if (order !== undefined && order !== "asc" && order !== "desc") {
      throw new LiveError("invalid", `Invalid reactivity order ${JSON.stringify(order)}.`);
    }

    const orderBy = input.orderBy ?? firstScan?.orderBy;
    if (orderBy !== undefined && (typeof orderBy !== "string" || orderBy.length === 0)) {
      throw new LiveError("invalid", "orderBy must be a non-empty string.");
    }

    const limit = input.limit ?? firstScan?.limit;
    if (limit !== undefined && (typeof limit !== "number" || !Number.isInteger(limit) || limit <= 0)) {
      throw new LiveError("invalid", "limit must be a positive integer.");
    }

    const cursor = input.cursor !== undefined ? input.cursor : firstScan?.cursor;
    if (cursor !== undefined && cursor !== null && typeof cursor !== "string") {
      throw new LiveError("invalid", "cursor must be a string or null.");
    }

    let resultCount: number | undefined;
    if (input.resultCount !== undefined) {
      if (typeof input.resultCount !== "number" || !Number.isInteger(input.resultCount) || input.resultCount < 0) {
        throw new LiveError("invalid", "resultCount must be a non-negative integer.");
      }
      resultCount = input.resultCount;
    }

    let ttlMs = DEFAULT_SUBSCRIPTION_TTL_MS;
    if (input.ttlMs !== undefined) {
      if (typeof input.ttlMs !== "number" || !Number.isFinite(input.ttlMs) || input.ttlMs < MIN_SUBSCRIPTION_TTL_MS) {
        throw new LiveError("invalid", `ttlMs must be at least ${MIN_SUBSCRIPTION_TTL_MS}ms.`);
      }
      ttlMs = Math.min(MAX_SUBSCRIPTION_TTL_MS, Math.floor(input.ttlMs));
    }

    let subscriptionId: string;
    if (input.subscriptionId !== undefined) {
      if (typeof input.subscriptionId !== "string" || !SUBSCRIPTION_ID_RE.test(input.subscriptionId)) {
        throw new LiveError("invalid", `Invalid subscriptionId ${JSON.stringify(input.subscriptionId)}.`);
      }
      subscriptionId = input.subscriptionId;
    } else {
      subscriptionId = computeSubscriptionId({
        functionName: input.functionName,
        argsHash: input.argsHash,
        mode,
        dependencies,
        order,
        orderBy,
        limit,
        cursor,
      });
    }

    const now = this.now();
    this.pruneExpired(now);

    const existing = this.subscriptions.get(subscriptionId);
    if (!existing && this.subscriptions.size >= MAX_ACTIVE_SUBSCRIPTIONS) {
      throw new LiveError(
        "limit_exceeded",
        `Active reactive subscriptions exceeded limit (${MAX_ACTIVE_SUBSCRIPTIONS}).`,
      );
    }

    if (existing) {
      this.removeFromTableIndex(existing);
    }

    const spec: QueryReactivitySpec = {
      subscriptionId,
      subscriptionTopic: subscriptionTopicForId(subscriptionId),
      ...(input.functionName ? { functionName: input.functionName } : {}),
      ...(input.argsHash ? { argsHash: input.argsHash } : {}),
      mode,
      tables,
      dependencies,
      ...(order ? { order } : {}),
      ...(orderBy ? { orderBy } : {}),
      ...(limit !== undefined ? { limit } : {}),
      ...(cursor !== undefined ? { cursor } : {}),
      ...(resultCount !== undefined ? { resultCount } : {}),
      createdAt: existing?.createdAt ?? now,
      lastTouchedAt: now,
      expiresAt: now + ttlMs,
    };

    this.subscriptions.set(subscriptionId, spec);
    this.addToTableIndex(spec);
    if (spec.expiresAt < this.earliestExpiry) {
      this.earliestExpiry = spec.expiresAt;
    }
    return spec;
  }

  hydrate(spec: QueryReactivitySpec): void {
    if (!spec || typeof spec.subscriptionId !== "string" || !Array.isArray(spec.tables)) return;
    if (spec.expiresAt <= this.now()) return;
    const existing = this.subscriptions.get(spec.subscriptionId);
    if (existing) {
      this.removeFromTableIndex(existing);
    }
    this.subscriptions.set(spec.subscriptionId, spec);
    this.addToTableIndex(spec);
    if (spec.expiresAt < this.earliestExpiry) {
      this.earliestExpiry = spec.expiresAt;
    }
  }

  get(subscriptionId: string): QueryReactivitySpec | null {
    const spec = this.subscriptions.get(subscriptionId);
    if (!spec) return null;
    if (spec.expiresAt <= this.now()) {
      this.unregister(subscriptionId);
      return null;
    }
    return spec;
  }

  unregister(subscriptionId: string): boolean {
    const existing = this.subscriptions.get(subscriptionId);
    if (!existing) return false;
    this.subscriptions.delete(subscriptionId);
    this.removeFromTableIndex(existing);
    return true;
  }

  touch(subscriptionId: string, ttlMs = DEFAULT_SUBSCRIPTION_TTL_MS): QueryReactivitySpec | null {
    const spec = this.subscriptions.get(subscriptionId);
    if (!spec) return null;
    const now = this.now();
    if (spec.expiresAt <= now) {
      this.unregister(subscriptionId);
      return null;
    }
    const clampedTtl = Math.min(MAX_SUBSCRIPTION_TTL_MS, Math.max(MIN_SUBSCRIPTION_TTL_MS, Math.floor(ttlMs)));
    spec.lastTouchedAt = now;
    spec.expiresAt = now + clampedTtl;
    return spec;
  }

  pruneExpired(now = this.now()): string[] {
    if (this.subscriptions.size === 0 || now < this.earliestExpiry) {
      return [];
    }
    const removed: string[] = [];
    let nextEarliest = Infinity;
    for (const [id, spec] of this.subscriptions.entries()) {
      if (spec.expiresAt <= now) {
        this.subscriptions.delete(id);
        this.removeFromTableIndex(spec);
        removed.push(id);
      } else if (spec.expiresAt < nextEarliest) {
        nextEarliest = spec.expiresAt;
      }
    }
    this.earliestExpiry = nextEarliest;
    return removed;
  }

  getSubscriptionIdsForTable(table: string): string[] {
    const set = this.tableIndex.get(table.toLowerCase());
    return set ? [...set] : [];
  }

  getSubscriptionTopicsForTable(table: string): string[] {
    const ids = this.getSubscriptionIdsForTable(table);
    const topics: string[] = [];
    for (const id of ids) {
      const spec = this.subscriptions.get(id);
      if (spec) topics.push(spec.subscriptionTopic);
    }
    return topics;
  }

  matchChanges(changes: readonly RowChange[], commitSeq: number): ReactivityMatchResult {
    const now = this.now();
    this.pruneExpired(now);

    const legacyTableTopics: string[] = [];
    const seenTables = new Set<string>();
    const changesByTable = new Map<string, RowChange[]>();

    for (const change of changes) {
      const lower = change.table.toLowerCase();
      if (!seenTables.has(lower)) {
        seenTables.add(lower);
        legacyTableTopics.push(`${TABLE_TOPIC_PREFIX}${change.table}`);
      }
      const list = changesByTable.get(lower);
      if (list) {
        list.push(change);
      } else {
        changesByTable.set(lower, [change]);
      }
    }

    this.totalChangesProcessed += changes.length;

    if (changes.length === 0 || this.subscriptions.size === 0) {
      return {
        deltas: [],
        invalidations: [],
        matchedSubscriptionIds: [],
        legacyTableTopics,
      };
    }

    // Collect candidate subscription IDs subscribed to at least one changed table
    const candidateSubIds = new Set<string>();
    for (const tableLower of changesByTable.keys()) {
      const subIds = this.tableIndex.get(tableLower);
      if (!subIds) continue;
      for (const id of subIds) {
        candidateSubIds.add(id);
      }
    }

    const nonTableSubCount = this.subscriptions.size - candidateSubIds.size;
    if (nonTableSubCount > 0) {
      this.totalSkippedNonMatching += nonTableSubCount;
    }

    const deltas: ReactivityDeltaEvent[] = [];
    const invalidations: string[] = [];
    const matchedSubscriptionIds: string[] = [];

    for (const subId of candidateSubIds) {
      const spec = this.subscriptions.get(subId);
      if (!spec) continue;

      const relevantChanges: RowChange[] = [];
      for (const table of spec.tables) {
        const list = changesByTable.get(table.toLowerCase());
        if (list) {
          for (const ch of list) relevantChanges.push(ch);
        }
      }
      if (relevantChanges.length === 0) {
        this.totalSkippedNonMatching += 1;
        continue;
      }

      const evaluation = this.evaluateSubscription(spec, relevantChanges, commitSeq);
      if (!evaluation.matched) {
        this.totalSkippedNonMatching += 1;
        continue;
      }

      matchedSubscriptionIds.push(spec.subscriptionId);
      if (evaluation.kind === "invalidate") {
        invalidations.push(spec.subscriptionTopic);
        this.totalInvalidationsPushed += 1;
      } else {
        deltas.push({
          subscriptionId: spec.subscriptionId,
          topic: spec.subscriptionTopic,
          event: "row.diff",
          payload: evaluation.payload,
        });
        this.totalDeltasPushed += 1;
      }
    }

    return {
      deltas,
      invalidations,
      matchedSubscriptionIds,
      legacyTableTopics,
    };
  }

  getStats(): ReactivityStats {
    this.pruneExpired(this.now());
    return {
      activeSubscriptions: this.subscriptions.size,
      totalChangesProcessed: this.totalChangesProcessed,
      totalDeltasPushed: this.totalDeltasPushed,
      totalInvalidationsPushed: this.totalInvalidationsPushed,
      totalSkippedNonMatching: this.totalSkippedNonMatching,
    };
  }

  // -------------------------------------------------------------------------
  // Internal evaluation & indexing
  // -------------------------------------------------------------------------

  private evaluateSubscription(
    spec: QueryReactivitySpec,
    changes: readonly RowChange[],
    commitSeq: number,
  ):
    | { matched: false }
    | { matched: true; kind: "invalidate" }
    | { matched: true; kind: "delta"; payload: RowDiffPayload } {
    const hasRawDep = spec.dependencies.some((d) => d.kind === "raw");
    const hasNonNullCursor =
      (spec.cursor !== undefined && spec.cursor !== null) ||
      spec.dependencies.some((d) => d.kind === "scan" && d.cursor !== undefined && d.cursor !== null);
    const forceInvalidate =
      spec.mode === "invalidate" || hasRawDep || hasNonNullCursor || spec.tables.length > 1;

    const effectiveLimit =
      spec.limit ??
      spec.dependencies.find(
        (d): d is Extract<ReadDependency, { kind: "scan" }> => d.kind === "scan" && d.limit !== undefined,
      )?.limit;

    let anyMatched = false;
    let shouldInvalidate = forceInvalidate;
    const ops: RowDiffOp[] = [];
    let currentResultCount = spec.resultCount;

    for (const change of changes) {
      const beforeDoc = normalizeRowWithId(change.before, change.id);
      const afterDoc = normalizeRowWithId(change.after, change.id);

      let beforeMatches = false;
      let afterMatches = false;
      let matchedRaw = false;
      let matchedScanDep = false;

      for (const dep of spec.dependencies) {
        if (dep.kind === "raw") {
          if (dep.tables.some((t) => t.toLowerCase() === change.table.toLowerCase())) {
            matchedRaw = true;
          }
          continue;
        }
        if (dep.table.toLowerCase() !== change.table.toLowerCase()) continue;

        if (dep.kind === "point") {
          if (dep.id === change.id) {
            if (change.op !== "insert") beforeMatches = true;
            if (change.op !== "delete") afterMatches = true;
          }
          continue;
        }

        // kind === "scan"
        if (beforeDoc && matchesReadDependency(dep, beforeDoc, change.table)) {
          beforeMatches = true;
          matchedScanDep = true;
        } else if (change.op === "delete" && !beforeDoc && !scanHasPredicates(dep)) {
          beforeMatches = true;
          matchedScanDep = true;
        }

        if (afterDoc && matchesReadDependency(dep, afterDoc, change.table)) {
          afterMatches = true;
          matchedScanDep = true;
        }
      }

      if (!matchedRaw && !beforeMatches && !afterMatches) {
        continue;
      }

      anyMatched = true;
      if (matchedRaw || shouldInvalidate) {
        shouldInvalidate = true;
        continue;
      }

      if (spec.mode === "row_single") {
        if (afterMatches && afterDoc) {
          ops.push({ op: "set", doc: afterDoc });
          if (currentResultCount !== undefined) currentResultCount = 1;
        } else if (beforeMatches && !afterMatches) {
          // If this is a capped scan (.first() / limit: 1), removing the top row may reveal the next row -> invalidate
          if (
            matchedScanDep &&
            effectiveLimit !== undefined &&
            effectiveLimit > 0 &&
            typeof currentResultCount === "number" &&
            currentResultCount >= effectiveLimit
          ) {
            shouldInvalidate = true;
            continue;
          }
          ops.push({ op: "set", doc: null });
          if (currentResultCount !== undefined) currentResultCount = 0;
        } else {
          shouldInvalidate = true;
        }
        continue;
      }

      // row_list or row_paginated (cursor is null/undefined here)
      if (afterMatches && afterDoc) {
        ops.push({ op: "upsert", table: change.table, id: change.id, doc: afterDoc });
        if (!beforeMatches && typeof currentResultCount === "number") {
          currentResultCount =
            effectiveLimit !== undefined ? Math.min(effectiveLimit, currentResultCount + 1) : currentResultCount + 1;
        }
      } else if (beforeMatches && !afterMatches) {
        // Limit-shrink safety fallback: removing a row from a full capped window requires refetching the next row
        if (
          effectiveLimit !== undefined &&
          effectiveLimit > 0 &&
          typeof currentResultCount === "number" &&
          currentResultCount >= effectiveLimit
        ) {
          shouldInvalidate = true;
          continue;
        }
        ops.push({ op: "remove", table: change.table, id: change.id });
        if (typeof currentResultCount === "number") {
          currentResultCount = Math.max(0, currentResultCount - 1);
        }
      } else {
        shouldInvalidate = true;
      }
    }

    if (!anyMatched) {
      return { matched: false };
    }

    if (shouldInvalidate || ops.length === 0 || spec.mode === "invalidate") {
      return { matched: true, kind: "invalidate" };
    }

    if (currentResultCount !== undefined) {
      spec.resultCount = currentResultCount;
    }

    return {
      matched: true,
      kind: "delta",
      payload: {
        subscriptionId: spec.subscriptionId,
        mode: spec.mode,
        commitSeq,
        ops,
        ...(spec.order ? { order: spec.order } : {}),
        ...(spec.orderBy ? { orderBy: spec.orderBy } : {}),
        ...(effectiveLimit !== undefined ? { limit: effectiveLimit } : {}),
      },
    };
  }

  private addToTableIndex(spec: QueryReactivitySpec): void {
    for (const table of spec.tables) {
      const lower = table.toLowerCase();
      let set = this.tableIndex.get(lower);
      if (!set) {
        set = new Set();
        this.tableIndex.set(lower, set);
      }
      set.add(spec.subscriptionId);
    }
  }

  private removeFromTableIndex(spec: QueryReactivitySpec): void {
    for (const table of spec.tables) {
      const lower = table.toLowerCase();
      const set = this.tableIndex.get(lower);
      if (!set) continue;
      set.delete(spec.subscriptionId);
      if (set.size === 0) {
        this.tableIndex.delete(lower);
      }
    }
  }
}
