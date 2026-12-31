import {
  AndromedusError,
  type AppendLogOptions,
  type BackoffStrategy,
  type InvalidateResult,
  type LiveErrorCode,
  type LivePresencePeer,
  type LiveRoutingOptions,
  type LiveStateEntry,
  type LiveUser,
  type MultipartPartResult,
  type MultipartUploadInit,
  type PublishInput,
  type PublishResult,
  type QueueBatchItem,
  type QueueSendBatchOptions,
  type QueueSendOptions,
  type RateLimitResult,
  type ScheduleOptions,
  type ScheduledJob,
  type StateDeleteOptions,
  type StateLogEntry,
  type StateWriteOptions,
  type StorageAccess,
  type StorageFileMetadata,
  type StorageUploadUrlResult,
  type VectorSearchHit,
  type VectorSearchOptions,
  type WorkflowCreateOptions,
  type WorkflowExternalStepOptions,
  type WorkflowInstanceDetail,
  type WorkflowInstanceStatus,
} from "./types.js";
import type {
  Doc,
  GenericDataModel,
  TableNamesInDataModel,
} from "./schema.js";
import {
  validatorToJsonSchema,
  type ArgsValidator,
  type Id,
  type Infer,
  type StandardSchemaV1,
  type Validator,
} from "./values.js";

// ---------------------------------------------------------------------------
// Symbols & core function reference types
// ---------------------------------------------------------------------------

export const FUNCTION_REF_SYMBOL: unique symbol = Symbol.for(
  "andromedus.functionRef",
) as never;
export const REGISTERED_FN_SYMBOL: unique symbol = Symbol.for(
  "andromedus.registeredFn",
) as never;
export const HTTP_ROUTER_SYMBOL: unique symbol = Symbol.for(
  "andromedus.httpRouter",
) as never;
export const CRON_REGISTRY_SYMBOL: unique symbol = Symbol.for(
  "andromedus.cronRegistry",
) as never;

export type FunctionKind = "query" | "mutation" | "action";
export type FunctionVisibility = "public" | "internal";

export interface FunctionReference<
  Kind extends FunctionKind = FunctionKind,
  Visibility extends FunctionVisibility = "public",
  Args = any,
  Return = any,
> {
  readonly [FUNCTION_REF_SYMBOL]: true;
  readonly _path: string;
  readonly _kind?: Kind;
  readonly _visibility?: Visibility;
  readonly _args?: Args;
  readonly _return?: Return;
}

export type FunctionArgs<Ref extends FunctionReference<any, any, any, any>> =
  Ref extends FunctionReference<any, any, infer Args, any> ? Args : never;

export type FunctionReturnType<Ref extends FunctionReference<any, any, any, any>> =
  Ref extends FunctionReference<any, any, any, infer Return> ? Return : never;

export function makeFunctionReference<
  Kind extends FunctionKind = FunctionKind,
  Args = Record<string, unknown>,
  Return = unknown,
  Visibility extends FunctionVisibility = "public",
>(path: string): FunctionReference<Kind, Visibility, Args, Return> {
  if (typeof path !== "string" || path.trim().length === 0) {
    throw new AndromedusError(
      "invalid",
      "makeFunctionReference() requires a non-empty function path (e.g. \"tasks:list\").",
    );
  }
  return Object.freeze({
    [FUNCTION_REF_SYMBOL]: true as const,
    _path: path.trim(),
  }) as FunctionReference<Kind, Visibility, Args, Return>;
}

type PublicQuery = FunctionReference<"query", "public", any, any>;
export type SnapshotRefs = Record<string, PublicQuery>;
export type SnapshotArgs<R extends SnapshotRefs> = { [K in keyof R]: FunctionArgs<R[K]> };
export type SnapshotResult<R extends SnapshotRefs> = { [K in keyof R]: FunctionReturnType<R[K]> };

export function snapshotQuery<R extends SnapshotRefs>(refs: R, args: SnapshotArgs<R>) {
  const calls = Object.keys(refs).map((name) => ({
    name,
    path: getFunctionPath(refs[name]!),
    args: args[name],
  }));
  return [
    makeFunctionReference<"query", { calls: typeof calls }, SnapshotResult<R>>("@snapshot"),
    { calls },
  ] as const;
}

export async function readSnapshot(args: unknown, read: (path: string, args: unknown) => Promise<unknown>) {
  const calls = (args as { calls?: unknown })?.calls;
  if (!Array.isArray(calls) || !calls.length || calls.length > 16)
    throw new AndromedusError("invalid", "Expected 1–16 queries.");
  const values = new Map<string, unknown>();
  for (const { name, path, args } of calls) {
    if (
      !name ||
      typeof name !== "string" ||
      values.has(name) ||
      typeof path !== "string" ||
      path === "@snapshot"
    )
      throw new AndromedusError("invalid", "Invalid snapshot entry.");
    values.set(name, await read(path, args ?? {}));
  }
  return Object.fromEntries(values);
}

export function isFunctionReference(
  value: unknown,
): value is FunctionReference<any, any, any, any> {
  if (typeof value !== "object" || value === null) return false;
  const record = value as Record<PropertyKey, unknown>;
  return record[FUNCTION_REF_SYMBOL] === true && typeof record._path === "string";
}

export function getFunctionPath(
  ref: FunctionReference<any, any, any, any> | string,
): string {
  if (typeof ref === "string") {
    const trimmed = ref.trim();
    if (!trimmed) {
      throw new AndromedusError("invalid", "Function path must be a non-empty string.");
    }
    return trimmed;
  }
  if (isFunctionReference(ref)) {
    return ref._path;
  }
  throw new AndromedusError(
    "invalid",
    "Expected a FunctionReference or function path string.",
  );
}

// ---------------------------------------------------------------------------
// Recursive `anyApi` Proxy
// ---------------------------------------------------------------------------

function formatProxyPath(segments: readonly string[]): string {
  if (segments.length === 0) return "";
  if (segments.length === 1) return segments[0]!;
  const modulePath = segments.slice(0, -1).join("/");
  const exportName = segments[segments.length - 1]!;
  return `${modulePath}:${exportName}`;
}

const NODE_INSPECT_CUSTOM = Symbol.for("nodejs.util.inspect.custom");

function createApiProxy(segments: readonly string[]): AnyApi {
  const path = formatProxyPath(segments);
  const isRef = segments.length >= 2;
  const target: Record<PropertyKey, unknown> = {};

  return new Proxy(target, {
    get(_target, prop) {
      if (prop === FUNCTION_REF_SYMBOL) {
        return isRef ? true : undefined;
      }
      if (prop === "_path") {
        return path;
      }
      if (prop === "then" || prop === "catch" || prop === "finally") {
        return undefined;
      }
      if (
        prop === "$$typeof" ||
        prop === "__esModule" ||
        prop === "asymmetricMatch" ||
        prop === "nodeType" ||
        prop === "constructor"
      ) {
        return undefined;
      }
      if (prop === "toJSON") {
        return () => path;
      }
      if (prop === "toString" || prop === Symbol.toPrimitive) {
        return () => path;
      }
      if (prop === Symbol.toStringTag) {
        return "AndromedusFunctionReference";
      }
      if (prop === "inspect" || prop === NODE_INSPECT_CUSTOM) {
        return () => `FunctionReference(${path || "<root>"})`;
      }
      if (typeof prop === "symbol") {
        return undefined;
      }
      return createApiProxy([...segments, prop]);
    },
    has(_target, prop) {
      if (prop === FUNCTION_REF_SYMBOL) return isRef;
      if (prop === "_path") return isRef;
      return false;
    },
  }) as unknown as AnyApi;
}

export type AnyApi = Record<string, any>;

export const anyApi: AnyApi = createApiProxy([]);

// ---------------------------------------------------------------------------
// Module API & visibility filtering types
// ---------------------------------------------------------------------------

export type RegisteredFunctionToReference<Fn> =
  Fn extends RegisteredFunction<infer Kind, infer Vis, infer Args, infer Return>
    ? Fn extends { readonly computeCpuMs: number }
      ? ComputeReference<Args, Return, Vis>
      : FunctionReference<Kind, Vis, Args, Return>
    : never;

type ModuleExportsToRefs<Mod> = {
  [K in keyof Mod as RegisteredFunctionToReference<Mod[K]> extends never
    ? never
    : K]: RegisteredFunctionToReference<Mod[K]>;
};

type ExpandModulePath<Path extends string, Value> =
  Path extends `${infer Head}/${infer Tail}`
    ? { [K in Head]: ExpandModulePath<Tail, Value> }
    : { [K in Path]: Value };

type UnionToIntersection<U> = (U extends any ? (k: U) => void : never) extends (
  k: infer I,
) => void
  ? I
  : never;

type MergeApiTree<T> =
  T extends FunctionReference<any, any, any, any>
    ? T
    : T extends Record<string, any>
      ? { [K in keyof T]: MergeApiTree<T[K]> }
      : T;

export type ApiFromModules<
  Modules extends Record<string, Record<string, unknown>>,
> = MergeApiTree<
  UnionToIntersection<
    {
      [K in keyof Modules & string]: ExpandModulePath<
        K,
        ModuleExportsToRefs<Modules[K]>
      >;
    }[keyof Modules & string]
  >
>;

type FilterApiBranch<T, Vis extends FunctionVisibility> =
  T extends FunctionReference<any, infer V, any, any>
    ? V extends Vis
      ? T
      : never
    : T extends Record<string, any>
      ? {
          [K in keyof T as FilterApiBranch<T[K], Vis> extends never
            ? never
            : keyof FilterApiBranch<T[K], Vis> extends never
              ? never
              : K]: FilterApiBranch<T[K], Vis>;
        }
      : never;

export type FilterApi<Api, Visibility extends FunctionVisibility> = FilterApiBranch<
  Api,
  Visibility
>;

// ---------------------------------------------------------------------------
// Query AST: IndexRangeBuilder, FilterBuilder, FilterExpression
// ---------------------------------------------------------------------------

export type IndexRangeOp =
  | { readonly op: "eq"; readonly field: string; readonly value: unknown }
  | { readonly op: "gt"; readonly field: string; readonly value: unknown }
  | { readonly op: "gte"; readonly field: string; readonly value: unknown }
  | { readonly op: "lt"; readonly field: string; readonly value: unknown }
  | { readonly op: "lte"; readonly field: string; readonly value: unknown };

export interface IndexRangeBuilder<TField extends string = string> {
  readonly clauses: readonly IndexRangeOp[];
  eq(field: TField, value: unknown): IndexRangeBuilder<TField>;
  gt(field: TField, value: unknown): IndexRangeBuilder<TField>;
  gte(field: TField, value: unknown): IndexRangeBuilder<TField>;
  lt(field: TField, value: unknown): IndexRangeBuilder<TField>;
  lte(field: TField, value: unknown): IndexRangeBuilder<TField>;
}

export function createIndexRangeBuilder(
  clauses: readonly IndexRangeOp[] = [],
): IndexRangeBuilder {
  const frozen = Object.freeze([...clauses]);
  return Object.freeze({
    clauses: frozen,
    eq: (field: string, value: unknown) =>
      createIndexRangeBuilder([...frozen, { op: "eq", field, value }]),
    gt: (field: string, value: unknown) =>
      createIndexRangeBuilder([...frozen, { op: "gt", field, value }]),
    gte: (field: string, value: unknown) =>
      createIndexRangeBuilder([...frozen, { op: "gte", field, value }]),
    lt: (field: string, value: unknown) =>
      createIndexRangeBuilder([...frozen, { op: "lt", field, value }]),
    lte: (field: string, value: unknown) =>
      createIndexRangeBuilder([...frozen, { op: "lte", field, value }]),
  });
}

export type SearchQueryClause =
  | { readonly op: "search"; readonly field: string; readonly query: string }
  | { readonly op: "eq"; readonly field: string; readonly value: unknown };

export interface SearchQueryBuilder {
  readonly clauses: readonly SearchQueryClause[];
  readonly searchField?: string;
  readonly searchQuery?: string;
  readonly filters: Readonly<Record<string, unknown>>;
  search(field: string, query: string): SearchQueryBuilder;
  eq(field: string, value: unknown): SearchQueryBuilder;
}

export function createSearchQueryBuilder(
  clauses: readonly SearchQueryClause[] = [],
): SearchQueryBuilder {
  const frozen = Object.freeze([...clauses]);
  let searchField: string | undefined;
  let searchQuery: string | undefined;
  const filters: Record<string, unknown> = {};

  for (const clause of frozen) {
    if (clause.op === "search") {
      searchField = clause.field;
      searchQuery = clause.query;
    } else if (clause.op === "eq") {
      filters[clause.field] = clause.value;
    }
  }

  return Object.freeze({
    clauses: frozen,
    ...(searchField !== undefined ? { searchField } : {}),
    ...(searchQuery !== undefined ? { searchQuery } : {}),
    filters: Object.freeze(filters),
    search: (field: string, query: string) =>
      createSearchQueryBuilder([...frozen, { op: "search", field, query }]),
    eq: (field: string, value: unknown) =>
      createSearchQueryBuilder([...frozen, { op: "eq", field, value }]),
  });
}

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

export interface FilterBuilder {
  field(path: string): FilterValueExpr;
  literal(value: unknown): FilterValueExpr;
  eq(left: FilterValueExpr | string, right: unknown): FilterExpression;
  neq(left: FilterValueExpr | string, right: unknown): FilterExpression;
  gt(left: FilterValueExpr | string, right: unknown): FilterExpression;
  gte(left: FilterValueExpr | string, right: unknown): FilterExpression;
  lt(left: FilterValueExpr | string, right: unknown): FilterExpression;
  lte(left: FilterValueExpr | string, right: unknown): FilterExpression;
  in(left: FilterValueExpr | string, values: readonly unknown[]): FilterExpression;
  contains(left: FilterValueExpr | string, value: string): FilterExpression;
  startsWith(left: FilterValueExpr | string, value: string): FilterExpression;
  isNull(expr: FilterValueExpr | string): FilterExpression;
  isNotNull(expr: FilterValueExpr | string): FilterExpression;
  and(...clauses: FilterExpression[]): FilterExpression;
  or(...clauses: FilterExpression[]): FilterExpression;
  not(expr: FilterExpression): FilterExpression;
}

function isFilterValueExpr(value: unknown): value is FilterValueExpr {
  if (typeof value !== "object" || value === null) return false;
  const obj = value as Record<string, unknown>;
  if (obj.type === "field" && typeof obj.path === "string" && Object.keys(obj).length === 2) {
    return true;
  }
  if (obj.type === "literal" && "value" in obj && Object.keys(obj).length === 2) {
    return true;
  }
  return false;
}

function toFieldExpr(expr: FilterValueExpr | string): FilterValueExpr {
  if (typeof expr === "string") {
    return { type: "field", path: expr };
  }
  return expr;
}

function toRightExpr(value: unknown): FilterValueExpr {
  if (isFilterValueExpr(value)) {
    return value;
  }
  return { type: "literal", value };
}

export function createFilterBuilder(): FilterBuilder {
  const builder: FilterBuilder = {
    field: (path: string): FilterValueExpr => ({ type: "field", path }),
    literal: (value: unknown): FilterValueExpr => ({ type: "literal", value }),
    eq: (left, right) => ({
      type: "eq",
      left: toFieldExpr(left),
      right: toRightExpr(right),
    }),
    neq: (left, right) => ({
      type: "neq",
      left: toFieldExpr(left),
      right: toRightExpr(right),
    }),
    gt: (left, right) => ({
      type: "gt",
      left: toFieldExpr(left),
      right: toRightExpr(right),
    }),
    gte: (left, right) => ({
      type: "gte",
      left: toFieldExpr(left),
      right: toRightExpr(right),
    }),
    lt: (left, right) => ({
      type: "lt",
      left: toFieldExpr(left),
      right: toRightExpr(right),
    }),
    lte: (left, right) => ({
      type: "lte",
      left: toFieldExpr(left),
      right: toRightExpr(right),
    }),
    in: (left, values) => ({
      type: "in",
      left: toFieldExpr(left),
      values: [...values],
    }),
    contains: (left, value) => ({
      type: "contains",
      left: toFieldExpr(left),
      value,
    }),
    startsWith: (left, value) => ({
      type: "startsWith",
      left: toFieldExpr(left),
      value,
    }),
    isNull: (expr) => ({
      type: "isNull",
      expr: toFieldExpr(expr),
    }),
    isNotNull: (expr) => ({
      type: "isNotNull",
      expr: toFieldExpr(expr),
    }),
    and: (...clauses) => ({
      type: "and",
      clauses,
    }),
    or: (...clauses) => ({
      type: "or",
      clauses,
    }),
    not: (expr) => ({
      type: "not",
      expr,
    }),
  };
  return Object.freeze(builder);
}

// ---------------------------------------------------------------------------
// DatabaseReader, DatabaseWriter & TableQueryBuilder
// ---------------------------------------------------------------------------

export interface PaginateOptions {
  limit: number;
  cursor?: string | null;
}

export interface PaginateResult<TDoc> {
  items: TDoc[];
  nextCursor: string | null;
  isDone: boolean;
}

export interface AggregateSpec<TDoc extends Record<string, unknown> = Record<string, unknown>> {
  count?: true;
  sum?: keyof TDoc & string;
  avg?: keyof TDoc & string;
  min?: keyof TDoc & string;
  max?: keyof TDoc & string;
}

export interface AggregateResult {
  count?: number;
  sum?: number | null;
  avg?: number | null;
  min?: number | string | null;
  max?: number | string | null;
}

export interface AppErrorOptions {
  code?: LiveErrorCode;
  data?: unknown;
  cause?: unknown;
}

/**
 * Structured application error explicitly surfaced to function callers.
 * Plain `Error` exceptions remain redacted in hosted execution so internal
 * stack details or secrets cannot leak; throw `AppError` when the message
 * and optional structured `data` payload are intended for the caller.
 */
export class AppError<TData = unknown> extends Error {
  readonly __andromedusAppError = true as const;
  readonly code: LiveErrorCode;
  readonly data?: TData;

  constructor(message: string, options?: AppErrorOptions);
  constructor(data: TData, options?: AppErrorOptions);
  constructor(messageOrData: string | TData, options?: AppErrorOptions) {
    const isString = typeof messageOrData === "string";
    const message = isString
      ? messageOrData
      : typeof messageOrData === "object" &&
          messageOrData !== null &&
          "message" in messageOrData &&
          typeof (messageOrData as { message?: unknown }).message === "string"
        ? (messageOrData as { message: string }).message
        : "Application error";
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = "AppError";
    this.code = options?.code ?? "invalid";
    if (isString) {
      if (options && "data" in options && options.data !== undefined) {
        this.data = options.data as TData;
      }
    } else {
      this.data = messageOrData;
    }
  }
}

export function isAppError(value: unknown): value is AppError {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as { __andromedusAppError?: unknown }).__andromedusAppError === true
  );
}

type IndexFieldNames<
  TIndexes extends Record<string, readonly string[]>,
  Idx extends string,
> = Idx extends "by_id"
  ? "_id"
  : Idx extends "by_creation_time"
    ? "_creationTime"
    : Idx extends keyof TIndexes
      ? TIndexes[Idx] extends readonly (infer F extends string)[]
        ? F | "_creationTime"
        : string
      : string;

export interface TableQueryBuilder<
  TDoc extends Record<string, unknown>,
  TIndexes extends Record<string, readonly string[]> = Record<string, readonly string[]>,
> {
  withIndex<Idx extends (keyof TIndexes & string) | "by_id" | "by_creation_time">(
    indexName: Idx,
    range?: (
      q: IndexRangeBuilder<IndexFieldNames<TIndexes, Idx>>,
    ) => IndexRangeBuilder<IndexFieldNames<TIndexes, Idx>>,
  ): TableQueryBuilder<TDoc, TIndexes>;
  withSearchIndex(
    indexName: string,
    query: (q: SearchQueryBuilder) => SearchQueryBuilder,
  ): TableQueryBuilder<TDoc, TIndexes>;
  filter(predicate: (q: FilterBuilder) => FilterExpression): TableQueryBuilder<TDoc, TIndexes>;
  where(match: Partial<TDoc>): TableQueryBuilder<TDoc, TIndexes>;
  order(direction: "asc" | "desc", field?: keyof TDoc & string): TableQueryBuilder<TDoc, TIndexes>;
  take(n: number): Promise<TDoc[]>;
  first(): Promise<TDoc | null>;
  unique(): Promise<TDoc | null>;
  collect(): Promise<TDoc[]>;
  count(): Promise<number>;
  aggregate(spec: AggregateSpec<TDoc>): Promise<AggregateResult>;
  paginate(opts: PaginateOptions): Promise<PaginateResult<TDoc>>;
}

export interface DatabaseReader<DM extends GenericDataModel = GenericDataModel> {
  get<T extends TableNamesInDataModel<DM>>(
    table: T,
    id: Id<T> | string,
  ): Promise<Doc<DM, T> | null>;
  query<T extends TableNamesInDataModel<DM>>(
    table: T,
  ): TableQueryBuilder<Doc<DM, T>, DM[T]["indexes"]>;
  vectorSearch<T extends TableNamesInDataModel<DM>>(
    table: T,
    indexName: string,
    opts: VectorSearchOptions,
  ): Promise<Array<VectorSearchHit<Doc<DM, T>>>>;
  sql<Row extends Record<string, unknown> = Record<string, unknown>>(
    statement: string,
    params?: readonly unknown[],
  ): Promise<Row[]>;
}

export interface DatabaseWriter<DM extends GenericDataModel = GenericDataModel>
  extends DatabaseReader<DM> {
  insert<T extends TableNamesInDataModel<DM>>(
    table: T,
    value: Omit<Doc<DM, T>, "_id" | "_creationTime"> & { _id?: Id<T> | string },
  ): Promise<Id<T>>;
  patch<T extends TableNamesInDataModel<DM>>(
    table: T,
    id: Id<T> | string,
    value: Partial<Omit<Doc<DM, T>, "_id" | "_creationTime">>,
  ): Promise<void>;
  replace<T extends TableNamesInDataModel<DM>>(
    table: T,
    id: Id<T> | string,
    value: Omit<Doc<DM, T>, "_id" | "_creationTime">,
  ): Promise<void>;
  delete<T extends TableNamesInDataModel<DM>>(
    table: T,
    id: Id<T> | string,
  ): Promise<boolean>;
}

// ---------------------------------------------------------------------------
// Function execution contexts
// ---------------------------------------------------------------------------

export interface FunctionAuthCtx {
  getUser(): LiveUser | null;
  requireUser(): LiveUser;
}

export function createFunctionAuthCtx(user: LiveUser | null): FunctionAuthCtx {
  return {
    getUser: () => user,
    requireUser() {
      if (!user) {
        throw new AppError("Authentication required.", { code: "unauthorized" });
      }
      return user;
    },
  };
}

export interface FunctionStateCtx {
  get<T = unknown>(
    key: string,
    opts?: LiveRoutingOptions,
  ): Promise<LiveStateEntry<T> | null>;
  set<T = unknown>(
    key: string,
    value: T,
    opts?: StateWriteOptions,
  ): Promise<LiveStateEntry<T>>;
  increment(
    key: string,
    delta?: number,
    opts?: StateWriteOptions,
  ): Promise<LiveStateEntry<number>>;
  delete(key: string, opts?: StateDeleteOptions): Promise<{ deleted: boolean }>;
  list<T = unknown>(
    prefix?: string,
    opts?: { limit?: number } & LiveRoutingOptions,
  ): Promise<LiveStateEntry<T>[]>;
  rateLimit(
    key: string,
    opts: { limit: number; windowMs: number } & LiveRoutingOptions,
  ): Promise<RateLimitResult>;
  appendLog<T = unknown>(
    key: string,
    item: T,
    opts?: AppendLogOptions,
  ): Promise<StateLogEntry<T>>;
  getLog<T = unknown>(
    key: string,
    opts?: { limit?: number } & LiveRoutingOptions,
  ): Promise<StateLogEntry<T>[]>;
}

export interface FunctionLiveCtx {
  publish<T = unknown>(
    topic: string,
    input: PublishInput<T>,
    opts?: LiveRoutingOptions,
  ): Promise<PublishResult>;
  invalidate(
    topics: string | string[],
    opts?: LiveRoutingOptions,
  ): Promise<InvalidateResult>;
  presence<T = Record<string, unknown>>(
    topic: string,
    opts?: LiveRoutingOptions,
  ): Promise<LivePresencePeer<T>[]>;
}

type OptionalArgsTuple<Args> =
  Record<string, never> extends Args ? [args?: Args] : [args: Args];

export interface FunctionSchedulerCtx {
  runAfter<Ref extends FunctionReference<"mutation" | "action", any, any, any>>(
    delayMs: number,
    fnRef: Ref,
    ...rest: [args?: FunctionArgs<Ref>, opts?: ScheduleOptions]
  ): Promise<ScheduledJob>;
  runAfter(
    delayMs: number,
    fnPath: string,
    args?: Record<string, unknown>,
    opts?: ScheduleOptions,
  ): Promise<ScheduledJob>;
  runAt<Ref extends FunctionReference<"mutation" | "action", any, any, any>>(
    when: Date | number,
    fnRef: Ref,
    ...rest: [args?: FunctionArgs<Ref>, opts?: ScheduleOptions]
  ): Promise<ScheduledJob>;
  runAt(
    when: Date | number,
    fnPath: string,
    args?: Record<string, unknown>,
    opts?: ScheduleOptions,
  ): Promise<ScheduledJob>;
  cancel(id: string, opts?: LiveRoutingOptions): Promise<{ canceled: boolean }>;
}

export interface FunctionQueuesCtx {
  send<T = unknown>(
    queueName: string,
    body: T,
    opts?: QueueSendOptions,
  ): Promise<{ id: string; deduplicated: boolean }>;
  sendBatch<T = unknown>(
    queueName: string,
    items: Array<QueueBatchItem<T>>,
    opts?: QueueSendBatchOptions,
  ): Promise<{ ids: string[]; deduplicated: number }>;
}

export interface FunctionWorkflowsCtx {
  create<Params = unknown>(
    name: string,
    opts?: WorkflowCreateOptions<Params>,
  ): Promise<WorkflowInstanceStatus>;
  get<Params = unknown, Output = unknown>(
    id: string,
    opts?: LiveRoutingOptions,
  ): Promise<WorkflowInstanceDetail<Params, Output> | null>;
  sendEvent(
    id: string,
    event: { type: string; payload?: unknown },
    opts?: LiveRoutingOptions,
  ): Promise<{ accepted: boolean }>;
}

export interface FunctionStorageReader {
  getUrl(storageId: string, opts?: { expiresInSeconds?: number }): Promise<string | null>;
  getMetadata(storageId: string): Promise<StorageFileMetadata | null>;
  list(opts?: { limit?: number; prefix?: string }): Promise<StorageFileMetadata[]>;
}

export interface FunctionStorageWriter extends FunctionStorageReader {
  generateUploadUrl(opts?: {
    contentType?: string;
    maxBytes?: number;
    access?: StorageAccess;
    metadata?: Record<string, unknown>;
    expiresInSeconds?: number;
  }): Promise<StorageUploadUrlResult>;
  delete(storageId: string): Promise<boolean>;
}

export interface FunctionStorageActionCtx extends FunctionStorageWriter {
  store(
    data: Uint8Array | ArrayBuffer | string | Blob,
    opts?: {
      contentType?: string;
      access?: StorageAccess;
      metadata?: Record<string, unknown>;
    },
  ): Promise<StorageFileMetadata>;
  get(storageId: string): Promise<{ bytes: Uint8Array; metadata: StorageFileMetadata } | null>;
  createMultipartUpload(opts: {
    contentType: string;
    access?: StorageAccess;
    metadata?: Record<string, unknown>;
  }): Promise<MultipartUploadInit>;
  uploadPart(
    uploadId: string,
    partNumber: number,
    data: Uint8Array | ArrayBuffer,
  ): Promise<MultipartPartResult>;
  completeMultipartUpload(
    uploadId: string,
    parts: ReadonlyArray<{ partNumber: number; etag: string }>,
  ): Promise<StorageFileMetadata>;
  abortMultipartUpload(uploadId: string): Promise<boolean>;
}

export interface BaseFunctionCtx {
  auth: FunctionAuthCtx;
  state: FunctionStateCtx;
  live: FunctionLiveCtx;
  scheduler: FunctionSchedulerCtx;
  queues: FunctionQueuesCtx;
  workflows: FunctionWorkflowsCtx;
  env: Record<string, string | undefined>;
}

export interface QueryCtx<DM extends GenericDataModel = GenericDataModel>
  extends BaseFunctionCtx {
  db: DatabaseReader<DM>;
  storage: FunctionStorageReader;
}

export interface MutationCtx<DM extends GenericDataModel = GenericDataModel>
  extends BaseFunctionCtx {
  db: DatabaseWriter<DM>;
  storage: FunctionStorageWriter;
}

interface SharedActionCtx extends BaseFunctionCtx {
  /** Requires an operator grant. Use a stable key across retries. */
  ai: { generate(input: { model: string; prompt: string; idempotencyKey: string }): Promise<string> };
  email: {
    send(input: { to: string; subject: string; text: string; idempotencyKey: string }): Promise<string>;
  };
  storage: FunctionStorageActionCtx;
  runQuery<Ref extends FunctionReference<"query", any, any, any>>(
    ref: Ref,
    ...args: OptionalArgsTuple<FunctionArgs<Ref>>
  ): Promise<FunctionReturnType<Ref>>;
  runMutation<Ref extends FunctionReference<"mutation", any, any, any>>(
    ref: Ref,
    ...args: OptionalArgsTuple<FunctionArgs<Ref>>
  ): Promise<FunctionReturnType<Ref>>;
  runAction<Ref extends FunctionReference<"action", any, any, any>>(
    ref: Ref,
    ...args: OptionalArgsTuple<FunctionArgs<Ref>>
  ): Promise<FunctionReturnType<Ref>>;
  fetch: typeof fetch;
}

export interface ActionCtx extends SharedActionCtx {
  /** Await an isolated calculation as the action's caller, including private handlers. */
  runCompute<Ref extends ComputeReference<any, any, FunctionVisibility>>(
    ref: Ref,
    ...args: OptionalArgsTuple<FunctionArgs<Ref>>
  ): Promise<FunctionReturnType<Ref>>;
}

export interface HttpActionCtx extends SharedActionCtx {
  params: Record<string, string>;
}

export interface ComputeCtx {
  readonly userId: string | null;
  /** Report integer completion percentages. The runtime marks final completion. */
  progress(percent: number): Promise<void>;
}

export type ComputeReference<Args = any, Return = any, Visibility extends FunctionVisibility = "public"> =
  FunctionReference<"action", Visibility, Args, Return> & { readonly _compute: true };

// ---------------------------------------------------------------------------
// Registered function, HTTP action, queue, and workflow artifacts
// ---------------------------------------------------------------------------

export type QueryCacheDuration = `${number}s` | `${number}m`;

export type QueryCacheSpec =
  | QueryCacheDuration
  | {
      ttl: QueryCacheDuration;
      swr?: QueryCacheDuration;
    };

export interface QueryEdgeCacheConfig {
  readonly ttlSec: number;
  readonly swrSec?: number;
}

export interface RegisteredFunction<
  Kind extends FunctionKind = FunctionKind,
  Visibility extends FunctionVisibility = FunctionVisibility,
  Args = any,
  Return = any,
> {
  readonly [REGISTERED_FN_SYMBOL]: true;
  readonly kind: Kind;
  readonly visibility: Visibility;
  /** Present only for handlers that require the isolated compute executor. */
  readonly computeCpuMs?: number;
  /** Opt-in regional edge Cache API settings for unauthenticated public queries. */
  readonly edgeCache?: QueryEdgeCacheConfig;
  readonly argsValidator: ArgsValidator | undefined;
  readonly returnsValidator:
    | Validator<any, any>
    | StandardSchemaV1<any, any>
    | undefined;
  readonly argsSchemaJson: Record<string, unknown>;
  readonly returnsSchemaJson?: Record<string, unknown>;
  readonly handler: (ctx: any, args: Args) => Promise<Return> | Return;
  readonly _args?: Args;
  readonly _return?: Return;
}

export type HttpActionHandler = (
  ctx: HttpActionCtx,
  request: Request,
) => Promise<Response> | Response;

export interface RegisteredHttpAction {
  readonly [REGISTERED_FN_SYMBOL]: true;
  readonly kind: "httpAction";
  readonly visibility: "public";
  readonly argsValidator: undefined;
  readonly returnsValidator: undefined;
  readonly argsSchemaJson: Record<string, unknown>;
  readonly handler: HttpActionHandler;
}

export interface QueueMessage<T = unknown> {
  id: string;
  body: T;
  attempts: number;
  timestamp: number;
}

export interface QueueDefinitionConfig<
  BodyValidator extends Validator<any, any> | StandardSchemaV1<any, any> | undefined =
    undefined,
  Body = BodyValidator extends undefined
    ? unknown
    : Infer<Exclude<BodyValidator, undefined>>,
> {
  name?: string;
  body?: BodyValidator;
  maxRetries?: number;
  maxBatchSize?: number;
  backoff?: BackoffStrategy;
  deadLetterQueue?: string;
  handler: (ctx: SharedActionCtx, message: QueueMessage<Body>) => Promise<void> | void;
}

export interface RegisteredQueue<Body = any> {
  readonly [REGISTERED_FN_SYMBOL]: true;
  readonly kind: "queue";
  readonly visibility: "internal";
  readonly name?: string;
  readonly argsValidator: Validator<any, any> | StandardSchemaV1<any, any> | undefined;
  readonly returnsValidator: undefined;
  readonly argsSchemaJson: Record<string, unknown>;
  readonly maxRetries?: number;
  readonly maxBatchSize?: number;
  readonly backoff?: BackoffStrategy;
  readonly deadLetterQueue?: string;
  readonly handler: (ctx: SharedActionCtx, message: QueueMessage<Body>) => Promise<void> | void;
}

export interface WorkflowStepRetryOptions {
  limit: number;
  delayMs?: number;
  backoff?: BackoffStrategy;
}

export interface WorkflowStepCtx {
  /** Hosted only. Acknowledges enqueue, not completion. Use key for consumer deduplication. */
  sendToShard(
    name: string,
    target: { queue: string; shardKey: string; body: unknown },
  ): Promise<{ id: string; hub: string; key: string }>;
  do<T>(
    name: string,
    fn: () => Promise<T> | T,
    opts?: { retries?: WorkflowStepRetryOptions; timeoutMs?: number },
  ): Promise<T>;
  sleep(name: string, durationMs: number): Promise<void>;
  sleepUntil(name: string, timestamp: Date | number): Promise<void>;
  waitForEvent<T = unknown>(name: string, opts: { type: string; timeoutMs?: number }): Promise<T>;
  dispatchExternal<T = unknown>(name: string, options: WorkflowExternalStepOptions): Promise<T>;
}

export interface WorkflowRunCtx extends SharedActionCtx {
  instanceId: string;
  step: WorkflowStepCtx;
}

export interface WorkflowDefinitionConfig<
  ParamsValidator extends ArgsValidator | undefined = undefined,
  Output = unknown,
  Params = ParamsValidator extends undefined
    ? Record<string, unknown>
    : Infer<Exclude<ParamsValidator, undefined>>,
> {
  name?: string;
  args?: ParamsValidator;
  returns?: Validator<Output, any> | StandardSchemaV1<any, Output>;
  handler: (ctx: WorkflowRunCtx, params: Params) => Promise<Output> | Output;
}

export interface RegisteredWorkflow<Params = any, Return = any> {
  readonly [REGISTERED_FN_SYMBOL]: true;
  readonly kind: "workflow";
  readonly visibility: "internal";
  readonly name?: string;
  readonly argsValidator: ArgsValidator | undefined;
  readonly returnsValidator:
    | Validator<any, any>
    | StandardSchemaV1<any, any>
    | undefined;
  readonly argsSchemaJson: Record<string, unknown>;
  readonly returnsSchemaJson?: Record<string, unknown>;
  readonly handler: (ctx: WorkflowRunCtx, params: Params) => Promise<Return> | Return;
}

// ---------------------------------------------------------------------------
// Type guards for registered artifacts
// ---------------------------------------------------------------------------

export function isRegisteredArtifact(
  value: unknown,
): value is
  | RegisteredFunction<any, any, any, any>
  | RegisteredHttpAction
  | RegisteredQueue<any>
  | RegisteredWorkflow<any, any>
  | CronRegistry
  | HttpRouter {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<PropertyKey, unknown>)[REGISTERED_FN_SYMBOL] === true
  );
}

export function isRegisteredFunction(
  value: unknown,
): value is RegisteredFunction<any, any, any, any> {
  if (!isRegisteredArtifact(value)) return false;
  return value.kind === "query" || value.kind === "mutation" || value.kind === "action";
}

export function isRegisteredHttpAction(
  value: unknown,
): value is RegisteredHttpAction {
  return isRegisteredArtifact(value) && value.kind === "httpAction";
}

export function isRegisteredQueue(value: unknown): value is RegisteredQueue<any> {
  return isRegisteredArtifact(value) && value.kind === "queue";
}

export function isRegisteredWorkflow(
  value: unknown,
): value is RegisteredWorkflow<any, any> {
  return isRegisteredArtifact(value) && value.kind === "workflow";
}

export function isCronRegistry(value: unknown): value is CronRegistry {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<PropertyKey, unknown>)[CRON_REGISTRY_SYMBOL] === true
  );
}

export function isHttpRouter(value: unknown): value is HttpRouter {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<PropertyKey, unknown>)[HTTP_ROUTER_SYMBOL] === true
  );
}

// ---------------------------------------------------------------------------
// Function builder factory
// ---------------------------------------------------------------------------

export interface FunctionBuilder<
  Ctx,
  Kind extends FunctionKind,
  Visibility extends FunctionVisibility,
> {
  <ArgsVal extends ArgsValidator, Output>(config: {
    args: ArgsVal;
    returns?: Validator<Output, any> | StandardSchemaV1<any, Output>;
    cache?: Kind extends "query" ? (Visibility extends "public" ? QueryCacheSpec : never) : never;
    handler: (ctx: Ctx, args: Infer<ArgsVal>) => Promise<Output> | Output;
  }): RegisteredFunction<Kind, Visibility, Infer<ArgsVal>, Awaited<Output>>;

  <Output>(config: {
    args?: undefined;
    returns?: Validator<Output, any> | StandardSchemaV1<any, Output>;
    cache?: Kind extends "query" ? (Visibility extends "public" ? QueryCacheSpec : never) : never;
    handler: (ctx: Ctx, args: Record<string, never>) => Promise<Output> | Output;
  }): RegisteredFunction<Kind, Visibility, Record<string, never>, Awaited<Output>>;

  <Output>(
    handler: (ctx: Ctx, args: Record<string, never>) => Promise<Output> | Output,
  ): RegisteredFunction<Kind, Visibility, Record<string, never>, Awaited<Output>>;
}

function parseCacheSeconds(raw: unknown, label: string, minSec: number, maxSec: number): number {
  const match = typeof raw === "string" && /^([0-9]{1,6})(s|m)$/.exec(raw.trim());
  const seconds = match ? Number(match[1]) * (match[2] === "m" ? 60 : 1) : NaN;
  if (!Number.isInteger(seconds) || seconds < minSec || seconds > maxSec) {
    throw new AndromedusError(
      "invalid",
      `query() cache ${label} must be whole seconds or minutes between ${minSec}s and ${maxSec}s.`,
    );
  }
  return seconds;
}

function parseQueryCache(spec: QueryCacheSpec): QueryEdgeCacheConfig {
  if (typeof spec === "string") {
    return Object.freeze({ ttlSec: parseCacheSeconds(spec, "ttl", 1, 3_600) });
  }
  if (!spec || typeof spec !== "object" || Array.isArray(spec)) {
    throw new AndromedusError("invalid", 'query() cache must be a duration string (e.g. "5s") or { ttl, swr? }.');
  }
  const ttlSec = parseCacheSeconds(spec.ttl, "ttl", 1, 3_600);
  const swrSec = spec.swr !== undefined ? parseCacheSeconds(spec.swr, "swr", 0, 86_400) : undefined;
  return Object.freeze({ ttlSec, ...(swrSec !== undefined && swrSec > 0 ? { swrSec } : {}) });
}

function makeFunctionBuilder<
  Ctx,
  Kind extends FunctionKind,
  Visibility extends FunctionVisibility,
>(kind: Kind, visibility: Visibility): FunctionBuilder<Ctx, Kind, Visibility> {
  return ((
    configOrHandler:
      | {
          args?: ArgsValidator;
          returns?: Validator<any, any> | StandardSchemaV1<any, any>;
          cache?: QueryCacheSpec;
          handler: (ctx: Ctx, args: any) => any;
        }
      | ((ctx: Ctx, args: any) => any),
  ) => {
    const config =
      typeof configOrHandler === "function"
        ? { handler: configOrHandler }
        : configOrHandler;

    if (!config || typeof config.handler !== "function") {
      throw new AndromedusError(
        "invalid",
        `${visibility === "internal" ? `internal${capitalize(kind)}` : kind}() requires a \`handler\` function.`,
      );
    }

    let edgeCache: QueryEdgeCacheConfig | undefined;
    if (config.cache !== undefined) {
      if (kind !== "query" || visibility !== "public") {
        throw new AndromedusError("invalid", "Edge `cache` is only supported on public query() handlers.");
      }
      edgeCache = parseQueryCache(config.cache);
    }

    const argsValidator = config.args;
    const returnsValidator = config.returns;
    const argsSchemaJson = validatorToJsonSchema(argsValidator);
    const returnsSchemaJson =
      returnsValidator !== undefined
        ? validatorToJsonSchema(returnsValidator)
        : undefined;

    return Object.freeze({
      [REGISTERED_FN_SYMBOL]: true as const,
      kind,
      visibility,
      ...(edgeCache !== undefined ? { edgeCache } : {}),
      argsValidator,
      returnsValidator,
      argsSchemaJson,
      ...(returnsSchemaJson !== undefined ? { returnsSchemaJson } : {}),
      handler: config.handler,
    });
  }) as FunctionBuilder<Ctx, Kind, Visibility>;
}

function capitalize(str: string): string {
  return str.length > 0 ? str[0]!.toUpperCase() + str.slice(1) : str;
}

function makeComputeBuilder<Visibility extends FunctionVisibility>(visibility: Visibility) {
  const register = makeFunctionBuilder<ComputeCtx, "action", Visibility>("action", visibility);
  return function defineCompute<ArgsVal extends ArgsValidator = Record<string, never>, Output = unknown>(config: {
    cpu: `${number}ms` | `${number}s`;
    args?: ArgsVal;
    returns?: Validator<Output, any> | StandardSchemaV1<any, Output>;
    handler: (ctx: ComputeCtx, args: Infer<ArgsVal>) => Promise<Output> | Output;
  }): RegisteredFunction<"action", Visibility, Infer<ArgsVal>, Awaited<Output>> & { readonly computeCpuMs: number } {
    const match = typeof config?.cpu === "string" && /^([1-9]\d{0,4})(ms|s)$/.exec(config.cpu);
    const computeCpuMs = match ? Number(match[1]) * (match[2] === "s" ? 1000 : 1) : 0;
    if (!computeCpuMs || computeCpuMs > 30_000) {
      throw new AndromedusError("invalid", 'compute() requires whole milliseconds or seconds from "1ms" to "30s".');
    }
    const registered = register<ArgsVal, Output>({ ...config, args: config.args as ArgsVal });
    return Object.freeze({ ...registered, computeCpuMs });
  };
}

/** An isolated calculation with an explicit, per-attempt CPU budget. */
export const compute = makeComputeBuilder("public");
/** An isolated calculation callable by backend actions and server keys. */
export const internalCompute = makeComputeBuilder("internal");

export function httpAction(
  handlerOrConfig: HttpActionHandler | { handler: HttpActionHandler },
): RegisteredHttpAction {
  const handler =
    typeof handlerOrConfig === "function"
      ? handlerOrConfig
      : handlerOrConfig?.handler;
  if (typeof handler !== "function") {
    throw new AndromedusError(
      "invalid",
      "httpAction() requires a handler function.",
    );
  }
  return Object.freeze({
    [REGISTERED_FN_SYMBOL]: true as const,
    kind: "httpAction" as const,
    visibility: "public" as const,
    argsValidator: undefined,
    returnsValidator: undefined,
    argsSchemaJson: {},
    handler,
  });
}

export function defineQueue<
  BodyValidator extends Validator<any, any> | StandardSchemaV1<any, any> | undefined =
    undefined,
  Body = BodyValidator extends undefined
    ? unknown
    : Infer<Exclude<BodyValidator, undefined>>,
>(
  config: QueueDefinitionConfig<BodyValidator, Body>,
): RegisteredQueue<Body> {
  if (!config || typeof config.handler !== "function") {
    throw new AndromedusError(
      "invalid",
      "defineQueue() requires a `handler` function.",
    );
  }
  const argsSchemaJson =
    config.body !== undefined ? validatorToJsonSchema(config.body) : {};
  return Object.freeze({
    [REGISTERED_FN_SYMBOL]: true as const,
    kind: "queue" as const,
    visibility: "internal" as const,
    ...(config.name !== undefined ? { name: config.name } : {}),
    argsValidator: config.body,
    returnsValidator: undefined,
    argsSchemaJson,
    ...(config.maxRetries !== undefined ? { maxRetries: config.maxRetries } : {}),
    ...(config.maxBatchSize !== undefined ? { maxBatchSize: config.maxBatchSize } : {}),
    ...(config.backoff !== undefined ? { backoff: config.backoff } : {}),
    ...(config.deadLetterQueue !== undefined
      ? { deadLetterQueue: config.deadLetterQueue }
      : {}),
    handler: config.handler,
  });
}

export function defineWorkflow<
  ParamsValidator extends ArgsValidator | undefined = undefined,
  Output = unknown,
  Params = ParamsValidator extends undefined
    ? Record<string, unknown>
    : Infer<Exclude<ParamsValidator, undefined>>,
>(
  config: WorkflowDefinitionConfig<ParamsValidator, Output, Params>,
): RegisteredWorkflow<Params, Awaited<Output>> {
  if (!config || typeof config.handler !== "function") {
    throw new AndromedusError(
      "invalid",
      "defineWorkflow() requires a `handler` function.",
    );
  }
  const argsSchemaJson = validatorToJsonSchema(config.args);
  const returnsSchemaJson =
    config.returns !== undefined ? validatorToJsonSchema(config.returns) : undefined;
  return Object.freeze({
    [REGISTERED_FN_SYMBOL]: true as const,
    kind: "workflow" as const,
    visibility: "internal" as const,
    ...(config.name !== undefined ? { name: config.name } : {}),
    argsValidator: config.args,
    returnsValidator: config.returns,
    argsSchemaJson,
    ...(returnsSchemaJson !== undefined ? { returnsSchemaJson } : {}),
    handler: config.handler as (
      ctx: WorkflowRunCtx,
      params: Params,
    ) => Promise<Awaited<Output>> | Awaited<Output>,
  });
}

export interface FunctionBuilders<DM extends GenericDataModel = GenericDataModel> {
  query: FunctionBuilder<QueryCtx<DM>, "query", "public">;
  mutation: FunctionBuilder<MutationCtx<DM>, "mutation", "public">;
  action: FunctionBuilder<ActionCtx, "action", "public">;
  compute: typeof compute;
  internalCompute: typeof internalCompute;
  httpAction: typeof httpAction;
  internalQuery: FunctionBuilder<QueryCtx<DM>, "query", "internal">;
  internalMutation: FunctionBuilder<MutationCtx<DM>, "mutation", "internal">;
  internalAction: FunctionBuilder<ActionCtx, "action", "internal">;
  defineQueue: typeof defineQueue;
  defineWorkflow: typeof defineWorkflow;
}

export function createFunctionBuilders<
  DM extends GenericDataModel = GenericDataModel,
>(): FunctionBuilders<DM> {
  return {
    query: makeFunctionBuilder<QueryCtx<DM>, "query", "public">("query", "public"),
    mutation: makeFunctionBuilder<MutationCtx<DM>, "mutation", "public">(
      "mutation",
      "public",
    ),
    action: makeFunctionBuilder<ActionCtx, "action", "public">("action", "public"),
    compute,
    internalCompute,
    httpAction,
    internalQuery: makeFunctionBuilder<QueryCtx<DM>, "query", "internal">(
      "query",
      "internal",
    ),
    internalMutation: makeFunctionBuilder<MutationCtx<DM>, "mutation", "internal">(
      "mutation",
      "internal",
    ),
    internalAction: makeFunctionBuilder<ActionCtx, "action", "internal">(
      "action",
      "internal",
    ),
    defineQueue,
    defineWorkflow,
  };
}

const defaultBuilders = createFunctionBuilders<GenericDataModel>();

export const query = defaultBuilders.query;
export const mutation = defaultBuilders.mutation;
export const action = defaultBuilders.action;
export const internalQuery = defaultBuilders.internalQuery;
export const internalMutation = defaultBuilders.internalMutation;
export const internalAction = defaultBuilders.internalAction;

// ---------------------------------------------------------------------------
// Declarative Cron Registry (`cronJobs()`)
// ---------------------------------------------------------------------------

export interface CronIntervalInput {
  seconds?: number;
  minutes?: number;
  hours?: number;
}

export type CronScheduleSpec =
  | {
      readonly type: "interval";
      readonly intervalMs: number;
      readonly seconds?: number;
      readonly minutes?: number;
      readonly hours?: number;
    }
  | {
      readonly type: "hourly";
      readonly minuteUTC: number;
      readonly expression: string;
    }
  | {
      readonly type: "daily";
      readonly hourUTC: number;
      readonly minuteUTC: number;
      readonly expression: string;
    }
  | {
      readonly type: "cron";
      readonly expression: string;
    };

export interface CronJobSpec {
  readonly name: string;
  readonly schedule: CronScheduleSpec;
  readonly functionPath: string;
  readonly args: Record<string, unknown>;
}

export interface CronRegistry {
  readonly [REGISTERED_FN_SYMBOL]: true;
  readonly [CRON_REGISTRY_SYMBOL]: true;
  readonly kind: "crons";
  readonly visibility: "internal";
  interval<Ref extends FunctionReference<"mutation" | "action", any, any, any>>(
    name: string,
    schedule: CronIntervalInput,
    fnRef: Ref | string,
    args?: FunctionArgs<Ref>,
  ): CronRegistry;
  hourly<Ref extends FunctionReference<"mutation" | "action", any, any, any>>(
    name: string,
    schedule: { minuteUTC: number },
    fnRef: Ref | string,
    args?: FunctionArgs<Ref>,
  ): CronRegistry;
  daily<Ref extends FunctionReference<"mutation" | "action", any, any, any>>(
    name: string,
    schedule: { hourUTC: number; minuteUTC: number },
    fnRef: Ref | string,
    args?: FunctionArgs<Ref>,
  ): CronRegistry;
  cron<Ref extends FunctionReference<"mutation" | "action", any, any, any>>(
    name: string,
    expression: string,
    fnRef: Ref | string,
    args?: FunctionArgs<Ref>,
  ): CronRegistry;
  list(): CronJobSpec[];
}

export function cronJobs(): CronRegistry {
  const jobs: CronJobSpec[] = [];
  const names = new Set<string>();

  const register = (
    name: string,
    schedule: CronScheduleSpec,
    fnRef: FunctionReference<"mutation" | "action", any, any, any> | string,
    args?: Record<string, unknown>,
  ): CronRegistry => {
    const trimmedName = typeof name === "string" ? name.trim() : "";
    if (!trimmedName) {
      throw new AndromedusError("invalid", "Cron job name must be a non-empty string.");
    }
    if (names.has(trimmedName)) {
      throw new AndromedusError(
        "invalid",
        `Duplicate cron job name "${trimmedName}".`,
      );
    }
    const functionPath = getFunctionPath(fnRef);
    names.add(trimmedName);
    jobs.push(
      Object.freeze({
        name: trimmedName,
        schedule: Object.freeze(schedule),
        functionPath,
        args: args ? { ...args } : {},
      }),
    );
    return registry;
  };

  const registry: CronRegistry = {
    [REGISTERED_FN_SYMBOL]: true as const,
    [CRON_REGISTRY_SYMBOL]: true as const,
    kind: "crons" as const,
    visibility: "internal" as const,

    interval(name, schedule, fnRef, args) {
      const seconds = schedule.seconds ?? 0;
      const minutes = schedule.minutes ?? 0;
      const hours = schedule.hours ?? 0;
      if (
        !Number.isFinite(seconds) ||
        !Number.isFinite(minutes) ||
        !Number.isFinite(hours) ||
        seconds < 0 ||
        minutes < 0 ||
        hours < 0
      ) {
        throw new AndromedusError(
          "invalid",
          `Cron interval for "${name}" must use non-negative finite numbers.`,
        );
      }
      const intervalMs = Math.round((hours * 3600 + minutes * 60 + seconds) * 1000);
      if (intervalMs <= 0) {
        throw new AndromedusError(
          "invalid",
          `Cron interval for "${name}" must be greater than 0ms.`,
        );
      }
      return register(
        name,
        {
          type: "interval",
          intervalMs,
          ...(schedule.seconds !== undefined ? { seconds: schedule.seconds } : {}),
          ...(schedule.minutes !== undefined ? { minutes: schedule.minutes } : {}),
          ...(schedule.hours !== undefined ? { hours: schedule.hours } : {}),
        },
        fnRef,
        args as Record<string, unknown> | undefined,
      );
    },

    hourly(name, schedule, fnRef, args) {
      const { minuteUTC } = schedule;
      if (!Number.isInteger(minuteUTC) || minuteUTC < 0 || minuteUTC > 59) {
        throw new AndromedusError(
          "invalid",
          `Cron hourly schedule for "${name}" requires integer minuteUTC in 0..59.`,
        );
      }
      return register(
        name,
        {
          type: "hourly",
          minuteUTC,
          expression: `${minuteUTC} * * * *`,
        },
        fnRef,
        args as Record<string, unknown> | undefined,
      );
    },

    daily(name, schedule, fnRef, args) {
      const { hourUTC, minuteUTC } = schedule;
      if (!Number.isInteger(hourUTC) || hourUTC < 0 || hourUTC > 23) {
        throw new AndromedusError(
          "invalid",
          `Cron daily schedule for "${name}" requires integer hourUTC in 0..23.`,
        );
      }
      if (!Number.isInteger(minuteUTC) || minuteUTC < 0 || minuteUTC > 59) {
        throw new AndromedusError(
          "invalid",
          `Cron daily schedule for "${name}" requires integer minuteUTC in 0..59.`,
        );
      }
      return register(
        name,
        {
          type: "daily",
          hourUTC,
          minuteUTC,
          expression: `${minuteUTC} ${hourUTC} * * *`,
        },
        fnRef,
        args as Record<string, unknown> | undefined,
      );
    },

    cron(name, expression, fnRef, args) {
      const cleaned = typeof expression === "string" ? expression.trim() : "";
      const fields = cleaned.split(/\s+/).filter(Boolean);
      if (fields.length !== 5) {
        throw new AndromedusError(
          "invalid",
          `Cron expression "${expression}" for "${name}" must have exactly 5 fields.`,
        );
      }
      return register(
        name,
        {
          type: "cron",
          expression: fields.join(" "),
        },
        fnRef,
        args as Record<string, unknown> | undefined,
      );
    },

    list() {
      return [...jobs];
    },
  };

  return registry;
}

// ---------------------------------------------------------------------------
// Declarative HTTP Router (`httpRouter()`)
// ---------------------------------------------------------------------------

export type HttpMethod =
  | "GET"
  | "POST"
  | "PUT"
  | "PATCH"
  | "DELETE"
  | "OPTIONS"
  | "HEAD"
  | "*";

const VALID_HTTP_METHODS = new Set<string>([
  "GET",
  "POST",
  "PUT",
  "PATCH",
  "DELETE",
  "OPTIONS",
  "HEAD",
  "*",
]);

export type HttpRouteInput =
  | {
      path: string;
      pathPrefix?: undefined;
      method: HttpMethod;
      handler: RegisteredHttpAction | HttpActionHandler;
    }
  | {
      path?: undefined;
      pathPrefix: string;
      method: HttpMethod;
      handler: RegisteredHttpAction | HttpActionHandler;
    };

export interface NormalizedHttpRoute {
  readonly method: HttpMethod;
  readonly path?: string;
  readonly pathPrefix?: string;
  readonly handler: RegisteredHttpAction;
}

export interface HttpRouteMatch {
  readonly route: NormalizedHttpRoute;
  readonly params: Record<string, string>;
}

export interface HttpRouter {
  readonly [REGISTERED_FN_SYMBOL]: true;
  readonly [HTTP_ROUTER_SYMBOL]: true;
  readonly kind: "httpRouter";
  readonly visibility: "public";
  readonly routes: readonly NormalizedHttpRoute[];
  route(spec: HttpRouteInput): HttpRouter;
  match(method: string, pathname: string): HttpRouteMatch | null;
}

function normalizePathname(raw: string): string {
  const withoutQuery = raw.split("?")[0] ?? raw;
  const trimmed = withoutQuery.trim();
  if (!trimmed) return "/";
  const withLeading = trimmed.startsWith("/") ? trimmed : `/${trimmed}`;
  if (withLeading.length > 1 && withLeading.endsWith("/")) {
    return withLeading.slice(0, -1);
  }
  return withLeading;
}

function matchPathPattern(
  pattern: string,
  pathname: string,
): Record<string, string> | null {
  const normPattern = normalizePathname(pattern);
  const normPath = normalizePathname(pathname);

  if (!normPattern.includes(":")) {
    return normPattern === normPath ? {} : null;
  }

  const patternSegs = normPattern.split("/");
  const pathSegs = normPath.split("/");
  if (patternSegs.length !== pathSegs.length) {
    return null;
  }

  const params: Record<string, string> = {};
  for (let i = 0; i < patternSegs.length; i++) {
    const pSeg = patternSegs[i]!;
    const vSeg = pathSegs[i]!;
    if (pSeg.startsWith(":")) {
      const paramName = pSeg.slice(1);
      if (!paramName || !vSeg) return null;
      params[paramName] = decodeURIComponent(vSeg);
    } else if (pSeg !== vSeg) {
      return null;
    }
  }
  return params;
}

function matchesPrefix(prefix: string, pathname: string): boolean {
  const normPath = normalizePathname(pathname);
  const normPrefix = normalizePathname(prefix);
  if (normPrefix === "/") return true;
  if (normPath === normPrefix) return true;
  return normPath.startsWith(`${normPrefix}/`);
}

export function httpRouter(): HttpRouter {
  const routeList: NormalizedHttpRoute[] = [];

  const router: HttpRouter = {
    [REGISTERED_FN_SYMBOL]: true as const,
    [HTTP_ROUTER_SYMBOL]: true as const,
    kind: "httpRouter" as const,
    visibility: "public" as const,
    get routes(): readonly NormalizedHttpRoute[] {
      return [...routeList];
    },

    route(spec: HttpRouteInput): HttpRouter {
      const hasPath = typeof spec.path === "string" && spec.path.length > 0;
      const hasPrefix =
        typeof spec.pathPrefix === "string" && spec.pathPrefix.length > 0;
      if (hasPath === hasPrefix) {
        throw new AndromedusError(
          "invalid",
          "httpRouter().route() requires exactly one of `path` or `pathPrefix`.",
        );
      }
      if (hasPath && !spec.path!.startsWith("/")) {
        throw new AndromedusError(
          "invalid",
          `HTTP route path "${spec.path}" must start with "/".`,
        );
      }
      if (hasPrefix && !spec.pathPrefix!.startsWith("/")) {
        throw new AndromedusError(
          "invalid",
          `HTTP route pathPrefix "${spec.pathPrefix}" must start with "/".`,
        );
      }
      const method = String(spec.method).toUpperCase();
      if (!VALID_HTTP_METHODS.has(method)) {
        throw new AndromedusError(
          "invalid",
          `Unsupported HTTP method "${spec.method}".`,
        );
      }
      const handler = isRegisteredHttpAction(spec.handler)
        ? spec.handler
        : httpAction(spec.handler);

      routeList.push(
        Object.freeze({
          method: method as HttpMethod,
          ...(hasPath ? { path: spec.path } : {}),
          ...(hasPrefix ? { pathPrefix: spec.pathPrefix } : {}),
          handler,
        }),
      );
      return router;
    },

    match(rawMethod: string, pathname: string): HttpRouteMatch | null {
      const method = rawMethod.toUpperCase();
      const methodMatches = (r: NormalizedHttpRoute) =>
        r.method === method || r.method === "*";
      const sortBySpecificity = (a: NormalizedHttpRoute, b: NormalizedHttpRoute) => {
        if (a.method === method && b.method !== method) return -1;
        if (b.method === method && a.method !== method) return 1;
        return 0;
      };

      // 1. Exact static path matches
      const staticExact = routeList
        .filter((r) => r.path !== undefined && !r.path.includes(":") && methodMatches(r))
        .sort(sortBySpecificity);
      for (const r of staticExact) {
        const params = matchPathPattern(r.path!, pathname);
        if (params !== null) {
          return { route: r, params };
        }
      }

      // 2. Parameterized path matches (e.g. /webhooks/:provider)
      const paramPaths = routeList
        .filter((r) => r.path !== undefined && r.path.includes(":") && methodMatches(r))
        .sort(sortBySpecificity);
      for (const r of paramPaths) {
        const params = matchPathPattern(r.path!, pathname);
        if (params !== null) {
          return { route: r, params };
        }
      }

      // 3. Longest prefix match
      const prefixMatches = routeList
        .filter(
          (r) =>
            r.pathPrefix !== undefined &&
            methodMatches(r) &&
            matchesPrefix(r.pathPrefix, pathname),
        )
        .sort((a, b) => {
          const lenDiff =
            normalizePathname(b.pathPrefix!).length -
            normalizePathname(a.pathPrefix!).length;
          if (lenDiff !== 0) return lenDiff;
          return sortBySpecificity(a, b);
        });

      const bestPrefix = prefixMatches[0];
      if (bestPrefix) {
        return { route: bestPrefix, params: {} };
      }

      return null;
    },
  };

  return router;
}
