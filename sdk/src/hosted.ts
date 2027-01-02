// This module is bundled with the application, never run in the platform Worker.
// Database access is a per-invocation RPC capability, revoked when the handler settles.
import { hostedServices, runHandler } from "./hosted-handlers.js";
import {
  createFunctionAuthCtx,
  readSnapshot,
  createIndexRangeBuilder,
  createSearchQueryBuilder,
  createFilterBuilder,
  isAppError,
  type AggregateResult,
  type AggregateSpec,
  type SearchQueryBuilder,
  type FilterBuilder,
  type FilterExpression,
  getFunctionPath,
  type FunctionKind,
  type IndexRangeBuilder,
  type IndexRangeOp,
  type RegisteredFunction,
} from "./functions.js";
import { evaluateFilterExpression } from "./reactivity.js";
import { validateArgs, validateReturn } from "./values.js";
import type { LiveUser } from "./types.js";
import type { SchemaDefinition } from "./schema.js";

type Document = Record<string, unknown>;
type Database = (request: string) => Promise<string>;
interface Plan {
  index?: string;
  range?: readonly IndexRangeOp[];
  where?: Document;
  filter?: FilterExpression;
  search?: Document;
  order?: "asc" | "desc";
  field?: string;
}

const ALLOWED_AGGREGATE_KEYS = new Set(["count", "sum", "avg", "min", "max"]);

function computeAggregateInMemory(rows: Document[], spec: AggregateSpec): AggregateResult {
  for (const key of Object.keys(spec)) {
    if (!ALLOWED_AGGREGATE_KEYS.has(key)) throw new Error(`Invalid aggregate operation: ${key}`);
  }
  const out: AggregateResult = {};
  let hasOp = false;
  if (spec.count !== undefined) {
    if (spec.count !== true) throw new Error("Invalid count aggregate.");
    hasOp = true;
    out.count = rows.length;
  }
  if (spec.sum !== undefined) {
    if (typeof spec.sum !== "string" || !spec.sum) throw new Error("Invalid sum field.");
    hasOp = true;
    let total = 0;
    let count = 0;
    for (const row of rows) {
      const val = row[spec.sum];
      if (typeof val === "number" && Number.isFinite(val)) {
        total += val;
        count++;
      }
    }
    out.sum = count > 0 ? total : null;
  }
  if (spec.avg !== undefined) {
    if (typeof spec.avg !== "string" || !spec.avg) throw new Error("Invalid avg field.");
    hasOp = true;
    let total = 0;
    let count = 0;
    for (const row of rows) {
      const val = row[spec.avg];
      if (typeof val === "number" && Number.isFinite(val)) {
        total += val;
        count++;
      }
    }
    out.avg = count > 0 ? total / count : null;
  }
  if (spec.min !== undefined) {
    if (typeof spec.min !== "string" || !spec.min) throw new Error("Invalid min field.");
    hasOp = true;
    let best: number | string | null = null;
    for (const row of rows) {
      const val = row[spec.min];
      if (typeof val === "number" || typeof val === "string") {
        if (best === null || val < best) best = val;
      }
    }
    out.min = best;
  }
  if (spec.max !== undefined) {
    if (typeof spec.max !== "string" || !spec.max) throw new Error("Invalid max field.");
    hasOp = true;
    let best: number | string | null = null;
    for (const row of rows) {
      const val = row[spec.max];
      if (typeof val === "number" || typeof val === "string") {
        if (best === null || val > best) best = val;
      }
    }
    out.max = best;
  }
  if (!hasOp) throw new Error("Aggregate requires at least one operation.");
  return out;
}

function databaseContext(database: Database, schema: SchemaDefinition<any> | null, writable: boolean) {
  async function call(request: Document) {
    // JSON omits undefined object properties. Dropping a predicate such as
    // where({ owner: ctx.auth.getUser()?.id }) would turn it into a full scan.
    for (const predicate of [request.where, request.range, request.filter]) {
      if (predicate === undefined) continue;
      JSON.stringify(predicate, (_, value) => {
        if (
          value === undefined ||
          typeof value === "function" ||
          typeof value === "symbol" ||
          (typeof value === "number" && !Number.isFinite(value))
        ) {
          throw new Error("Database predicates require explicit JSON values.");
        }
        return value;
      });
    }
    return JSON.parse(await database(JSON.stringify(request)));
  }
  function query(table: string, plan: Plan = {}) {
    async function read(limit?: number): Promise<Document[]> {
      const { filter, search, ...native } = plan;
      if (!search && !filter) return call({ op: "read", table, ...native, limit });
      // Evaluate application-defined predicates inside the isolated Worker.
      // Server-side equality and index constraints apply before this bounded scan.
      if (search && (plan.order || plan.index || plan.where)) throw new Error("Use the search index filter fields.");
      let rows: Document[] = search
        ? await call({ op: "search", table, ...search, limit: 200 })
        : await call({ op: "read", table, ...native });
      if (filter) rows = rows.filter((doc) => evaluateFilterExpression(filter, doc));
      return limit === undefined ? rows : rows.slice(0, limit);
    }
    return {
      withSearchIndex(indexName: string, fn: (q: SearchQueryBuilder) => SearchQueryBuilder) {
        const search = fn(createSearchQueryBuilder());
        return query(table, {
          ...plan,
          search: { indexName, searchField: search.searchField, query: search.searchQuery, filter: search.filters },
        });
      },
      filter(predicate: (q: FilterBuilder) => FilterExpression) {
        const expr = predicate(createFilterBuilder());
        return query(table, { ...plan, filter: plan.filter ? { type: "and", clauses: [plan.filter, expr] } : expr });
      },
      withIndex(index: string, range?: (builder: IndexRangeBuilder) => IndexRangeBuilder) {
        return query(table, { ...plan, index, range: range?.(createIndexRangeBuilder()).clauses });
      },
      where(match: Document) {
        if (!match || typeof match !== "object" || Array.isArray(match)) throw new Error("Expected a predicate.");
        return query(table, { ...plan, where: { ...plan.where, ...match } });
      },
      order(order: "asc" | "desc", field?: string) {
        return query(table, { ...plan, order, field });
      },
      async first() {
        return (await read(1))[0] ?? null;
      },
      async unique() {
        const rows = await read(2);
        if (rows.length > 1) throw new Error("Expected a unique result.");
        return rows[0] ?? null;
      },
      take(limit: number) {
        if (!Number.isInteger(limit) || limit < 0 || limit > 16384) throw new Error("Expected a limit from 0 to 16384.");
        return read(limit);
      },
      collect: () => read(),
      count: async () => (plan.filter || plan.search ? (await read()).length : call({ op: "count", table, ...plan })),
      aggregate: async (spec: AggregateSpec): Promise<AggregateResult> => {
        if (!spec || typeof spec !== "object" || Array.isArray(spec)) {
          throw new Error("Expected an aggregate spec.");
        }
        if (plan.filter || plan.search) {
          return computeAggregateInMemory(await read(), spec);
        }
        return call({ op: "aggregate", table, ...plan, aggregate: spec });
      },
      paginate({ limit, cursor }: { limit: number; cursor?: string | null }) {
        if (plan.filter || plan.search) throw new Error("Use indexed predicates or where() with hosted pagination.");
        return call({ op: "page", table, ...plan, limit, cursor });
      },
    };
  }
  const get = (table: string, id: string) => query(table).where({ _id: id }).first();
  const vectorSearch = (table: string, indexName: string, options: Document) =>
    call({ ...options, op: "vector", table, indexName });
  if (!writable) return { query, get, vectorSearch };

  function validate(table: string, value: Document) {
    const validator = schema?.tables[table]?.validator;
    if (!validator) throw new Error("Unknown table.");
    return validator.parse(value);
  }
  async function update(table: string, id: string, patch: Document, replace: boolean) {
    const row = await get(table, id);
    if (!row) throw new Error("Document not found.");
    const { _id, _creationTime, ...fields } = row;
    const value = validate(table, replace ? patch : { ...fields, ...patch });
    await call({ op: "replace", table, id, value });
  }
  return {
    get,
    query,
    vectorSearch,
    insert(table: string, input: Document) {
      const { _id: id, ...fields } = input;
      return call({ op: "insert", table, id, value: validate(table, fields) });
    },
    delete: (table: string, id: string) => call({ op: "delete", table, id }),
    patch: (table: string, id: string, patch: Document) => update(table, id, patch, false),
    replace: (table: string, id: string, replacement: Document) => update(table, id, replacement, true),
  };
}

function storageContext(storage: Database, kind: FunctionKind) {
  async function call(op: string, options: Document = {}) {
    return JSON.parse(await storage(JSON.stringify({ ...options, op })));
  }
  const reader = {
    getUrl: (id: string, options?: Document) => call("getUrl", { ...options, id }),
    getMetadata: (id: string) => call("getMetadata", { id }),
    list: (options?: Document) => call("list", options),
  };
  if (kind === "query") return reader;
  const writer = { ...reader, generateUploadUrl: (options?: Document) => call("generateUploadUrl", options) };
  if (kind === "mutation") return writer;
  return {
    ...writer,
    delete: (id: string) => call("delete", { id }),
    async store(data: Uint8Array | ArrayBuffer | string | Blob, options?: Document) {
      const type =
        data instanceof Blob ? data.type : typeof data === "string" ? "text/plain; charset=utf-8" : undefined;
      const bytes =
        data instanceof Blob
          ? new Uint8Array(await data.arrayBuffer())
          : typeof data === "string"
            ? new TextEncoder().encode(data)
            : new Uint8Array(data);
      if (bytes.length > 256 * 1024) throw new Error("Use signed uploads above 256 KiB.");
      const chunks: string[] = [];
      for (let i = 0; i < bytes.length; i += 0x8000) {
        chunks.push(String.fromCharCode(...bytes.subarray(i, i + 0x8000)));
      }
      return call("store", { contentType: type, ...options, encoded: btoa(chunks.join("")) });
    },
    async get(id: string) {
      const result = await call("get", { id });
      if (!result) return null;
      return { metadata: result.metadata, bytes: Uint8Array.from(atob(result.encoded), (c) => c.charCodeAt(0)) };
    },
  };
}

type Handler = RegisteredFunction | import("./functions.js").HttpRouter | import("./functions.js").RegisteredWorkflow | import("./functions.js").RegisteredQueue;

// Compute gets a fresh, narrowly scoped context. Do not forward normal
// action capabilities, the deployment environment or the raw RPC callback.
export async function runCompute(
  handlers: ReadonlyMap<string, Handler>,
  input: { path: string; args: unknown; userId: string | null; allowInternal?: boolean },
  progress: (percent: number) => Promise<void>,
): Promise<string> {
  const fn = handlers.get(input.path);
  // Older hubs indicated server-key access with a null user ID.
  const allowInternal = input.allowInternal ?? input.userId === null;
  if (fn?.kind !== "action" || fn.computeCpuMs === undefined || (fn.visibility !== "public" && !allowInternal)) {
    throw new Error("Compute handler not found.");
  }
  const args = await validateArgs(fn.argsValidator as any, input.args);
  const value = await fn.handler({
    userId: input.userId,
    async progress(percent: number) {
      if (!Number.isInteger(percent) || percent < 0 || percent > 100) {
        throw new Error("Expected a whole percentage from 0 to 100.");
      }
      await progress(percent);
    },
  }, args);
  const checked = await validateReturn(fn.returnsValidator as any, value);
  return JSON.stringify({ value: checked ?? null });
}

export async function runHosted(
  handlers: Map<string, Handler>,
  schema: SchemaDefinition<any> | null,
  input: {
    kind: FunctionKind | "httpRouter" | "queue" | "workflow";
    path: string;
    args: unknown;
    user: LiveUser | null;
    server: boolean;
    env: Record<string, string>;
  },
  database: Database,
  storage: Database,
  deterministicQueries?: Set<string>,
): Promise<string> {
  const auth = createFunctionAuthCtx(input.user);
  let allDeterministic = input.kind === "query";
  let sessionUpdate: { data: string | null; until: number; waitMs?: number } | undefined;
  function stageSession(data: string | null, until: number, waitMs?: number) {
    if (sessionUpdate) throw Error("Only one session update per mutation");
    sessionUpdate = { data, until, waitMs };
  }
  async function execute(kind: typeof input.kind, path: string, args: unknown, depth: number): Promise<unknown> {
    if (depth > 8) throw new Error("Nested function limit exceeded.");
    const fn = handlers.get(path);
    if (!fn || fn.kind !== kind || (fn.kind === "action" && fn.computeCpuMs !== undefined) ||
        (depth === 0 && !input.server && fn.visibility !== "public")) {
      throw new Error("Function not found.");
    }
    if (kind !== "query" || !deterministicQueries?.has(path)) {
      allDeterministic = false;
    }
    const nested =
      (target: FunctionKind) =>
      (ref: Parameters<typeof getFunctionPath>[0], values: unknown = {}) =>
        execute(target, getFunctionPath(ref), values, depth + 1);
    const special = kind === "httpRouter" || kind === "queue" || kind === "workflow";
    const services = kind === "query" ? {} : hostedServices(storage, stageSession);
    const ctx =
      kind === "action" || special
        ? {
            auth,
            env: input.env,
            runQuery: nested("query"),
            runMutation: nested("mutation"),
            runAction: nested("action"),
            ...(kind === "action" && input.kind === "action" && {
              async runCompute(ref: Parameters<typeof getFunctionPath>[0], args: unknown = {}) {
                if (depth >= 8) throw new Error("Nested function limit exceeded.");
                const path = getFunctionPath(ref);
                return JSON.parse(await storage(JSON.stringify({ op: "compute", path, args })));
              },
            }),
            fetch: () => {
              throw new Error("Outbound fetch is disabled for hosted actions.");
            },
          }
        : { auth, env: input.env, db: databaseContext(database, schema, kind === "mutation") };
    const context = { ...ctx, ...services, storage: storageContext(storage, special ? "action" : kind) };
    if (fn.kind === "queue" || fn.kind === "workflow" || fn.kind === "httpRouter")
      return runHandler(fn, context, args as Document, storage);
    const parsed = await validateArgs(fn.argsValidator as any, args);
    const value = await fn.handler(context, parsed);
    return validateReturn(fn.returnsValidator as any, value);
  }
  try {
    const value =
      input.kind === "query" && input.path === "@snapshot"
        ? await readSnapshot(input.args, (path, args) => execute("query", path, args, 0))
        : await execute(input.kind, input.path, input.args, 0);
    if (allDeterministic && input.kind === "query") {
      return JSON.stringify({ value: value ?? null, cacheable: true });
    }
    const result = JSON.stringify({ value: value ?? null });
    // A negotiated second JSON line keeps the public result byte limit
    // independent of the private frame. Old hubs still get a separate write.
    return sessionUpdate ? result + "\n" + JSON.stringify(sessionUpdate) : result;
  } catch (err) {
    if (isAppError(err)) {
      const appError: { message: string; code: string; data?: unknown } = {
        message: typeof err.message === "string" ? err.message : "Application error",
        code: typeof err.code === "string" ? err.code : "invalid",
      };
      if (err.data !== undefined) {
        try {
          JSON.stringify(err.data);
          appError.data = err.data;
        } catch {
          // Drop non-serializable error data.
        }
      }
      return JSON.stringify({ appError });
    }
    throw err;
  }
}
