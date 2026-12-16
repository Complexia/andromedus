// This module is bundled with the application, never run in the platform Worker.
// Database access is a per-invocation RPC capability, revoked when the handler settles.
import { hostedServices, runHandler } from "./hosted-handlers.js";
import {
  readSnapshot,
  createIndexRangeBuilder,
  createSearchQueryBuilder,
  createFilterBuilder,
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
        if (!Number.isInteger(limit) || limit < 0 || limit > 5000) throw new Error("Expected a limit from 0 to 5000.");
        return read(limit);
      },
      collect: () => read(),
      count: async () => (plan.filter || plan.search ? (await read()).length : call({ op: "count", table, ...plan })),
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
      let binary = "";
      for (const byte of bytes) binary += String.fromCharCode(byte);
      return call("store", { contentType: type, ...options, encoded: btoa(binary) });
    },
    async get(id: string) {
      const result = await call("get", { id });
      if (!result) return null;
      return { metadata: result.metadata, bytes: Uint8Array.from(atob(result.encoded), (c) => c.charCodeAt(0)) };
    },
  };
}

export async function runHosted(
  handlers: Map<string, RegisteredFunction | import("./functions.js").HttpRouter | import("./functions.js").RegisteredWorkflow | import("./functions.js").RegisteredQueue>,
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
  const auth = {
    getUser: () => input.user,
    requireUser() {
      if (!input.user) throw new Error("Authentication required.");
      return input.user;
    },
  };
  let allDeterministic = input.kind === "query";
  async function execute(kind: typeof input.kind, path: string, args: unknown, depth: number): Promise<unknown> {
    if (depth > 8) throw new Error("Nested function limit exceeded.");
    const fn = handlers.get(path);
    if (!fn || fn.kind !== kind || (depth === 0 && !input.server && fn.visibility !== "public")) {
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
    const services = kind === "query" ? {} : hostedServices(storage);
    const ctx =
      kind === "action" || special
        ? {
            auth,
            env: input.env,
            runQuery: nested("query"),
            runMutation: nested("mutation"),
            runAction: nested("action"),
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
  const value =
    input.kind === "query" && input.path === "@snapshot"
      ? await readSnapshot(input.args, (path, args) => execute("query", path, args, 0))
      : await execute(input.kind, input.path, input.args, 0);
  if (allDeterministic && input.kind === "query") {
    return JSON.stringify({ value: value ?? null, cacheable: true });
  }
  return JSON.stringify({ value: value ?? null });
}
