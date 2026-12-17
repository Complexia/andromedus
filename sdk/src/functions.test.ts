import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, test } from "bun:test";
import {
  AndromedusError,
  type MultipartPartResult,
  type MultipartUploadInit,
  type StorageFileMetadata,
  type StorageUploadUrlResult,
  type VectorSearchHit,
} from "./types.js";
import { v, type StandardSchemaV1 } from "./values.js";
import {
  defineSchema,
  defineTable,
  type DataModelFromSchema,
  type Doc,
  type Id,
} from "./schema.js";
import {
  AppError,
  FUNCTION_REF_SYMBOL,
  REGISTERED_FN_SYMBOL,
  action,
  anyApi,
  createFilterBuilder,
  createFunctionBuilders,
  createIndexRangeBuilder,
  createSearchQueryBuilder,
  cronJobs,
  defineQueue,
  defineWorkflow,
  getFunctionPath,
  httpAction,
  httpRouter,
  internalAction,
  internalMutation,
  internalQuery,
  isAppError,
  isCronRegistry,
  isFunctionReference,
  isHttpRouter,
  isRegisteredArtifact,
  isRegisteredFunction,
  isRegisteredHttpAction,
  isRegisteredQueue,
  isRegisteredWorkflow,
  makeFunctionReference,
  mutation,
  query,
  type AggregateResult,
  type ApiFromModules,
  type FilterApi,
  type FunctionArgs,
  type FunctionReference,
  type FunctionReturnType,
  type FunctionStorageActionCtx,
  type FunctionStorageReader,
  type FunctionStorageWriter,
} from "./functions.js";
import { runHosted } from "./hosted.js";
import { extractFastPlansFromSource, isModuleDeterministic } from "./bundle.js";

type AssertEqual<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
  ? true
  : false;
const assertType = <T extends true>(_v?: T) => {};

describe("functions: FunctionReference & anyApi proxy", () => {
  test("makeFunctionReference, isFunctionReference, getFunctionPath", () => {
    const ref = makeFunctionReference<"query", { limit?: number }, string[]>("tasks:list");
    expect(isFunctionReference(ref)).toBe(true);
    expect(ref[FUNCTION_REF_SYMBOL]).toBe(true);
    expect(ref._path).toBe("tasks:list");
    expect(getFunctionPath(ref)).toBe("tasks:list");
    expect(getFunctionPath("tasks:list")).toBe("tasks:list");

    expect(isFunctionReference(null)).toBe(false);
    expect(isFunctionReference({ _path: "tasks:list" })).toBe(false);
    expect(() => makeFunctionReference("")).toThrow(AndromedusError);
    expect(() => getFunctionPath("")).toThrow(AndromedusError);

    assertType<AssertEqual<FunctionArgs<typeof ref>, { limit?: number }>>(true);
    assertType<AssertEqual<FunctionReturnType<typeof ref>, string[]>>(true);
  });

  test("anyApi builds nested module:export paths and behaves safely under await/JSON/inspect", async () => {
    expect(isFunctionReference(anyApi)).toBe(false);
    expect(isFunctionReference(anyApi.tasks)).toBe(false);

    const listRef = anyApi.tasks.list;
    expect(isFunctionReference(listRef)).toBe(true);
    expect(listRef._path).toBe("tasks:list");
    expect(getFunctionPath(listRef)).toBe("tasks:list");

    const nestedRef = anyApi.ai.summarize.run;
    expect(isFunctionReference(nestedRef)).toBe(true);
    expect(nestedRef._path).toBe("ai/summarize:run");
    expect(getFunctionPath(nestedRef)).toBe("ai/summarize:run");

    const deepRef = anyApi.v2.billing.stripe.sync;
    expect(deepRef._path).toBe("v2/billing/stripe:sync");

    // Must not hang when awaited (then is undefined)
    expect((listRef as unknown as { then?: unknown }).then).toBeUndefined();
    const awaited = await listRef;
    expect(awaited._path).toBe("tasks:list");

    // Safe serialization & inspection
    expect(JSON.stringify(nestedRef)).toBe('"ai/summarize:run"');
    expect(`${nestedRef}`).toBe("ai/summarize:run");
    expect((nestedRef as unknown as { $$typeof?: unknown }).$$typeof).toBeUndefined();
    expect(Object.prototype.toString.call(nestedRef)).toBe(
      "[object AndromedusFunctionReference]",
    );
  });
});

describe("functions: builders, typed DataModel, ApiFromModules & FilterApi", () => {
  const schema = defineSchema({
    tasks: defineTable({
      title: v.string(),
      done: v.boolean(),
      ownerId: v.id("users"),
    }).index("by_owner", ["ownerId", "_creationTime"]),
    users: defineTable({
      email: v.string(),
    }),
  });
  type DataModel = DataModelFromSchema<typeof schema>;
  const typed = createFunctionBuilders<DataModel>();

  test("typed query/mutation/action builders infer args, db types, and return types", () => {
    const listTasks = typed.query({
      args: { done: v.optional(v.boolean()) },
      handler: async (ctx, args) => {
        assertType<AssertEqual<typeof args, { done?: boolean | undefined }>>(true);
        const rows = await ctx.db.query("tasks").collect();
        assertType<AssertEqual<typeof rows, Doc<DataModel, "tasks">[]>>(true);
        return rows;
      },
    });

    const createTask = typed.mutation({
      args: { title: v.string(), ownerId: v.id("users") },
      returns: v.id("tasks"),
      handler: async (ctx, args) => {
        return ctx.db.insert("tasks", {
          title: args.title,
          done: false,
          ownerId: args.ownerId,
        });
      },
    });

    const cleanupTasks = typed.internalMutation({
      handler: async (ctx) => {
        const all = await ctx.db.query("tasks").collect();
        return all.length;
      },
    });

    const externalStandardArgs: StandardSchemaV1<{ text: string }, { text: string; tokens: number }> = {
      "~standard": {
        version: 1,
        vendor: "zod",
        validate: (raw) => {
          const text = String((raw as { text: string }).text);
          return { value: { text, tokens: text.length } };
        },
      },
    };

    const summarize = typed.action({
      args: externalStandardArgs,
      handler: async (_ctx, args) => {
        assertType<AssertEqual<typeof args, { text: string; tokens: number }>>(true);
        return `summary(${args.tokens})`;
      },
    });

    const embedInternal = typed.internalAction({
      args: { text: v.string() },
      handler: async (_ctx, args) => [args.text.length],
    });

    // Runtime metadata tags
    expect(listTasks[REGISTERED_FN_SYMBOL]).toBe(true);
    expect(isRegisteredFunction(listTasks)).toBe(true);
    expect(listTasks.kind).toBe("query");
    expect(listTasks.visibility).toBe("public");
    expect(listTasks.argsSchemaJson).toMatchObject({
      type: "object",
      properties: { done: { type: "boolean" } },
    });

    expect(createTask.kind).toBe("mutation");
    expect(createTask.returnsValidator).toBeDefined();
    expect(createTask.returnsSchemaJson).toEqual({
      type: "string",
      minLength: 1,
      "x-andromedus-id": "tasks",
    });

    expect(cleanupTasks.kind).toBe("mutation");
    expect(cleanupTasks.visibility).toBe("internal");

    expect(summarize.kind).toBe("action");
    expect(summarize.argsSchemaJson).toEqual({
      type: "object",
      "x-standard-schema": "zod",
    });

    // ApiFromModules + FilterApi compile-time checks
    const modules = {
      tasks: {
        list: listTasks,
        create: createTask,
        cleanup: cleanupTasks,
        helper: () => "ignored",
      },
      "ai/summarize": {
        run: summarize,
      },
      "ai/embed": {
        generate: embedInternal,
      },
    };

    type FullApi = ApiFromModules<typeof modules>;
    type PublicApi = FilterApi<FullApi, "public">;
    type InternalApi = FilterApi<FullApi, "internal">;

    assertType<
      AssertEqual<
        PublicApi["tasks"]["list"],
        FunctionReference<"query", "public", { done?: boolean | undefined }, Doc<DataModel, "tasks">[]>
      >
    >(true);
    assertType<
      AssertEqual<
        PublicApi["tasks"]["create"],
        FunctionReference<"mutation", "public", { title: string; ownerId: Id<"users"> }, Id<"tasks">>
      >
    >(true);
    assertType<
      AssertEqual<
        PublicApi["ai"]["summarize"]["run"],
        FunctionReference<"action", "public", { text: string; tokens: number }, string>
      >
    >(true);
    // Internal-only modules are excluded from PublicApi
    assertType<AssertEqual<keyof PublicApi["tasks"], "list" | "create">>(true);
    assertType<AssertEqual<keyof PublicApi["ai"], "summarize">>(true);

    // InternalApi has only internal functions
    assertType<AssertEqual<keyof InternalApi["tasks"], "cleanup">>(true);
    assertType<AssertEqual<keyof InternalApi["ai"], "embed">>(true);
    assertType<
      AssertEqual<
        InternalApi["ai"]["embed"]["generate"],
        FunctionReference<"action", "internal", { text: string }, number[]>
      >
    >(true);
  });

  test("default builders, shorthand handlers, httpAction, defineQueue, defineWorkflow", () => {
    const q = query(async () => "ok");
    const m = mutation({ handler: async () => 1 });
    const a = action({ handler: async () => true });
    const iq = internalQuery(async () => "secret");
    const im = internalMutation(async () => 2);
    const ia = internalAction(async () => false);

    expect(q.kind).toBe("query");
    expect(m.kind).toBe("mutation");
    expect(a.kind).toBe("action");
    expect(iq.visibility).toBe("internal");
    expect(im.visibility).toBe("internal");
    expect(ia.visibility).toBe("internal");

    const ha = httpAction(async () => new Response("pong"));
    expect(isRegisteredHttpAction(ha)).toBe(true);
    expect(isRegisteredArtifact(ha)).toBe(true);
    expect(ha.kind).toBe("httpAction");
    expect(ha.visibility).toBe("public");

    const emailQueue = defineQueue({
      name: "emails",
      body: v.object({ to: v.string(), subject: v.string() }),
      maxRetries: 5,
      backoff: "exponential",
      handler: async (_ctx, msg) => {
        assertType<AssertEqual<typeof msg.body, { to: string; subject: string }>>(true);
      },
    });
    expect(isRegisteredQueue(emailQueue)).toBe(true);
    expect(emailQueue.kind).toBe("queue");
    expect(emailQueue.visibility).toBe("internal");
    expect(emailQueue.maxRetries).toBe(5);
    expect(emailQueue.argsSchemaJson).toMatchObject({
      type: "object",
      required: ["to", "subject"],
    });

    const onboardingWf = defineWorkflow({
      name: "onboarding",
      args: { userId: v.id("users") },
      returns: v.object({ completed: v.boolean() }),
      handler: async (ctx, params) => {
        assertType<AssertEqual<typeof params, { userId: Id<"users"> }>>(true);
        await ctx.step.sleep("wait", 1000);
        return { completed: true };
      },
    });
    expect(isRegisteredWorkflow(onboardingWf)).toBe(true);
    expect(onboardingWf.kind).toBe("workflow");
    expect(onboardingWf.visibility).toBe("internal");
    expect(onboardingWf.argsSchemaJson).toMatchObject({
      type: "object",
      required: ["userId"],
    });
  });
});

describe("functions: IndexRangeBuilder & FilterBuilder ASTs", () => {
  test("IndexRangeBuilder produces immutable pure data clauses", () => {
    const q0 = createIndexRangeBuilder();
    const q1 = q0.eq("ownerId", "usr_1").gte("_creationTime", 1000).lt("_creationTime", 2000);

    expect(q0.clauses).toEqual([]);
    expect(q1.clauses).toEqual([
      { op: "eq", field: "ownerId", value: "usr_1" },
      { op: "gte", field: "_creationTime", value: 1000 },
      { op: "lt", field: "_creationTime", value: 2000 },
    ]);
  });

  test("FilterBuilder supports both q.field() and shorthand field names", () => {
    const q = createFilterBuilder();
    const expr = q.and(
      q.eq(q.field("done"), false),
      q.or(
        q.gte("priority", 2),
        q.contains("title", "urgent"),
        q.startsWith("title", "[P0]"),
      ),
      q.in("status", ["open", "blocked"]),
      q.not(q.isNull("assigneeId")),
      q.isNotNull("ownerId"),
      q.neq(q.field("a"), q.field("b")),
    );

    expect(expr).toEqual({
      type: "and",
      clauses: [
        {
          type: "eq",
          left: { type: "field", path: "done" },
          right: { type: "literal", value: false },
        },
        {
          type: "or",
          clauses: [
            {
              type: "gte",
              left: { type: "field", path: "priority" },
              right: { type: "literal", value: 2 },
            },
            {
              type: "contains",
              left: { type: "field", path: "title" },
              value: "urgent",
            },
            {
              type: "startsWith",
              left: { type: "field", path: "title" },
              value: "[P0]",
            },
          ],
        },
        {
          type: "in",
          left: { type: "field", path: "status" },
          values: ["open", "blocked"],
        },
        {
          type: "not",
          expr: { type: "isNull", expr: { type: "field", path: "assigneeId" } },
        },
        {
          type: "isNotNull",
          expr: { type: "field", path: "ownerId" },
        },
        {
          type: "neq",
          left: { type: "field", path: "a" },
          right: { type: "field", path: "b" },
        },
      ],
    });
  });
});

describe("functions: cronJobs() & httpRouter()", () => {
  test("cronJobs registers interval, hourly, daily, and cron schedules with validation", () => {
    const crons = cronJobs();
    crons
      .interval("heartbeat", { seconds: 30 }, anyApi.system.ping)
      .hourly("rollup", { minuteUTC: 15 }, anyApi.metrics.rollup, { bucket: "1h" })
      .daily("digest", { hourUTC: 9, minuteUTC: 0 }, anyApi.emails.sendDigest)
      .cron("weekly", "0 12 * * 1", "reports:weekly");

    expect(isCronRegistry(crons)).toBe(true);
    expect(isRegisteredArtifact(crons)).toBe(true);

    expect(crons.list()).toEqual([
      {
        name: "heartbeat",
        schedule: { type: "interval", intervalMs: 30_000, seconds: 30 },
        functionPath: "system:ping",
        args: {},
      },
      {
        name: "rollup",
        schedule: { type: "hourly", minuteUTC: 15, expression: "15 * * * *" },
        functionPath: "metrics:rollup",
        args: { bucket: "1h" },
      },
      {
        name: "digest",
        schedule: { type: "daily", hourUTC: 9, minuteUTC: 0, expression: "0 9 * * *" },
        functionPath: "emails:sendDigest",
        args: {},
      },
      {
        name: "weekly",
        schedule: { type: "cron", expression: "0 12 * * 1" },
        functionPath: "reports:weekly",
        args: {},
      },
    ]);

    expect(() => crons.interval("heartbeat", { minutes: 1 }, anyApi.a.b)).toThrow(
      AndromedusError,
    );
    expect(() => crons.interval("zero", {}, anyApi.a.b)).toThrow(AndromedusError);
    expect(() => crons.hourly("bad-min", { minuteUTC: 60 }, anyApi.a.b)).toThrow(
      AndromedusError,
    );
    expect(() =>
      crons.daily("bad-hr", { hourUTC: 24, minuteUTC: 0 }, anyApi.a.b),
    ).toThrow(AndromedusError);
    expect(() => crons.cron("bad-expr", "* * *", anyApi.a.b)).toThrow(AndromedusError);
  });

  test("httpRouter matches exact paths, params, prefixes, and method specificity", () => {
    const http = httpRouter();
    const healthHandler = httpAction(async () => new Response("ok"));
    const webhookHandler = httpAction(async () => new Response("hook"));
    const wildcardHandler = httpAction(async () => new Response("wild"));
    const apiV1Handler = async () => new Response("v1");
    const apiRootHandler = async () => new Response("api");

    http
      .route({ path: "/health", method: "GET", handler: healthHandler })
      .route({ path: "/health", method: "*", handler: wildcardHandler })
      .route({ path: "/webhooks/:provider", method: "POST", handler: webhookHandler })
      .route({ pathPrefix: "/api", method: "GET", handler: apiRootHandler })
      .route({ pathPrefix: "/api/v1", method: "GET", handler: apiV1Handler });

    expect(isHttpRouter(http)).toBe(true);
    expect(isRegisteredArtifact(http)).toBe(true);
    expect(http.routes).toHaveLength(5);

    // Exact static route beats wildcard method
    const m1 = http.match("GET", "/health");
    expect(m1?.route.handler).toBe(healthHandler);
    expect(m1?.params).toEqual({});

    const m2 = http.match("POST", "/health");
    expect(m2?.route.handler).toBe(wildcardHandler);

    // Parameterized route extracts decoded params
    const m3 = http.match("POST", "/webhooks/stripe?foo=1");
    expect(m3?.route.handler).toBe(webhookHandler);
    expect(m3?.params).toEqual({ provider: "stripe" });
    expect(http.match("GET", "/webhooks/stripe")).toBeNull();

    // Longest prefix wins and respects segment boundaries
    const m4 = http.match("GET", "/api/v1/tasks");
    expect(m4?.route.pathPrefix).toBe("/api/v1");
    expect(isRegisteredHttpAction(m4?.route.handler)).toBe(true);

    const m5 = http.match("GET", "/api/v10/tasks");
    expect(m5?.route.pathPrefix).toBe("/api");

    expect(http.match("GET", "/missing")).toBeNull();

    // Validation errors
    expect(() =>
      http.route({ path: "no-slash", method: "GET", handler: healthHandler }),
    ).toThrow(AndromedusError);
    expect(() =>
      http.route({
        path: "/a",
        pathPrefix: "/b",
        method: "GET",
        handler: healthHandler,
      } as never),
    ).toThrow(AndromedusError);
  });
});

describe("functions: Phase 4 search, vectorSearch, storage contexts & external workflow steps", () => {
  test("createSearchQueryBuilder builds immutable search and eq clauses", () => {
    const base = createSearchQueryBuilder();
    expect(base.clauses).toEqual([]);
    expect(base.searchField).toBeUndefined();
    expect(base.searchQuery).toBeUndefined();
    expect(base.filters).toEqual({});

    const built = base.search("body", "hello world").eq("roomId", "r1").eq("archived", false);
    expect(base.clauses).toEqual([]);
    expect(built.clauses).toEqual([
      { op: "search", field: "body", query: "hello world" },
      { op: "eq", field: "roomId", value: "r1" },
      { op: "eq", field: "archived", value: false },
    ]);
    expect(built.searchField).toBe("body");
    expect(built.searchQuery).toBe("hello world");
    expect(built.filters).toEqual({ roomId: "r1", archived: false });
  });

  test("withSearchIndex, vectorSearch, ctx.storage & step.dispatchExternal type-check cleanly", () => {
    const schema = defineSchema({
      messages: defineTable({
        roomId: v.string(),
        body: v.string(),
        embedding: v.optional(v.array(v.number())),
      })
        .searchIndex("by_body", { searchField: "body", filterFields: ["roomId"] })
        .vectorIndex("by_embedding", {
          vectorField: "embedding",
          dimensions: 3,
          filterFields: ["roomId"],
        }),
    });
    type DM = DataModelFromSchema<typeof schema>;
    const typed = createFunctionBuilders<DM>();

    const searchMessages = typed.query({
      args: { roomId: v.string(), term: v.string(), fileId: v.string() },
      handler: async (ctx, args) => {
        assertType<AssertEqual<typeof ctx.storage, FunctionStorageReader>>(true);

        const matches = await ctx.db
          .query("messages")
          .withSearchIndex("by_body", (q) => q.search("body", args.term).eq("roomId", args.roomId))
          .take(10);
        assertType<AssertEqual<typeof matches, Doc<DM, "messages">[]>>(true);

        const hits = await ctx.db.vectorSearch("messages", "by_embedding", {
          vector: [0.1, 0.2, 0.3],
          limit: 5,
          filter: { roomId: args.roomId },
          metric: "cosine",
          minScore: 0.5,
        });
        assertType<AssertEqual<typeof hits, Array<VectorSearchHit<Doc<DM, "messages">>>>>(true);

        const url = await ctx.storage.getUrl(args.fileId, { expiresInSeconds: 60 });
        assertType<AssertEqual<typeof url, string | null>>(true);
        const meta = await ctx.storage.getMetadata(args.fileId);
        assertType<AssertEqual<typeof meta, StorageFileMetadata | null>>(true);
        const files = await ctx.storage.list({ limit: 20, prefix: "uploads/" });
        assertType<AssertEqual<typeof files, StorageFileMetadata[]>>(true);

        return { matches, hits, url, meta, files };
      },
    });

    const createUpload = typed.mutation({
      args: { contentType: v.string(), oldFileId: v.optional(v.string()) },
      handler: async (ctx, args) => {
        assertType<AssertEqual<typeof ctx.storage, FunctionStorageWriter>>(true);
        const upload = await ctx.storage.generateUploadUrl({
          contentType: args.contentType,
          maxBytes: 1024 * 1024,
          access: "signed",
        });
        assertType<AssertEqual<typeof upload, StorageUploadUrlResult>>(true);
        if (args.oldFileId) {
          const deleted = await ctx.storage.delete(args.oldFileId);
          assertType<AssertEqual<typeof deleted, boolean>>(true);
        }
        return upload;
      },
    });

    const uploadAction = typed.action({
      args: { text: v.string() },
      handler: async (ctx, args) => {
        assertType<AssertEqual<typeof ctx.storage, FunctionStorageActionCtx>>(true);
        const stored = await ctx.storage.store(args.text, {
          contentType: "text/plain",
          access: "public",
        });
        assertType<AssertEqual<typeof stored, StorageFileMetadata>>(true);

        const fetched = await ctx.storage.get(stored.storageId);
        assertType<
          AssertEqual<typeof fetched, { bytes: Uint8Array; metadata: StorageFileMetadata } | null>
        >(true);

        const init = await ctx.storage.createMultipartUpload({
          contentType: "application/octet-stream",
        });
        assertType<AssertEqual<typeof init, MultipartUploadInit>>(true);

        const part = await ctx.storage.uploadPart(init.uploadId, 1, new Uint8Array([1, 2, 3]));
        assertType<AssertEqual<typeof part, MultipartPartResult>>(true);

        const completed = await ctx.storage.completeMultipartUpload(init.uploadId, [
          { partNumber: part.partNumber, etag: part.etag },
        ]);
        assertType<AssertEqual<typeof completed, StorageFileMetadata>>(true);

        const aborted = await ctx.storage.abortMultipartUpload(init.uploadId);
        assertType<AssertEqual<typeof aborted, boolean>>(true);

        return completed;
      },
    });

    const uploadHttp = httpAction(async (ctx) => {
      assertType<AssertEqual<typeof ctx.storage, FunctionStorageActionCtx>>(true);
      const list = await ctx.storage.list({ limit: 5 });
      return new Response(JSON.stringify(list));
    });

    const renderWorkflow = defineWorkflow({
      name: "video-render",
      args: { projectId: v.string() },
      handler: async (ctx, params) => {
        const result = await ctx.step.dispatchExternal<{ videoUrl: string }>("render-video", {
          url: "https://worker.example.com/render",
          payload: { projectId: params.projectId },
          headers: { "x-priority": "high" },
          timeoutMs: 60_000,
          maxRetries: 3,
        });
        assertType<AssertEqual<typeof result, { videoUrl: string }>>(true);
        return result.videoUrl;
      },
    });

    expect(isRegisteredFunction(searchMessages)).toBe(true);
    expect(isRegisteredFunction(createUpload)).toBe(true);
    expect(isRegisteredFunction(uploadAction)).toBe(true);
    expect(isRegisteredHttpAction(uploadHttp)).toBe(true);
    expect(isRegisteredWorkflow(renderWorkflow)).toBe(true);
  });
});

describe("functions v3: AppError, aggregate(), and bundle fast-plan compiler", () => {
  test("AppError supports message, options, ConvexError-style data, and brand detection", () => {
    const e1 = new AppError("Insufficient balance");
    expect(e1).toBeInstanceOf(Error);
    expect(e1.name).toBe("AppError");
    expect(e1.__andromedusAppError).toBe(true);
    expect(e1.message).toBe("Insufficient balance");
    expect(e1.code).toBe("invalid");
    expect(e1.data).toBeUndefined();
    expect(isAppError(e1)).toBe(true);

    const e2 = new AppError("Access denied", { code: "forbidden", data: { role: "guest" } });
    expect(e2.code).toBe("forbidden");
    expect(e2.data).toEqual({ role: "guest" });

    const e3 = new AppError({ reason: "quota_exceeded", limit: 100 });
    expect(e3.message).toBe("Application error");
    expect(e3.code).toBe("invalid");
    expect(e3.data).toEqual({ reason: "quota_exceeded", limit: 100 });

    const e4 = new AppError({ message: "Custom obj msg", retryAfter: 30 }, { code: "limit_exceeded" });
    expect(e4.message).toBe("Custom obj msg");
    expect(e4.code).toBe("limit_exceeded");
    expect(e4.data).toEqual({ message: "Custom obj msg", retryAfter: 30 });

    expect(isAppError(new Error("plain"))).toBe(false);
    expect(isAppError(null)).toBe(false);
  });

  test("runHosted propagates AppError envelope, keeps plain Error throwing, and supports aggregate()", async () => {
    const schema = defineSchema({
      orders: defineTable({
        room: v.string(),
        amount: v.number(),
      }).index("by_room", ["room"]),
    });
    type DM = DataModelFromSchema<typeof schema>;
    const typed = createFunctionBuilders<DM>();

    const statsQuery = typed.query({
      args: { room: v.string() },
      handler: async (ctx, { room }) => {
        const agg = await ctx.db
          .query("orders")
          .withIndex("by_room", (q) => q.eq("room", room))
          .aggregate({ count: true, sum: "amount", avg: "amount", min: "amount", max: "amount" });
        assertType<AssertEqual<typeof agg, AggregateResult>>(true);
        return agg;
      },
    });

    const appFailQuery = typed.query({
      handler: async () => {
        throw new AppError("Bad promo code", { code: "not_found", data: { promo: "SAVE20" } });
      },
    });

    const plainFailQuery = typed.query({
      handler: async () => {
        throw new Error("internal db password");
      },
    });

    const handlers = new Map<string, any>([
      ["orders:stats", statsQuery],
      ["orders:appFail", appFailQuery],
      ["orders:plainFail", plainFailQuery],
    ]);

    const seenReqs: unknown[] = [];
    const dbRpc = async (reqJson: string) => {
      const req = JSON.parse(reqJson);
      seenReqs.push(req);
      if (req.op === "aggregate") {
        return JSON.stringify({ count: 3, sum: 60, avg: 20, min: 10, max: 30 });
      }
      return JSON.stringify([]);
    };
    const storageRpc = async () => JSON.stringify(null);

    const statsRes = JSON.parse(
      await runHosted(
        handlers,
        schema,
        { kind: "query", path: "orders:stats", args: { room: "r1" }, user: null, server: false, env: {} },
        dbRpc,
        storageRpc,
      ),
    );
    expect(statsRes.value).toEqual({ count: 3, sum: 60, avg: 20, min: 10, max: 30 });
    expect(seenReqs[0]).toMatchObject({
      op: "aggregate",
      table: "orders",
      index: "by_room",
      range: [{ op: "eq", field: "room", value: "r1" }],
      aggregate: { count: true, sum: "amount", avg: "amount", min: "amount", max: "amount" },
    });

    const appErrRes = JSON.parse(
      await runHosted(
        handlers,
        schema,
        { kind: "query", path: "orders:appFail", args: {}, user: null, server: false, env: {} },
        dbRpc,
        storageRpc,
      ),
    );
    expect(appErrRes).toEqual({
      appError: { message: "Bad promo code", code: "not_found", data: { promo: "SAVE20" } },
    });

    await expect(
      runHosted(
        handlers,
        schema,
        { kind: "query", path: "orders:plainFail", args: {}, user: null, server: false, env: {} },
        dbRpc,
        storageRpc,
      ),
    ).rejects.toThrow("internal db password");
  });

  test("extractFastPlansFromSource compiles declarative queries, collect().length, inserts, and RMW patches while rejecting unsafe handlers", async () => {
    const src = `
      import { query, mutation, AppError } from "andromedus/functions";
      import { v } from "andromedus/values";

      const MEMBER_TAG = "bench-member-tag";
      function member(token: string) {
        if (token !== MEMBER_TAG) throw new Error("denied");
      }

      export const listRecent = query({
        args: { token: v.string(), room: v.string(), limit: v.optional(v.number()) },
        handler: async (ctx, { token, room, limit }) => {
          member(token);
          const rows = await ctx.db
            .query("messages")
            .withIndex("by_room_seq", (q) => q.eq("room", room))
            .order("desc")
            .take(limit ?? 50);
          return rows.map(({ _id, seq, author, body }) => ({ _id, seq, author, body }));
        },
      });

      export const countRoom = query({
        args: { token: v.string(), room: v.string() },
        handler: async (ctx, { token, room }) => {
          member(token);
          const rows = await ctx.db
            .query("messages")
            .withIndex("by_room_seq", (q) => q.eq("room", room))
            .collect();
          return rows.length;
        },
      });

      export const send = mutation({
        args: { token: v.string(), room: v.string(), seq: v.number(), author: v.string(), body: v.string() },
        handler: async (ctx, { token, ...message }) => {
          member(token);
          await ctx.db.insert("messages", message);
          return message.seq;
        },
      });

      export const increment = mutation({
        args: { token: v.string(), key: v.string(), delta: v.optional(v.number()) },
        handler: async (ctx, { token, key, delta }) => {
          member(token);
          const row = await ctx.db
            .query("counters")
            .withIndex("by_key", (q) => q.eq("key", key))
            .first();
          if (!row) {
            await ctx.db.insert("counters", { key, value: delta ?? 1 });
            return delta ?? 1;
          }
          const next = row.value + (delta ?? 1);
          await ctx.db.patch("counters", row._id, { value: next });
          return next;
        },
      });

      // Must NOT produce fast plans:
      export const nondeterministic = query({
        args: {},
        handler: async (ctx) => {
          const rows = await ctx.db.query("messages").collect();
          return rows.length + Date.now();
        },
      });

      export const withReturnsValidator = query({
        args: { room: v.string() },
        returns: v.number(),
        handler: async (ctx, { room }) => {
          return await ctx.db.query("messages").withIndex("by_room_seq", (q) => q.eq("room", room)).count();
        },
      });

      export const withFilter = query({
        args: { room: v.string() },
        handler: async (ctx, { room }) => {
          return await ctx.db.query("messages").filter((q) => q.eq("room", room)).collect();
        },
      });
    `;

    const plans = await extractFastPlansFromSource(src, "bench", "ts");

    expect(plans["bench:listRecent"]).toMatchObject({
      kind: "query",
      table: "messages",
      index: "by_room_seq",
      order: "desc",
      terminal: "take",
      limit: { kind: "arg", name: "limit", defaultValue: 50 },
      guards: [{ kind: "argEq", arg: "token", literal: "bench-member-tag", errorKind: "error" }],
      projection: [
        { outKey: "_id", sourceField: "_id" },
        { outKey: "seq", sourceField: "seq" },
        { outKey: "author", sourceField: "author" },
        { outKey: "body", sourceField: "body" },
      ],
    });

    expect(plans["bench:countRoom"]).toMatchObject({
      kind: "query",
      table: "messages",
      index: "by_room_seq",
      terminal: "count",
      countFromCollect: true,
    });

    expect(plans["bench:send"]).toMatchObject({
      kind: "mutation",
      op: "insert",
      table: "messages",
      fields: {
        room: { kind: "arg", name: "room" },
        seq: { kind: "arg", name: "seq" },
        author: { kind: "arg", name: "author" },
        body: { kind: "arg", name: "body" },
      },
      returnValue: { kind: "arg", name: "seq" },
    });

    expect(plans["bench:increment"]).toMatchObject({
      kind: "mutation",
      op: "rmw_patch",
      table: "counters",
      lookup: {
        kind: "indexFirst",
        index: "by_key",
        clauses: [{ op: "eq", field: "key", value: { kind: "arg", name: "key" } }],
      },
      onMissing: {
        kind: "insert",
        fields: {
          key: { kind: "arg", name: "key" },
          value: { kind: "arg", name: "delta", defaultValue: 1 },
        },
        returnValue: { kind: "arg", name: "delta", defaultValue: 1 },
      },
      patches: {
        value: { kind: "add", field: "value", delta: { kind: "arg", name: "delta", defaultValue: 1 } },
      },
      returnValue: { kind: "rowField", field: "value" },
    });

    // Unsafe/unsupported handlers must be skipped cleanly
    expect(plans["bench:nondeterministic"]).toBeUndefined();
    expect(plans["bench:withReturnsValidator"]).toBeUndefined();
    expect(plans["bench:withFilter"]).toBeUndefined();
  });

  test("Track 1 Bug 1: fast-path compiler enforces trusted builder imports and rejects custom auth/RBAC wrappers", async () => {
    const src = `
      import { query as q, mutation as m } from "andromedus/functions";
      import * as fn from "andromedus";
      import { query as wrappedQuery, adminMutation } from "./auth-wrappers";
      import { v } from "andromedus/values";

      const authed = { query: wrappedQuery, mutation: adminMutation };

      // Eligible: aliased named import from "andromedus/functions"
      export const okAliased = q({
        args: { room: v.string() },
        handler: async (ctx, { room }) => {
          return await ctx.db.query("messages").withIndex("by_room", (qb) => qb.eq("room", room)).take(10);
        },
      });

      // Eligible: namespace import from "andromedus"
      export const okNamespace = fn.mutation({
        args: { room: v.string(), body: v.string() },
        handler: async (ctx, args) => {
          return await ctx.db.insert("messages", args);
        },
      });

      // MUST REJECT: custom RBAC wrapper object
      export const bypassAuthedObj = authed.query({
        args: { room: v.string() },
        handler: async (ctx, { room }) => {
          return await ctx.db.query("messages").withIndex("by_room", (qb) => qb.eq("room", room)).take(10);
        },
      });

      // MUST REJECT: custom wrapper imported from relative module
      export const bypassRelativeQuery = wrappedQuery({
        args: { room: v.string() },
        handler: async (ctx, { room }) => {
          return await ctx.db.query("messages").withIndex("by_room", (qb) => qb.eq("room", room)).take(10);
        },
      });

      export const bypassAdminMutation = adminMutation({
        args: { room: v.string(), body: v.string() },
        handler: async (ctx, args) => {
          return await ctx.db.insert("messages", args);
        },
      });
    `;
    const plans = await extractFastPlansFromSource(src, "rbac", "ts");
    expect(plans["rbac:okAliased"]).toBeDefined();
    expect(plans["rbac:okNamespace"]).toBeDefined();
    expect(plans["rbac:bypassAuthedObj"]).toBeUndefined();
    expect(plans["rbac:bypassRelativeQuery"]).toBeUndefined();
    expect(plans["rbac:bypassAdminMutation"]).toBeUndefined();

    // Locally shadowed `query` variable must also be rejected
    const shadowedSrc = `
      import { query as sdkQuery } from "andromedus/functions";
      import { v } from "andromedus/values";
      const query = (cfg: any) => sdkQuery(cfg);
      export const shadowed = query({
        args: { room: v.string() },
        handler: async (ctx: any, { room }: any) => {
          return await ctx.db.query("messages").where({ room }).collect();
        },
      });
    `;
    const shadowedPlans = await extractFastPlansFromSource(shadowedSrc, "shadow", "ts");
    expect(shadowedPlans["shadow:shadowed"]).toBeUndefined();
  });

  test("Track 1 Bug 4: ctx.auth.requireUser() in runHosted throws AppError unauthorized envelope", async () => {
    const schema = defineSchema({
      notes: defineTable({ body: v.string() }),
    });
    const whoami = query({
      handler: async (ctx) => {
        const user = ctx.auth.requireUser();
        return { id: user.id };
      },
    });
    const handlers = new Map<string, any>([["auth:whoami", whoami]]);
    const noopRpc = async () => JSON.stringify(null);

    const unauthRes = JSON.parse(
      await runHosted(
        handlers,
        schema,
        { kind: "query", path: "auth:whoami", args: {}, user: null, server: false, env: {} },
        noopRpc,
        noopRpc,
      ),
    );
    expect(unauthRes).toEqual({
      appError: { message: "Authentication required.", code: "unauthorized" },
    });

    const authedRes = JSON.parse(
      await runHosted(
        handlers,
        schema,
        { kind: "query", path: "auth:whoami", args: {}, user: { id: "user_42" }, server: false, env: {} },
        noopRpc,
        noopRpc,
      ),
    );
    expect(authedRes).toEqual({ value: { id: "user_42" } });
  });

  test("Track 1 Bug 7a/b/c: bails on destructured guard defaults, distinguishes pre/post RMW return and ternary vs nullish", async () => {
    const src = `
      import { query, mutation } from "andromedus/functions";
      import { v } from "andromedus/values";

      function checkToken(token: string) {
        if (token !== "secret") throw new Error("denied");
      }

      // 7a: destructured guard default in params -> must bail out
      export const guardParamDefault = query({
        args: { token: v.optional(v.string()), room: v.string() },
        handler: async (ctx, { token = "secret", room }) => {
          if (token !== "secret") throw new Error("denied");
          return await ctx.db.query("messages").where({ room }).collect();
        },
      });

      // 7a: destructured guard default in body -> must bail out
      export const guardBodyDefault = query({
        args: { token: v.optional(v.string()), room: v.string() },
        handler: async (ctx, args) => {
          const { token = "secret", room } = args;
          checkToken(token);
          return await ctx.db.query("messages").where({ room }).collect();
        },
      });

      // 7a: inline nullish default in guard -> must bail out
      export const guardNullishInline = query({
        args: { token: v.optional(v.string()), room: v.string() },
        handler: async (ctx, { token, room }) => {
          if ((token ?? "secret") !== "secret") throw new Error("denied");
          return await ctx.db.query("messages").where({ room }).collect();
        },
      });

      // 7b: RMW returning pre-patch row.value vs post-patch next
      export const incReturnPre = mutation({
        args: { id: v.id("counters") },
        handler: async (ctx, { id }) => {
          const row = await ctx.db.get("counters", id);
          if (!row) return null;
          await ctx.db.patch("counters", row._id, { value: row.value + 1 });
          return row.value;
        },
      });

      export const incReturnBoth = mutation({
        args: { id: v.id("counters") },
        handler: async (ctx, { id }) => {
          const row = await ctx.db.get("counters", id);
          if (!row) return null;
          const next = row.value + 1;
          await ctx.db.patch("counters", row._id, { value: next });
          return { prev: row.value, next };
        },
      });

      // 7c: nullish coalescing vs ternary on row field
      export const getWithNullish = query({
        args: { id: v.id("counters") },
        handler: async (ctx, { id }) => {
          const row = await ctx.db.get("counters", id);
          return row?.value ?? 99;
        },
      });

      export const getWithTernary = query({
        args: { id: v.id("counters") },
        handler: async (ctx, { id }) => {
          const row = await ctx.db.get("counters", id);
          return row ? row.value : 99;
        },
      });
    `;

    const plans = await extractFastPlansFromSource(src, "sem", "ts");
    expect(plans["sem:guardParamDefault"]).toBeUndefined();
    expect(plans["sem:guardBodyDefault"]).toBeUndefined();
    expect(plans["sem:guardNullishInline"]).toBeUndefined();

    expect(plans["sem:incReturnPre"]).toMatchObject({
      kind: "mutation",
      op: "rmw_patch",
      returnValue: { kind: "preRowField", field: "value" },
    });
    expect(plans["sem:incReturnBoth"]).toMatchObject({
      kind: "mutation",
      op: "rmw_patch",
      returnValue: {
        kind: "object",
        fields: {
          prev: { kind: "preRowField", field: "value" },
          next: { kind: "rowField", field: "value" },
        },
      },
    });
    expect(plans["sem:getWithNullish"]).toMatchObject({
      kind: "query",
      fieldExtract: { field: "value", defaultValue: 99, mode: "nullish" },
    });
    expect(plans["sem:getWithTernary"]).toMatchObject({
      kind: "query",
      fieldExtract: { field: "value", defaultValue: 99, mode: "rowExists" },
    });
  });

  test("Track 1 Bug 7d: isModuleDeterministic transitively scans imported helpers and rejects unknown packages", () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-det-"));
    try {
      writeFileSync(join(dir, "time.ts"), `export const now = () => Date.now();\n`);
      writeFileSync(join(dir, "mid.ts"), `import { now } from "./time.js";\nexport const stamp = () => now();\n`);
      writeFileSync(join(dir, "pure.ts"), `export const upper = (s: string) => s.toUpperCase();\n`);
      writeFileSync(join(dir, "types.ts"), `export interface Row { id: string; }\nexport const badAtRuntime = () => Math.random();\n`);

      writeFileSync(
        join(dir, "nondetTransitive.ts"),
        `import { query } from "andromedus/functions";\nimport { stamp } from "./mid.js";\nexport const list = query(async () => stamp());\n`,
      );
      writeFileSync(
        join(dir, "detWithPureHelper.ts"),
        `import { query } from "andromedus/functions";\nimport type { Row } from "./types.js";\nimport { upper } from "./pure";\nexport const list = query(async () => upper("ok") as unknown as Row);\n`,
      );
      writeFileSync(
        join(dir, "unknownPkg.ts"),
        `import { query } from "andromedus/functions";\nimport { nanoid } from "nanoid";\nexport const list = query(async () => nanoid());\n`,
      );

      expect(isModuleDeterministic(join(dir, "nondetTransitive.ts"))).toBe(false);
      expect(isModuleDeterministic(join(dir, "detWithPureHelper.ts"))).toBe(true);
      expect(isModuleDeterministic(join(dir, "unknownPkg.ts"))).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("extractFastPlansFromSource trusts unmodified codegen _generated/server.ts while failing closed on wrapped local builders", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-gen-server-"));
    try {
      mkdirSync(join(dir, "_generated"), { recursive: true });
      writeFileSync(
        join(dir, "_generated", "server.ts"),
        [
          `import { createFunctionBuilders } from "andromedus/server";`,
          `const builders = createFunctionBuilders<Record<string, never>>();`,
          `export const query = builders.query;`,
          `export const mutation = builders.mutation;`,
        ].join("\n"),
      );
      writeFileSync(
        join(dir, "_generated", "wrapped.ts"),
        [
          `import { createFunctionBuilders } from "andromedus/server";`,
          `const builders = createFunctionBuilders<Record<string, never>>();`,
          `const wrap = <T,>(fn: T) => fn;`,
          `export const query = wrap(builders.query);`,
          `export const mutation = (cfg: any) => builders.mutation(cfg);`,
        ].join("\n"),
      );

      const goodSrc = `
        import { query, mutation } from "./_generated/server";
        import { v } from "andromedus/values";
        export const list = query({
          args: { room: v.string() },
          handler: async (ctx, { room }) => ctx.db.query("messages").where({ room }).collect(),
        });
        export const add = mutation({
          args: { room: v.string(), body: v.string() },
          handler: async (ctx, args) => ctx.db.insert("messages", args),
        });
      `;
      const goodFile = join(dir, "chat.ts");
      writeFileSync(goodFile, goodSrc);
      const goodPlans = await extractFastPlansFromSource(goodSrc, "chat", "ts", goodFile);
      expect(goodPlans["chat:list"]).toMatchObject({ kind: "query", table: "messages" });
      expect(goodPlans["chat:add"]).toMatchObject({ kind: "mutation", op: "insert", table: "messages" });

      const wrappedSrc = `
        import { query, mutation } from "./_generated/wrapped";
        import { v } from "andromedus/values";
        export const list = query({
          args: { room: v.string() },
          handler: async (ctx, { room }) => ctx.db.query("messages").where({ room }).collect(),
        });
        export const add = mutation({
          args: { room: v.string(), body: v.string() },
          handler: async (ctx, args) => ctx.db.insert("messages", args),
        });
      `;
      const wrappedFile = join(dir, "wrappedChat.ts");
      writeFileSync(wrappedFile, wrappedSrc);
      const wrappedPlans = await extractFastPlansFromSource(wrappedSrc, "wrappedChat", "ts", wrappedFile);
      expect(Object.keys(wrappedPlans)).toEqual([]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
