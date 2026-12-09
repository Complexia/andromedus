import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCodegen, scaffoldBackendProject } from "./codegen.js";
import {
  createBackendRuntime,
  type BackendLiveBridge,
  type BackendReloadInfo,
} from "./dev-functions.js";
import { createDevStorage, type DevStorage } from "./dev-storage.js";
import {
  createFilterBuilder,
  createIndexRangeBuilder,
  cronJobs,
  defineQueue,
  httpRouter,
  internalMutation,
  mutation,
  query,
  action,
} from "./functions.js";
import { defineSchema, defineTable } from "./schema.js";
import { AndromedusError } from "./types.js";
import { v } from "./values.js";

function createMockLiveBridge() {
  const published: Array<{ topic: string; event: string; payload: unknown }> = [];
  const invalidated: string[][] = [];
  const scheduled: Array<{ id: string; name: string; payload: unknown; runAt?: number }> = [];
  const kv = new Map<string, unknown>();

  const bridge: BackendLiveBridge = {
    async publish(topic, input) {
      published.push({ topic, event: input.event, payload: input.payload ?? null });
      return { seq: published.length, delivered: 1 };
    },
    async invalidate(topics) {
      const list = Array.isArray(topics) ? topics : [topics];
      invalidated.push(list);
      const seqs: Record<string, number> = {};
      for (const t of list) seqs[t] = invalidated.length;
      return { seqs, delivered: 1 };
    },
    async presence() {
      return [];
    },
    state: {
      async get<T = unknown>(key: string) {
        if (!kv.has(key)) return null;
        return { key, value: kv.get(key) as T, version: 1, expiresAt: null, updatedAt: Date.now() };
      },
      async set<T = unknown>(key: string, value: T) {
        kv.set(key, value);
        return { key, value, version: 1, expiresAt: null, updatedAt: Date.now() };
      },
      async increment(key, delta = 1) {
        const next = (Number(kv.get(key) ?? 0) || 0) + delta;
        kv.set(key, next);
        return { key, value: next, version: 1, expiresAt: null, updatedAt: Date.now() };
      },
      async delete(key) {
        return { deleted: kv.delete(key) };
      },
      async list() {
        return [];
      },
      async rateLimit() {
        return { allowed: true, count: 1, remaining: 9, resetAt: Date.now() + 60_000 };
      },
      async appendLog(_key, item) {
        return { id: 1, item, ts: Date.now() };
      },
      async getLog() {
        return [];
      },
    },
    async scheduleJob(input) {
      const id = input.id ?? `job_${scheduled.length + 1}`;
      scheduled.push({ id, name: input.name, payload: input.payload, runAt: input.runAt });
      const now = Date.now();
      return {
        id,
        name: input.name,
        payload: input.payload,
        runAt: input.runAt ?? now,
        status: "scheduled",
        attempts: 0,
        maxAttempts: 3,
        backoffMs: 1000,
        intervalMs: null,
        cron: null,
        webhookUrl: null,
        lastError: null,
        createdAt: now,
        updatedAt: now,
      };
    },
    async cancelJob() {
      return { canceled: true };
    },
    queues: {
      async send() {
        return { id: "q_1", deduplicated: false };
      },
      async sendBatch() {
        return { ids: [], deduplicated: 0 };
      },
    },
    workflows: {
      async create(name) {
        const now = Date.now();
        return {
          id: "wf_1",
          name,
          status: "queued",
          error: null,
          wakeAt: now,
          waitingEventType: null,
          waitingStepName: null,
          waitingTimeoutAt: null,
          createdAt: now,
          updatedAt: now,
          completedAt: null,
        };
      },
      async get() {
        return null;
      },
      async sendEvent() {
        return { accepted: true };
      },
    },
  };

  return { bridge, published, invalidated, scheduled };
}

async function waitFor<T>(fn: () => T | undefined | false, timeoutMs = 4_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = fn();
    if (val) return val;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error("Timed out waiting for condition");
}

describe("DevStorage Phase 2 app tables (SQLite & JSON parity)", () => {
  for (const backend of ["sqlite", "json"] as const) {
    test(`[${backend}] supports schema apply, forward migration, typed CRUD, queries, pagination, transactions, and exportSnapshot`, async () => {
      const storage: DevStorage = await createDevStorage({
        dbPath: ":memory:",
        backend,
      });

      try {
        const schemaV1 = defineSchema({
          tasks: defineTable({
            title: v.string(),
            done: v.boolean(),
            priority: v.int(),
            tags: v.array(v.string()),
            meta: v.optional(v.object({ author: v.string() })),
            notes: v.nullable(v.string()),
            roomId: v.string(),
          })
            .index("by_room", ["roomId"])
            .uniqueIndex("by_room_title", ["roomId", "title"]),
        });

        const applied1 = storage.appApplySchema(schemaV1.toSnapshot());
        expect(applied1.version).toBe(1);
        expect(applied1.tables).toEqual(["tasks"]);
        expect(applied1.appliedStatements.length).toBeGreaterThanOrEqual(3);

        // Insert & deserialize preserves boolean, int, JSON array, optional, nullable
        const t1 = storage.appInsert("tasks", {
          title: "First",
          done: false,
          priority: 1,
          tags: ["urgent", "backend"],
          notes: null,
          roomId: "r1",
        });
        expect(typeof t1._id).toBe("string");
        expect(typeof t1._creationTime).toBe("number");
        expect(t1.done).toBe(false);
        expect(t1.tags).toEqual(["urgent", "backend"]);
        expect(t1.notes).toBeNull();
        expect("meta" in t1).toBe(false);

        const t2 = storage.appInsert("tasks", {
          title: "Second",
          done: true,
          priority: 3,
          tags: ["ui"],
          meta: { author: "ada" },
          notes: "done!",
          roomId: "r1",
        });
        storage.appInsert("tasks", {
          title: "Third",
          done: false,
          priority: 2,
          tags: ["ops"],
          notes: null,
          roomId: "r2",
        });

        // Unique constraint violation throws conflict
        expect(() =>
          storage.appInsert("tasks", {
            title: "First",
            done: false,
            priority: 1,
            tags: [],
            notes: null,
            roomId: "r1",
          }),
        ).toThrow(AndromedusError);

        // Patch & replace
        const patched = storage.appPatch("tasks", String(t1._id), { done: true, notes: "updated" });
        expect(patched.done).toBe(true);
        expect(patched.notes).toBe("updated");
        expect(patched.title).toBe("First");

        expect(() => storage.appPatch("tasks", "missing_id", { done: true })).toThrow(AndromedusError);

        const replaced = storage.appReplace("tasks", String(t2._id), {
          title: "Second Replaced",
          done: false,
          priority: 5,
          tags: ["replaced"],
          notes: null,
          roomId: "r1",
        });
        expect(replaced._id).toBe(t2._id);
        expect(replaced._creationTime).toBe(t2._creationTime);
        expect(replaced.title).toBe("Second Replaced");
        expect(replaced.meta).toBeUndefined();

        // Query with index, filter, order, cursor pagination
        const qBuilder = createFilterBuilder();
        const idxBuilder = createIndexRangeBuilder().eq("roomId", "r1");
        const page1 = storage.appQuery("tasks", {
          index: { name: "by_room", clauses: idxBuilder.clauses },
          order: { direction: "desc", field: "priority" },
          limit: 1,
        });
        expect(page1.items).toHaveLength(1);
        expect(page1.items[0]!.title).toBe("Second Replaced");
        expect(page1.isDone).toBe(false);
        expect(page1.nextCursor).not.toBeNull();
        expect(page1.totalCount).toBe(2);

        const page2 = storage.appQuery("tasks", {
          index: { name: "by_room", clauses: idxBuilder.clauses },
          order: { direction: "desc", field: "priority" },
          limit: 1,
          cursor: page1.nextCursor,
        });
        expect(page2.items).toHaveLength(1);
        expect(page2.items[0]!.title).toBe("First");
        expect(page2.isDone).toBe(true);
        expect(page2.nextCursor).toBeNull();

        const filtered = storage.appQuery("tasks", {
          filter: qBuilder.and(qBuilder.eq("done", true), qBuilder.startsWith("title", "Fir")),
        });
        expect(filtered.items.map((i) => i.title)).toEqual(["First"]);

        // Transaction rollback leaves DB untouched
        await expect(
          storage.appRunInTransaction(async () => {
            storage.appInsert("tasks", {
              title: "Rolled Back",
              done: false,
              priority: 9,
              tags: [],
              notes: null,
              roomId: "r1",
            });
            throw new Error("abort_tx");
          }),
        ).rejects.toThrow("abort_tx");

        expect(storage.appQuery("tasks", { where: { title: "Rolled Back" } }).items).toHaveLength(0);

        // Forward schema migration (add optional column)
        const schemaV2 = defineSchema({
          tasks: defineTable({
            title: v.string(),
            done: v.boolean(),
            priority: v.int(),
            tags: v.array(v.string()),
            meta: v.optional(v.object({ author: v.string() })),
            notes: v.nullable(v.string()),
            roomId: v.string(),
            archived: v.optional(v.boolean()),
          })
            .index("by_room", ["roomId"])
            .uniqueIndex("by_room_title", ["roomId", "title"]),
        });
        const applied2 = storage.appApplySchema(schemaV2.toSnapshot());
        expect(applied2.version).toBe(2);
        expect(applied2.appliedStatements.some((s) => s.includes("ADD COLUMN"))).toBe(true);

        // Delete & exportSnapshot
        expect(storage.appDelete("tasks", String(t1._id))).toBe(true);
        expect(storage.appDelete("tasks", String(t1._id))).toBe(false);

        storage.kvSet("global", "theme", JSON.stringify("dark"), null, Date.now());
        const exported = storage.exportSnapshot();
        expect(exported.schema?.tables.tasks).toBeDefined();
        expect(exported.tables.tasks).toHaveLength(2);
        expect(exported.kv.some((k) => k.key === "theme")).toBe(true);
      } finally {
        storage.close();
      }
    });
  }

  test("SQLite raw SQL queries & mutations enforce strict read-only and internal-table guards", async () => {
    const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
    try {
      const schema = defineSchema({
        items: defineTable({ name: v.string(), count: v.int() }),
      });
      storage.appApplySchema(schema.toSnapshot());
      storage.appInsert("items", { name: "apple", count: 3 });
      storage.appInsert("items", { name: "banana", count: 7 });

      const q = storage.appSqlQuery("SELECT name, count FROM items WHERE count > ? ORDER BY count ASC", [2]);
      expect(q.tables).toEqual(["items"]);
      expect(q.rows).toEqual([
        { name: "apple", count: 3 },
        { name: "banana", count: 7 },
      ]);

      const m = storage.appSqlMutate("UPDATE items SET count = count + 1 WHERE name = ? RETURNING name, count", ["apple"]);
      expect(m.mutatedTables).toEqual(["items"]);
      expect(m.changes).toBe(1);
      expect(m.rows).toEqual([{ name: "apple", count: 4 }]);

      // Security guard rejections
      expect(() => storage.appSqlQuery("DELETE FROM items")).toThrow(AndromedusError);
      expect(() => storage.appSqlQuery("SELECT * FROM items; DROP TABLE items")).toThrow(AndromedusError);
      expect(() => storage.appSqlQuery("PRAGMA table_info(items)")).toThrow(AndromedusError);
      expect(() => storage.appSqlQuery("SELECT * FROM dev_kv")).toThrow(AndromedusError);
      expect(() => storage.appSqlQuery("SELECT * FROM sqlite_master")).toThrow(AndromedusError);
      expect(() => storage.appSqlMutate("DROP TABLE items")).toThrow(AndromedusError);
      expect(() => storage.appSqlMutate("DELETE FROM dev_kv")).toThrow(AndromedusError);
    } finally {
      storage.close();
    }
  });
});

describe("BackendRuntime (transpilation, transactions, visibility, HTTP, crons, hot reload)", () => {
  test("executes in-memory functions with transactional rollback, visibility rules, crons, and queues", async () => {
    const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
    const mock = createMockLiveBridge();
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-fn-mem-"));

    const schema = defineSchema({
      notes: defineTable({
        body: v.string(),
        author: v.string(),
      }),
    });

    const listNotes = query({
      args: {},
      handler: async (ctx) => ctx.db.query("notes").collect(),
    });

    const addNote = mutation({
      args: { body: v.string(), failAfterWrite: v.optional(v.boolean()) },
      returns: v.string(),
      handler: async (ctx, args) => {
        const user = ctx.auth.requireUser();
        const id = await ctx.db.insert("notes", { body: args.body, author: user.id });
        await ctx.live.publish("notes:feed", { event: "note.created", payload: { id } });
        await ctx.scheduler.runAfter(1000, "notes:secretCleanup", { noteId: id });
        if (args.failAfterWrite) {
          throw new Error("simulated_failure");
        }
        return id;
      },
    });

    const secretCleanup = internalMutation({
      args: { noteId: v.string() },
      handler: async (ctx, { noteId }) => {
        await ctx.state.increment("cleanup_runs", 1);
        return { cleaned: noteId };
      },
    });

    const createViaAction = action({
      args: { body: v.string() },
      handler: async (ctx, { body }) => {
        const id = await ctx.runMutation("notes:addNote" as any, { body });
        await ctx.runMutation("notes:secretCleanup" as any, { noteId: id });
        return { id };
      },
    });

    const router = httpRouter().route({
      path: "/notes/:id",
      method: "GET",
      handler: async (ctx) => {
        const note = await ctx.runQuery("notes:listNotes" as any, {});
        return new Response(JSON.stringify({ id: ctx.params.id, count: (note as unknown[]).length }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      },
    });

    const crons = cronJobs().interval("hourly-cleanup", { seconds: 30 }, "notes:secretCleanup", {
      noteId: "cron-run",
    });

    const processedQueueBodies: unknown[] = [];
    const emailQueue = defineQueue({
      name: "emails",
      body: v.object({ to: v.string() }),
      handler: async (_ctx, msg) => {
        processedQueueBodies.push(msg.body);
      },
    });

    const runtime = createBackendRuntime({
      cwd,
      functionsDir: join(cwd, "andromedus"),
      storage,
      liveBridge: mock.bridge,
    });

    try {
      const manifest = runtime.registerModulesInMemory({
        schema,
        http: router,
        crons,
        modules: {
          notes: { listNotes, addNote, secretCleanup, createViaAction, emailQueue },
        },
      });

      expect(manifest.tables).toEqual(["notes"]);
      expect(manifest.queries.map((q) => q.path)).toEqual(["notes:listNotes"]);
      expect(manifest.mutations.map((m) => m.path)).toEqual(["notes:addNote", "notes:secretCleanup"]);
      expect(manifest.actions.map((a) => a.path)).toEqual(["notes:createViaAction"]);
      expect(manifest.crons).toHaveLength(1);
      expect(manifest.queues).toHaveLength(1);

      // Auth check
      await expect(runtime.runMutation("notes:addNote", { body: "unauthed" })).rejects.toThrow(
        AndromedusError,
      );

      // Visibility check: internal mutation blocked from public call
      await expect(
        runtime.runMutation("notes:secretCleanup", { noteId: "n1" }, { allowInternal: false }),
      ).rejects.toThrow(/internal/i);

      // Thrown mutation rolls back DB AND emits ZERO live publishes / invalidations / scheduled jobs
      const user = { id: "usr_1", name: "Ada" };
      await expect(
        runtime.runMutation("notes:addNote", { body: "should rollback", failAfterWrite: true }, { user }),
      ).rejects.toThrow("simulated_failure");

      const afterRollback = await runtime.runQuery<unknown[]>("notes:listNotes", {});
      expect(afterRollback.value).toEqual([]);
      expect(afterRollback.tables).toEqual(["notes"]);
      expect(mock.published).toHaveLength(0);
      expect(mock.invalidated).toHaveLength(0);
      expect(mock.scheduled).toHaveLength(0);

      // Successful mutation commits, flushes buffered side effects, and invalidates __fn:table:notes
      const created = await runtime.runMutation<string>(
        "notes:addNote",
        { body: "hello world" },
        { user },
      );
      expect(typeof created.value).toBe("string");
      expect(created.invalidatedTables).toEqual(["notes"]);
      expect(mock.published).toHaveLength(1);
      expect(mock.published[0]!.topic).toBe("notes:feed");
      expect(mock.invalidated).toEqual([["__fn:table:notes"]]);
      expect(mock.scheduled).toHaveLength(1);
      expect(mock.scheduled[0]!.name).toBe("__fn:notes:secretCleanup");

      // Action can invoke internalMutation seamlessly
      const actRes = await runtime.runAction<{ id: string }>(
        "notes:createViaAction",
        { body: "from action" },
        { user },
      );
      expect(typeof actRes.value.id).toBe("string");
      expect((await mock.bridge.state.get("cleanup_runs"))?.value).toBe(1);

      // HTTP action dispatch with params
      const httpRes = await runtime.runHttpAction("/notes/abc", new Request("http://localhost/notes/abc"));
      expect(httpRes.status).toBe(200);
      expect(await httpRes.json()).toEqual({ id: "abc", count: 2 });

      // Cron trigger
      await runtime.triggerCron("hourly-cleanup");
      expect((await mock.bridge.state.get("cleanup_runs"))?.value).toBe(2);

      // Queue consumer execution
      await runtime.runQueueConsumer("emails", {
        id: "m1",
        body: { to: "ada@example.com" },
        attempts: 1,
        timestamp: Date.now(),
      });
      expect(processedQueueBodies).toEqual([{ to: "ada@example.com" }]);

      // Logs ring buffer & error filter
      const errorLogs = runtime.getLogs({ onlyErrors: true });
      expect(errorLogs.length).toBeGreaterThanOrEqual(2);
      expect(errorLogs.some((l) => l.path === "notes:addNote" && !l.ok)).toBe(true);
    } finally {
      runtime.close();
      storage.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  });

  test("stages & transpiles real project files from disk and hot-reloads on edit", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-fn-disk-"));
    const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
    const mock = createMockLiveBridge();
    const reloads: BackendReloadInfo[] = [];

    const { functionsDir } = scaffoldBackendProject(cwd);
    writeFileSync(
      join(functionsDir, "greeter.ts"),
      `import { v } from "andromedus/values";
import { query } from "./_generated/server";

export const hello = query({
  args: { name: v.string() },
  handler: async (_ctx, { name }) => \`v1:\${name}\`,
});
`,
    );
    runCodegen(functionsDir);

    const runtime = createBackendRuntime({
      cwd,
      functionsDir,
      storage,
      liveBridge: mock.bridge,
      watch: true,
      debounceMs: 50,
      onReload: (info) => reloads.push(info),
    });

    try {
      const manifest = await runtime.load();
      expect(manifest.errors).toEqual([]);
      expect(manifest.tables).toEqual(["tasks"]);
      expect(manifest.queries.map((q) => q.path)).toEqual(["greeter:hello", "tasks:list"]);

      const r1 = await runtime.runQuery<string>("greeter:hello", { name: "World" });
      expect(r1.value).toBe("v1:World");

      // Allow OS file watcher (e.g. macOS FSEvents) a brief moment to attach before editing
      await new Promise((resolve) => setTimeout(resolve, 120));

      // Edit greeter.ts -> triggers hot-reload + __fn:reload broadcast
      writeFileSync(
        join(functionsDir, "greeter.ts"),
        `import { v } from "andromedus/values";
import { query } from "./_generated/server";

export const hello = query({
  args: { name: v.string() },
  handler: async (_ctx, { name }) => \`v2:\${name}!\`,
});
`,
      );

      await waitFor(() => reloads.length >= 1, 4_000);
      const r2 = await runtime.runQuery<string>("greeter:hello", { name: "World" });
      expect(r2.value).toBe("v2:World!");
      expect(mock.published.some((p) => p.topic === "__fn:reload" && p.event === "functions.reloaded")).toBe(true);
    } finally {
      runtime.close();
      storage.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  });
});
