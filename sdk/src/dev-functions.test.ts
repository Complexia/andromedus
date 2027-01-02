import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { gzipSync } from "node:zlib";
import { existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCodegen, scaffoldBackendProject } from "./codegen.js";
import {
  createBackendRuntime,
  stageAndLoadFunctions,
  normalizeFunctionError,
  type BackendLiveBridge,
  type BackendReloadInfo,
} from "./dev-functions.js";
import {
  createDevStorage,
  isReadOnlyAppSql,
  suppressNodeSqliteExperimentalWarning,
  type DevStorage,
} from "./dev-storage.js";
import {
  applyRowDiffToCache,
  applyRowDiffToPaginatedPages,
  flattenPaginatedPages,
  ROW_DIFF_EVENT,
  type RowDiffPayload,
} from "./reactivity.js";
import {
  AppError,
  createFilterBuilder,
  createIndexRangeBuilder,
  cronJobs,
  defineQueue,
  defineWorkflow,
  httpRouter,
  internalMutation,
  mutation,
  makeFunctionReference,
  query,
  action,
} from "./functions.js";
import { defineSchema, defineTable } from "./schema.js";
import { AndromedusError } from "./types.js";
import { v } from "./values.js";
import {
  defineDirectSettlement, directBatchRoom, directBatchResult, directReceiptTable, defineSession, sessionTable, openSession, openOptimisticSession,
  createDirectSigner, grantDirectKey, defineSignedDirectSettlement, packDirectApprovals,
  type DirectGrant, type DirectAcknowledgment, type DirectPacket, type DirectReceipt, type SessionSnapshot,
} from "./sessions.js";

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

      const a = await runtime.runQuery("notes:listNotes", {}, { user: { id: "a" } });
      const b = await runtime.runQuery("notes:listNotes", {}, { user: { id: "b" } });
      expect(a.reactivity.subscriptionTopic).not.toBe(b.reactivity.subscriptionTopic);
      runtime.reactivity.unregister(a.reactivity.subscriptionId);
      runtime.reactivity.unregister(b.reactivity.subscriptionId);
      let begin!: () => void;
      let finish!: () => void;
      const inserted = new Promise<void>(resolve => { begin = resolve; });
      const barrier = new Promise<void>(resolve => { finish = resolve; });
      const rollingBack = storage.appRunInTransaction(async () => {
        storage.appInsert("notes", { body: "never committed", author: "a" });
        begin();
        await barrier;
        throw new Error("abort");
      }).catch(() => undefined);
      await inserted;
      const read = runtime.runQuery("notes:listNotes", {});
      await new Promise(resolve => setTimeout(resolve, 1));
      finish();
      await rollingBack;
      expect((await read).value).toEqual([]);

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

      // Successful mutation commits, flushes buffered side effects, pushes row.diff, and invalidates __fn:table:notes
      const created = await runtime.runMutation<string>(
        "notes:addNote",
        { body: "hello world" },
        { user },
      );
      expect(typeof created.value).toBe("string");
      expect(created.invalidatedTables).toEqual(["notes"]);
      expect(created.commitSeq).toBe(1);
      expect(created.deltaCount).toBe(1);
      expect(mock.published).toHaveLength(2);
      expect(mock.published[0]!.topic).toBe("notes:feed");
      expect(mock.published[1]!.topic).toBe(afterRollback.reactivity.subscriptionTopic);
      expect(mock.published[1]!.event).toBe(ROW_DIFF_EVENT);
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

  test("reusing a revision loads updated modules and their dependencies", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-revision-"));
    try {
      const { functionsDir } = scaffoldBackendProject(cwd);
      writeFileSync(join(functionsDir, "banner.ts"), `
        import { query } from "./_generated/server";
        import { label } from "./label";
        export const read = query({ args: {}, handler: async () => label });
      `);
      for (const value of ["initial", "updated"]) {
        writeFileSync(join(functionsDir, "label.ts"), `export const label = "${value}";`);
        const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
        const runtime = createBackendRuntime({ cwd, functionsDir, storage, liveBridge: createMockLiveBridge().bridge });
        try {
          expect((await runtime.load()).errors).toEqual([]);
          expect((await runtime.runQuery("banner:read", {})).value).toBe(value);
        } finally {
          runtime.close();
          storage.close();
        }
      }
    } finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  });

  test("stages only imported shared helpers, watches transitive edits and bundles the same graph", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-shared-"));
    const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
    const { functionsDir } = scaffoldBackendProject(cwd);
    const physics = join(cwd, "src", "physics");
    mkdirSync(physics, { recursive: true });
    writeFileSync(join(physics, "index.ts"), 'export { step } from "./step.js";');
    writeFileSync(join(physics, "step.ts"), 'export const step = (x: number) => x + 1;');
    writeFileSync(join(physics, "unused.ts"), 'throw new Error("unrelated");');
    writeFileSync(join(functionsDir, "race.ts"), `
      import { query } from "./_generated/server";
      import { step } from "../src/physics";
      export const check = query({ args: {}, handler: async () => step(1) });
    `);
    runCodegen(functionsDir);
    const changed = new Set<string>();
    const runtime = createBackendRuntime({
      cwd, functionsDir, storage, liveBridge: createMockLiveBridge().bridge, watch: true,
      onReload: info => info.changedFiles.forEach(file => changed.add(file)),
    });
    try {
      const manifest = await runtime.load();
      expect(manifest.errors).toEqual([]);
      expect((await runtime.runQuery("race:check", {})).value).toBe(2);
      const inputs = new Set<string>();
      const { bundleFunctions } = await import("./bundle.js");
      await bundleFunctions(functionsDir, manifest, inputs);
      expect([...inputs].some(f => f.endsWith("step.ts"))).toBe(true);
      expect([...inputs].some(f => f.endsWith("unused.ts"))).toBe(false);
      await new Promise(resolve => setTimeout(resolve, 120));
      writeFileSync(join(physics, "step.ts"), 'export const step = (x: number) => x + 2;');
      await waitFor(() => changed.has("../src/physics/step.ts"), 15_000);
      expect((await runtime.runQuery("race:check", {})).value).toBe(3);
    } finally {
      runtime.close();
      storage.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  }, 20_000);

  test("rejects shared modules above the project and through directory symlinks", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-outside-"));
    try {
      const cwd = join(dir, "project");
      const functionsDir = join(cwd, "src", "backend");
      mkdirSync(functionsDir, { recursive: true });
      writeFileSync(join(dir, "outside.js"), 'export const value = 1;');
      symlinkSync(dir, join(cwd, "linked"), "junction");
      for (const path of ["../../../outside.js", "../../linked/outside.js"]) {
        writeFileSync(join(functionsDir, "race.js"), `import "${path}";`);
        const loaded = await stageAndLoadFunctions({ cwd, functionsDir, revision: 1 });
        expect(loaded.errors.some(e => e.file === "race.js")).toBe(true);
        expect(loaded.sharedFiles.size).toBe(0);
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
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

      // Ignore any initial notifications from staging the project on disk.
      reloads.length = 0;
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

      // Recursive filesystem notifications can be batched for several seconds under load.
      await waitFor(() => reloads.some(info => info.changedFiles.includes("greeter.ts")), 15_000);
      const r2 = await runtime.runQuery<string>("greeter:hello", { name: "World" });
      expect(r2.value).toBe("v2:World!");
      expect(mock.published.some((p) => p.topic === "__fn:reload" && p.event === "functions.reloaded")).toBe(true);
    } finally {
      runtime.close();
      storage.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  }, 20_000);
});

describe("DevStorage Phase 3 change log & CDC dedup (SQLite & JSON parity)", () => {
  for (const backend of ["sqlite", "json"] as const) {
    test(`[${backend}] records changes atomically, deduplicates by idempotencyKey, tracks cursors, and rolls back on abort`, async () => {
      const storage = await createDevStorage({ dbPath: ":memory:", backend });
      try {
        const schema = defineSchema({
          tasks: defineTable({
            title: v.string(),
            roomId: v.string(),
          }),
        });
        storage.appApplySchema(schema.toSnapshot());

        // Before/after image capture helpers
        const inserted = storage.appInsert("tasks", { title: "v1", roomId: "room-a" });
        const patched = storage.appPatchWithBefore("tasks", String(inserted._id), { title: "v2" });
        expect(patched.before.title).toBe("v1");
        expect(patched.after.title).toBe("v2");

        const replaced = storage.appReplaceWithBefore("tasks", String(inserted._id), {
          title: "v3",
          roomId: "room-b",
        });
        expect(replaced.before.title).toBe("v2");
        expect(replaced.before.roomId).toBe("room-a");
        expect(replaced.after.title).toBe("v3");
        expect(replaced.after.roomId).toBe("room-b");

        const deletedBefore = storage.appDeleteWithBefore("tasks", String(inserted._id));
        expect(deletedBefore?.title).toBe("v3");
        expect(storage.appDeleteWithBefore("tasks", String(inserted._id))).toBeNull();

        // Record changes with idempotencyKey and cursor
        const r1 = storage.appRecordChanges(
          [
            {
              table: "tasks",
              op: "insert",
              id: "t_1",
              before: null,
              after: { _id: "t_1", title: "One", roomId: "room-a" },
              ts: 1000,
            },
            {
              table: "tasks",
              op: "update",
              id: "t_1",
              before: { _id: "t_1", title: "One", roomId: "room-a" },
              after: { _id: "t_1", title: "One+", roomId: "room-a" },
              ts: 1001,
            },
          ],
          { source: "pg-main", cursor: "0/16B3748", idempotencyKey: "batch-1" },
        );
        expect(r1).toEqual({ accepted: 2, deduplicated: false, commitSeq: 2 });

        // Duplicate idempotencyKey returns deduplicated=true and same commitSeq
        const r1Dup = storage.appRecordChanges(
          [
            {
              table: "tasks",
              op: "insert",
              id: "t_1",
              before: null,
              after: { _id: "t_1", title: "One", roomId: "room-a" },
              ts: 1000,
            },
          ],
          { source: "pg-main", cursor: "0/16B3748", idempotencyKey: "batch-1" },
        );
        expect(r1Dup).toEqual({ accepted: 0, deduplicated: true, commitSeq: 2 });

        const status = storage.appGetChangeLogStatus();
        expect(status.latestSeq).toBe(2);
        expect(status.cursors).toHaveLength(1);
        expect(status.cursors[0]!.source).toBe("pg-main");
        expect(status.cursors[0]!.cursor).toBe("0/16B3748");
        expect(status.cursors[0]!.lastIdempotencyKey).toBe("batch-1");
        expect(status.cursors[0]!.lastSeq).toBe(2);

        const listed = storage.appListChangesSince(0);
        expect(listed).toHaveLength(2);
        expect(listed[0]!.commitSeq).toBe(1);
        expect(listed[1]!.commitSeq).toBe(2);
        expect(listed[1]!.before?.title).toBe("One");
        expect(listed[1]!.after?.title).toBe("One+");
        expect(storage.appListChangesSince(1)).toHaveLength(1);

        // Transaction rollback rolls back dev_change_log too!
        await expect(
          storage.appRunInTransaction(() => {
            storage.appRecordChanges(
              [
                {
                  table: "tasks",
                  op: "insert",
                  id: "t_rolled_back",
                  before: null,
                  after: { _id: "t_rolled_back", title: "Ghost", roomId: "room-a" },
                  ts: 2000,
                },
              ],
              { source: "mutation" },
            );
            throw new Error("rollback_change_log");
          }),
        ).rejects.toThrow("rollback_change_log");

        expect(storage.appGetChangeLogStatus().latestSeq).toBe(2);
        expect(storage.appListChangesSince(2)).toEqual([]);
      } finally {
        storage.close();
      }
    });
  }
});

describe("BackendRuntime Phase 3 fine-grained reactivity & atomic change log", () => {
  test("isolates Room A vs Room B deltas, handles predicate boundary moves, transformed queries, and rollbacks", async () => {
    const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
    const mock = createMockLiveBridge();
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-phase3-rt-"));

    const schema = defineSchema({
      tasks: defineTable({
        title: v.string(),
        done: v.boolean(),
        roomId: v.string(),
      }).index("by_room", ["roomId"]),
    });

    const listByRoom = query({
      args: { roomId: v.string() },
      handler: async (ctx, { roomId }) =>
        ctx.db
          .query("tasks")
          .withIndex("by_room", (q) => q.eq("roomId", roomId))
          .order("asc", "_creationTime")
          .collect(),
    });

    const getTask = query({
      args: { id: v.string() },
      handler: async (ctx, { id }) => ctx.db.get("tasks", id),
    });

    const firstByRoom = query({
      args: { roomId: v.string() },
      handler: async (ctx, { roomId }) =>
        ctx.db
          .query("tasks")
          .withIndex("by_room", (q) => q.eq("roomId", roomId))
          .first(),
    });

    const paginateByRoom = query({
      args: { roomId: v.string(), limit: v.int() },
      handler: async (ctx, { roomId, limit }) =>
        ctx.db
          .query("tasks")
          .withIndex("by_room", (q) => q.eq("roomId", roomId))
          .paginate({ limit }),
    });

    const listTitlesByRoom = query({
      args: { roomId: v.string() },
      handler: async (ctx, { roomId }) => {
        const rows = await ctx.db
          .query("tasks")
          .withIndex("by_room", (q) => q.eq("roomId", roomId))
          .collect();
        return rows.map((r) => String(r.title));
      },
    });

    const countByRoom = query({
      args: { roomId: v.string() },
      handler: async (ctx, { roomId }) =>
        ctx.db
          .query("tasks")
          .withIndex("by_room", (q) => q.eq("roomId", roomId))
          .count(),
    });

    const createTask = mutation({
      args: { title: v.string(), roomId: v.string(), fail: v.optional(v.boolean()) },
      handler: async (ctx, { title, roomId, fail }) => {
        const id = await ctx.db.insert("tasks", { title, done: false, roomId });
        if (fail) throw new Error("abort_mutation");
        return id;
      },
    });

    const moveTask = mutation({
      args: { id: v.string(), roomId: v.string(), title: v.optional(v.string()) },
      handler: async (ctx, { id, roomId, title }) => {
        await ctx.db.patch("tasks", id, {
          roomId,
          ...(title !== undefined ? { title } : {}),
        });
      },
    });

    const rawSqlUpdate = mutation({
      args: { title: v.string(), roomId: v.string() },
      handler: async (ctx, { title, roomId }) => {
        await ctx.db.sql("UPDATE tasks SET title = ? WHERE roomId = ?", [title, roomId]);
      },
    });

    const runtime = createBackendRuntime({
      cwd,
      functionsDir: join(cwd, "andromedus"),
      storage,
      liveBridge: mock.bridge,
    });

    try {
      runtime.registerModulesInMemory({
        schema,
        modules: {
          tasks: {
            listByRoom,
            getTask,
            firstByRoom,
            paginateByRoom,
            listTitlesByRoom,
            countByRoom,
            createTask,
            moveTask,
            rawSqlUpdate,
          },
        },
      });

      // 1. Subscribe Room A & Room B queries (row_list + transformed invalidate + row_first + row_paginated + count)
      const qRoomA = await runtime.runQuery<Array<Record<string, unknown>>>("tasks:listByRoom", {
        roomId: "room-a",
      });
      const qRoomB = await runtime.runQuery<Array<Record<string, unknown>>>("tasks:listByRoom", {
        roomId: "room-b",
      });
      const qTitlesA = await runtime.runQuery<string[]>("tasks:listTitlesByRoom", { roomId: "room-a" });
      const qTitlesB = await runtime.runQuery<string[]>("tasks:listTitlesByRoom", { roomId: "room-b" });
      const qFirstA = await runtime.runQuery("tasks:firstByRoom", { roomId: "room-a" });
      const qPageA = await runtime.runQuery("tasks:paginateByRoom", { roomId: "room-a", limit: 10 });
      const qCountB = await runtime.runQuery<number>("tasks:countByRoom", { roomId: "room-b" });

      expect(qRoomA.reactivity.mode).toBe("row_list");
      expect(qRoomB.reactivity.mode).toBe("row_list");
      expect(qTitlesA.reactivity.mode).toBe("invalidate");
      expect(qTitlesB.reactivity.mode).toBe("invalidate");
      expect(qFirstA.reactivity.mode).toBe("row_first");
      expect(qPageA.reactivity.mode).toBe("row_paginated");
      expect(qCountB.reactivity.mode).toBe("invalidate");
      expect(qRoomA.reactivity.subscriptionTopic).not.toBe(qRoomB.reactivity.subscriptionTopic);

      // 2. Mutate Room A -> Room A gets row.diff delta + Room A transformed query gets invalidated;
      //    Room B queries (both row_list, transformed, and count) receive ZERO messages!
      const created = await runtime.runMutation<string>("tasks:createTask", {
        title: "Alpha Task",
        roomId: "room-a",
      });
      expect(created.commitSeq).toBe(1);
      expect(created.deltaCount).toBe(3); // qRoomA (row_list), qFirstA (row_first empty->1), qPageA (row_paginated)
      expect(created.invalidationCount).toBe(1); // qTitlesA only!

      const roomADeltas = mock.published.filter(
        (p) => p.topic === qRoomA.reactivity.subscriptionTopic && p.event === ROW_DIFF_EVENT,
      );
      const roomBDeltas = mock.published.filter(
        (p) => p.topic === qRoomB.reactivity.subscriptionTopic,
      );
      expect(roomADeltas).toHaveLength(1);
      expect(roomBDeltas).toHaveLength(0);

      const roomAPayload = roomADeltas[0]!.payload as RowDiffPayload;
      expect(roomAPayload.mode).toBe("row_list");
      expect(roomAPayload.commitSeq).toBe(1);
      expect(roomAPayload.ops).toHaveLength(1);
      expect(roomAPayload.ops[0]!.op).toBe("upsert");

      // Patch client cache deterministically with applyRowDiffToCache
      const patchedRoomA = applyRowDiffToCache(qRoomA.value, roomAPayload, qRoomA.reactivity);
      expect(patchedRoomA.handled).toBe(true);
      if (patchedRoomA.handled) {
        expect((patchedRoomA.next as Array<{ title: string }>).map((t) => t.title)).toEqual([
          "Alpha Task",
        ]);
      }

      const flattenedInv = mock.invalidated.flat();
      expect(flattenedInv).toContain(qTitlesA.reactivity.subscriptionTopic);
      expect(flattenedInv).not.toContain(qTitlesB.reactivity.subscriptionTopic);
      expect(flattenedInv).not.toContain(qCountB.reactivity.subscriptionTopic);
      expect(flattenedInv).toContain("__fn:table:tasks");

      // 3. Point lookup (row_single)
      const qSingle = await runtime.runQuery<Record<string, unknown> | null>("tasks:getTask", {
        id: created.value,
      });
      expect(qSingle.reactivity.mode).toBe("row_single");

      // 4. Move row from Room A -> Room B:
      //    Room A gets { op: "remove" }, Room B gets { op: "upsert" }, qSingle gets { op: "set" }
      mock.published.length = 0;
      mock.invalidated.length = 0;

      const moved = await runtime.runMutation("tasks:moveTask", {
        id: created.value,
        roomId: "room-b",
        title: "Moved To B",
      });
      expect(moved.commitSeq).toBe(2);

      const roomAMoveDelta = mock.published.find(
        (p) => p.topic === qRoomA.reactivity.subscriptionTopic && p.event === ROW_DIFF_EVENT,
      );
      const roomBMoveDelta = mock.published.find(
        (p) => p.topic === qRoomB.reactivity.subscriptionTopic && p.event === ROW_DIFF_EVENT,
      );
      const singleMoveDelta = mock.published.find(
        (p) => p.topic === qSingle.reactivity.subscriptionTopic && p.event === ROW_DIFF_EVENT,
      );

      expect((roomAMoveDelta?.payload as RowDiffPayload).ops).toEqual([
        { op: "remove", id: created.value },
      ]);
      expect((roomBMoveDelta?.payload as RowDiffPayload).ops).toHaveLength(1);
      const roomBMoveOp = (roomBMoveDelta?.payload as RowDiffPayload).ops[0]!;
      expect(roomBMoveOp.op).toBe("upsert");
      if (roomBMoveOp.op === "upsert") {
        expect(roomBMoveOp.row.title).toBe("Moved To B");
        expect(roomBMoveOp.row.roomId).toBe("room-b");
      }
      expect((singleMoveDelta?.payload as RowDiffPayload).ops[0]!.op).toBe("set");

      // Both transformed queries were crossed, so both get invalidated
      const moveInv = mock.invalidated.flat();
      expect(moveInv).toContain(qTitlesA.reactivity.subscriptionTopic);
      expect(moveInv).toContain(qTitlesB.reactivity.subscriptionTopic);
      expect(moveInv).toContain(qCountB.reactivity.subscriptionTopic);

      // 5. Rollback rolls back BOTH tasks table AND dev_change_log AND emits ZERO WS deltas/invalidations!
      mock.published.length = 0;
      mock.invalidated.length = 0;
      const seqBeforeRollback = storage.appGetChangeLogStatus().latestSeq;

      await expect(
        runtime.runMutation("tasks:createTask", {
          title: "Should Rollback",
          roomId: "room-a",
          fail: true,
        }),
      ).rejects.toThrow("abort_mutation");

      expect(storage.appGetChangeLogStatus().latestSeq).toBe(seqBeforeRollback);
      expect(storage.appListChangesSince(seqBeforeRollback)).toEqual([]);
      expect(mock.published).toHaveLength(0);
      expect(mock.invalidated).toHaveLength(0);

      // 6. Raw SQL mutation conservatively invalidates active subscriptions on the mutated table
      mock.published.length = 0;
      mock.invalidated.length = 0;

      const sqlMut = await runtime.runMutation("tasks:rawSqlUpdate", {
        title: "Updated Via SQL",
        roomId: "room-b",
      });
      expect(sqlMut.invalidatedTables).toEqual(["tasks"]);
      expect(sqlMut.invalidationCount).toBeGreaterThanOrEqual(2);
      const sqlInvTopics = mock.invalidated.flat();
      expect(sqlInvTopics).toContain(qRoomA.reactivity.subscriptionTopic);
      expect(sqlInvTopics).toContain(qRoomB.reactivity.subscriptionTopic);

      // 7. External CDC ingestion through runtime.ingestCdc (with deduplication)
      mock.published.length = 0;
      mock.invalidated.length = 0;

      const cdc1 = await runtime.ingestCdc({
        source: "postgres-wal",
        cursor: "0/ABCD",
        idempotencyKey: "wal-tx-99",
        changes: [
          {
            table: "tasks",
            op: "insert",
            id: "ext_1",
            before: null,
            after: { _id: "ext_1", _creationTime: Date.now(), title: "From PG", done: false, roomId: "room-a" },
            ts: Date.now(),
          },
        ],
      });
      expect(cdc1.accepted).toBe(1);
      expect(cdc1.deduplicated).toBe(false);
      expect(cdc1.deltaCount).toBeGreaterThanOrEqual(1);
      expect(
        mock.published.some(
          (p) => p.topic === qRoomA.reactivity.subscriptionTopic && p.event === ROW_DIFF_EVENT,
        ),
      ).toBe(true);
      expect(
        mock.published.some((p) => p.topic === qRoomB.reactivity.subscriptionTopic),
      ).toBe(false);

      // Repeat same idempotencyKey -> deduplicated, zero WS events
      mock.published.length = 0;
      mock.invalidated.length = 0;
      const cdcDup = await runtime.ingestCdc({
        source: "postgres-wal",
        cursor: "0/ABCD",
        idempotencyKey: "wal-tx-99",
        changes: [
          {
            table: "tasks",
            op: "insert",
            id: "ext_1",
            before: null,
            after: { _id: "ext_1", _creationTime: Date.now(), title: "From PG", done: false, roomId: "room-a" },
            ts: Date.now(),
          },
        ],
      });
      expect(cdcDup).toEqual({
        accepted: 0,
        deduplicated: true,
        commitSeq: cdc1.commitSeq,
        matchedSubscriptions: 0,
        deltaCount: 0,
        invalidationCount: 0,
      });
      expect(mock.published).toHaveLength(0);
      expect(mock.invalidated).toHaveLength(0);

      const stats = runtime.getReactivityStats();
      expect(stats.activeSubscriptions).toBeGreaterThanOrEqual(7);
      expect(stats.totalDeltasPushed).toBeGreaterThanOrEqual(4);
      expect(stats.totalSkippedNonMatching).toBeGreaterThanOrEqual(1);
    } finally {
      runtime.close();
      storage.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  });
});

describe("Phase 4: Search, Vector Search, Storage, Schema History, Snapshots & External Workflows", () => {
  for (const backend of ["sqlite", "json"] as const) {
    test(`[${backend}] supports withSearchIndex, vectorSearch, schema fencing/history, and snapshots`, async () => {
      const cwd = mkdtempSync(join(tmpdir(), `andromedus-p4-fn-${backend}-`));
      const storage = await createDevStorage({ dbPath: ":memory:", backend });
      const mock = createMockLiveBridge();
      const runtime = createBackendRuntime({
        cwd,
        functionsDir: join(cwd, "andromedus"),
        storage,
        liveBridge: mock.bridge,
      });

      try {
        const schemaV1 = defineSchema({
          articles: defineTable({
            title: v.string(),
            body: v.string(),
            category: v.string(),
            published: v.boolean(),
            embedding: v.array(v.number()),
          })
            .searchIndex("search_body", {
              searchField: "body",
              filterFields: ["category", "published"],
            })
            .vectorIndex("by_embedding", {
              vectorField: "embedding",
              dimensions: 3,
              filterFields: ["category"],
            }),
        });

        runtime.registerModulesInMemory({
          schema: schemaV1,
          modules: {
            articles: {
              create: mutation({
                args: {
                  title: v.string(),
                  body: v.string(),
                  category: v.string(),
                  published: v.boolean(),
                  embedding: v.array(v.number()),
                },
                handler: async (ctx, args) => {
                  return ctx.db.insert("articles", args);
                },
              }),
              search: query({
                args: {
                  q: v.string(),
                  category: v.optional(v.string()),
                  onlyPublished: v.optional(v.boolean()),
                  limit: v.optional(v.int()),
                },
                handler: async (ctx, args) => {
                  let qb = ctx.db.query("articles").withSearchIndex("search_body", (s) => {
                    let next = s.search("body", args.q);
                    if (args.category !== undefined) {
                      next = next.eq("category", args.category);
                    }
                    return next;
                  });
                  if (args.onlyPublished) {
                    qb = qb.filter((f) => f.eq("published", true));
                  }
                  if (args.limit !== undefined) {
                    return qb.take(args.limit);
                  }
                  return qb.collect();
                },
              }),
              searchFirst: query({
                args: { q: v.string() },
                handler: async (ctx, args) => {
                  return ctx.db
                    .query("articles")
                    .withSearchIndex("search_body", (s) => s.search("body", args.q))
                    .first();
                },
              }),
              searchCount: query({
                args: { q: v.string() },
                handler: async (ctx, args) => {
                  return ctx.db
                    .query("articles")
                    .withSearchIndex("search_body", (s) => s.search("body", args.q))
                    .count();
                },
              }),
              semanticSearch: query({
                args: {
                  vector: v.array(v.number()),
                  category: v.optional(v.string()),
                  minScore: v.optional(v.number()),
                  limit: v.optional(v.int()),
                },
                handler: async (ctx, args) => {
                  return ctx.db.vectorSearch("articles", "by_embedding", {
                    vector: args.vector,
                    ...(args.category !== undefined ? { filter: { category: args.category } } : {}),
                    ...(args.minScore !== undefined ? { minScore: args.minScore } : {}),
                    ...(args.limit !== undefined ? { limit: args.limit } : {}),
                  });
                },
              }),
              remove: mutation({
                args: { id: v.string() },
                handler: async (ctx, args) => ctx.db.delete("articles", args.id),
              }),
            },
          },
        });

        const id1 = (
          await runtime.runMutation<string>("articles:create", {
            title: "Edge Realtime Guide",
            body: "Andromedus realtime edge database syncs SQLite state with zero latency",
            category: "tech",
            published: true,
            embedding: [1, 0, 0],
          })
        ).value;
        const id2 = (
          await runtime.runMutation<string>("articles:create", {
            title: "Draft Realtime Notes",
            body: "Realtime architecture draft notes for distributed edge syncing",
            category: "tech",
            published: false,
            embedding: [0.85, 0.52, 0],
          })
        ).value;
        await runtime.runMutation("articles:create", {
          title: "Sourdough Baking",
          body: "Realtime bread fermentation guide with wild yeast starter",
          category: "food",
          published: true,
          embedding: [0, 0, 1],
        });

        // 1. Direct appSearch engine verification (FTS5 on sqlite, token on json)
        const directSearch = storage.appSearch("articles", {
          indexName: "search_body",
          query: "realtime edge",
          filter: { category: "tech" },
        });
        expect(directSearch.engine).toBe(backend === "sqlite" ? "fts5" : "token");
        expect(directSearch.items).toHaveLength(2);

        // 2. withSearchIndex inside query + chained filter + take + first + count + readTables tracking
        const searchAll = await runtime.runQuery<Array<{ _id: string; title: string }>>(
          "articles:search",
          { q: "realtime", category: "tech", onlyPublished: true },
        );
        expect(searchAll.tables).toEqual(["articles"]);
        expect(searchAll.reactivity.tables).toEqual(["articles"]);
        expect(searchAll.value).toHaveLength(1);
        expect(searchAll.value[0]!._id).toBe(id1);

        const searchTake = await runtime.runQuery<Array<{ _id: string }>>("articles:search", {
          q: "realtime",
          limit: 2,
        });
        expect(searchTake.value).toHaveLength(2);

        const searchFirst = await runtime.runQuery<{ _id: string } | null>("articles:searchFirst", {
          q: "sourdough fermentation yeast",
        });
        expect(searchFirst.value).not.toBeNull();
        expect(searchFirst.tables).toEqual(["articles"]);

        const searchCount = await runtime.runQuery<number>("articles:searchCount", {
          q: "realtime",
        });
        expect(searchCount.value).toBe(3);

        // 3. vectorSearch (cosine ranking + filter + minScore + readTables tracking)
        const vecHits = await runtime.runQuery<Array<{ _id: string; _score: number; doc: { title: string } }>>(
          "articles:semanticSearch",
          { vector: [1, 0, 0], category: "tech", minScore: 0.7 },
        );
        expect(vecHits.tables).toEqual(["articles"]);
        expect(vecHits.value).toHaveLength(2);
        expect(vecHits.value[0]!._id).toBe(id1);
        expect(vecHits.value[0]!._score).toBeCloseTo(1, 5);
        expect(vecHits.value[1]!._id).toBe(id2);
        expect(vecHits.value[1]!._score).toBeGreaterThan(0.8);

        // Dimension mismatch rejects with invalid
        await expect(
          runtime.runQuery("articles:semanticSearch", { vector: [1, 0] }),
        ).rejects.toThrow(/dimensions/i);

        // 4. Schema compatibility fencing & history
        const schemaV2Breaking = defineSchema({
          articles: defineTable({
            title: v.string(),
            // dropped `body`, `category`, `published`, `embedding`
          }),
        });

        // Wrong expectedVersion -> 409 conflict
        let versionErr: unknown;
        try {
          storage.appApplySchema(schemaV1.toSnapshot(), { expectedVersion: 99 });
        } catch (err) {
          versionErr = err;
        }
        expect(versionErr).toBeInstanceOf(AndromedusError);
        expect((versionErr as AndromedusError).status).toBe(409);

        // Breaking change blocked without allowBreaking
        let breakingErr: unknown;
        try {
          storage.appApplySchema(schemaV2Breaking.toSnapshot());
        } catch (err) {
          breakingErr = err;
        }
        expect(breakingErr).toBeInstanceOf(AndromedusError);
        expect((breakingErr as AndromedusError).status).toBe(409);
        expect(
          ((breakingErr as AndromedusError).details as { compatibility?: { safe: boolean } })?.compatibility?.safe,
        ).toBe(false);

        // Safe additive column with expectedVersion === 1 succeeds
        const schemaV2Safe = defineSchema({
          articles: defineTable({
            title: v.string(),
            body: v.string(),
            category: v.string(),
            published: v.boolean(),
            embedding: v.array(v.number()),
            author: v.optional(v.string()),
          })
            .searchIndex("search_body", {
              searchField: "body",
              filterFields: ["category", "published"],
            })
            .vectorIndex("by_embedding", {
              vectorField: "embedding",
              dimensions: 3,
              filterFields: ["category"],
            }),
        });
        const appliedSafe = storage.appApplySchema(schemaV2Safe.toSnapshot(), { expectedVersion: 1 });
        expect(appliedSafe.version).toBe(2);
        expect(appliedSafe.compatibility.safe).toBe(true);

        const history = storage.appGetSchemaHistory();
        expect(history.length).toBeGreaterThanOrEqual(2);
        expect(history[0]!.version).toBe(2);
        expect(history[1]!.version).toBe(1);

        // 5. Snapshots & Restore
        const snap = storage.appCreateSnapshot("before-delete");
        expect(snap.rowCount).toBe(3);
        expect(snap.tableCount).toBe(1);
        expect(snap.label).toBe("before-delete");
        expect(storage.appListSnapshots().some((s) => s.id === snap.id)).toBe(true);

        // Delete 2 rows
        await runtime.runMutation("articles:remove", { id: id1 });
        await runtime.runMutation("articles:remove", { id: id2 });
        expect(storage.appQuery("articles").items).toHaveLength(1);

        // Restore snapshot
        const restored = storage.appRestoreSnapshot(snap.id);
        expect(restored.ok).toBe(true);
        expect(restored.restoredRows).toBe(3);
        expect(restored.restoredTables).toEqual(["articles"]);
        expect(restored.restoredChanges.length).toBeGreaterThanOrEqual(2);
        expect(storage.appQuery("articles").items).toHaveLength(3);
      } finally {
        runtime.close();
        storage.close();
        rmSync(cwd, { recursive: true, force: true });
      }
    });
  }

  test("ctx.storage works across action, mutation, and query with disk blobs, multipart, and quota", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-p4-storage-"));
    const dbPath = join(cwd, ".andromedus", "dev.db");
    const storage = await createDevStorage({ dbPath, backend: "sqlite" });
    const mock = createMockLiveBridge();
    const runtime = createBackendRuntime({
      cwd,
      functionsDir: join(cwd, "andromedus"),
      storage,
      liveBridge: mock.bridge,
    });

    try {
      runtime.registerModulesInMemory({
        modules: {
          files: {
            upload: action({
              args: { text: v.string(), access: v.optional(v.string()) },
              handler: async (ctx, args) => {
                const meta = await ctx.storage.store(args.text, {
                  contentType: "text/plain",
                  access: (args.access as "public" | "private" | "signed" | undefined) ?? "private",
                  metadata: { source: "unit-test" },
                });
                const fetched = await ctx.storage.get(meta.storageId);
                return {
                  meta,
                  roundTrip: fetched ? new TextDecoder().decode(fetched.bytes) : null,
                };
              },
            }),
            multipart: action({
              args: { part1: v.string(), part2: v.string() },
              handler: async (ctx, args) => {
                const init = await ctx.storage.createMultipartUpload({
                  contentType: "text/plain",
                  metadata: { kind: "mp" },
                });
                const p1 = await ctx.storage.uploadPart(
                  init.uploadId,
                  1,
                  new TextEncoder().encode(args.part1),
                );
                const p2 = await ctx.storage.uploadPart(
                  init.uploadId,
                  2,
                  new TextEncoder().encode(args.part2),
                );
                const completed = await ctx.storage.completeMultipartUpload(init.uploadId, [
                  { partNumber: 1, etag: p1.etag },
                  { partNumber: 2, etag: p2.etag },
                ]);
                const got = await ctx.storage.get(completed.storageId);
                return {
                  completed,
                  text: got ? new TextDecoder().decode(got.bytes) : null,
                };
              },
            }),
            inspect: query({
              args: { storageId: v.string() },
              handler: async (ctx, args) => {
                const meta = await ctx.storage.getMetadata(args.storageId);
                const url = await ctx.storage.getUrl(args.storageId);
                const all = await ctx.storage.list();
                return { meta, url, count: all.length };
              },
            }),
            remove: mutation({
              args: { storageId: v.string() },
              handler: async (ctx, args) => {
                const uploadUrl = await ctx.storage.generateUploadUrl({ contentType: "image/png" });
                const deleted = await ctx.storage.delete(args.storageId);
                return { uploadUrl: uploadUrl.uploadUrl, deleted };
              },
            }),
          },
        },
      });

      const uploaded = await runtime.runAction<{
        meta: { storageId: string; sha256: string; sizeBytes: number };
        roundTrip: string | null;
      }>("files:upload", { text: "hello blob disk!" });

      expect(uploaded.value.roundTrip).toBe("hello blob disk!");
      expect(uploaded.value.meta.sha256).toBe(
        createHash("sha256").update("hello blob disk!").digest("hex"),
      );
      expect(existsSync(join(cwd, ".andromedus", "blobs", uploaded.value.meta.storageId))).toBe(true);

      const mp = await runtime.runAction<{
        completed: { storageId: string; sizeBytes: number };
        text: string | null;
      }>("files:multipart", { part1: "chunk-one-", part2: "chunk-two" });
      expect(mp.value.text).toBe("chunk-one-chunk-two");
      expect(mp.value.completed.sizeBytes).toBe("chunk-one-chunk-two".length);

      const inspected = await runtime.runQuery<{
        meta: { storageId: string } | null;
        url: string | null;
        count: number;
      }>("files:inspect", { storageId: uploaded.value.meta.storageId });
      expect(inspected.value.meta?.storageId).toBe(uploaded.value.meta.storageId);
      expect(inspected.value.url).toContain(uploaded.value.meta.storageId);
      expect(inspected.value.count).toBe(2);

      // Quota enforcement directly on storage
      expect(() =>
        storage.storagePutFile({
          bytes: new Uint8Array(100),
          contentType: "application/octet-stream",
          maxStorageBytes: 50,
        }),
      ).toThrow(/quota/i);

      const removed = await runtime.runMutation<{ uploadUrl: string; deleted: boolean }>(
        "files:remove",
        { storageId: uploaded.value.meta.storageId },
      );
      expect(removed.value.deleted).toBe(true);
      expect(removed.value.uploadUrl).toContain("/storage/upload?token=");
      expect(existsSync(join(cwd, ".andromedus", "blobs", uploaded.value.meta.storageId))).toBe(false);
    } finally {
      runtime.close();
      storage.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  });

  test("step.dispatchExternal dispatches external compute and replays completed step output", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-p4-wf-"));
    const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
    const mock = createMockLiveBridge();
    const dispatchedCalls: Array<{ url: string; body: Record<string, unknown> }> = [];
    const runtime = createBackendRuntime({
      cwd,
      functionsDir: join(cwd, "andromedus"),
      storage,
      liveBridge: mock.bridge,
      fetch: async (input, init) => {
        dispatchedCalls.push({
          url: String(input),
          body: JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>,
        });
        return new Response(JSON.stringify({ accepted: true }), { status: 202 });
      },
    });

    try {
      const videoPipeline = defineWorkflow({
        name: "video-pipeline",
        args: { sourceId: v.string() },
        handler: async (ctx, params) => {
          const prep = await ctx.step.do("prepare", () => ({ ready: params.sourceId }));
          const encoded = await ctx.step.dispatchExternal<{ url: string }>("transcode", {
            url: "https://gpu.example.com/render",
            payload: { source: prep.ready },
          });
          return { prep, encoded };
        },
      });

      runtime.registerModulesInMemory({
        modules: {
          workflows: { videoPipeline },
        },
      });

      const wfId = "wf_ext_test_1";
      const now = Date.now();
      storage.workflowCreate({
        hub: `wf:${wfId}`,
        id: wfId,
        name: "video-pipeline",
        status: "running",
        params: JSON.stringify({ sourceId: "clip_42" }),
        output: null,
        error: null,
        wakeAt: null,
        waitingEventType: null,
        waitingStepName: null,
        waitingTimeoutAt: null,
        createdAt: now,
        updatedAt: now,
        completedAt: null,
      });

      const firstRun = await runtime.runWorkflow<{
        prep: { ready: string };
        encoded: { status: string; stepName: string };
      }>("video-pipeline", wfId, { sourceId: "clip_42" });

      expect(firstRun.prep).toEqual({ ready: "clip_42" });
      expect(firstRun.encoded.status).toBe("waiting_callback");
      expect(dispatchedCalls).toHaveLength(1);
      expect(dispatchedCalls[0]!.url).toBe("https://gpu.example.com/render");
      expect(dispatchedCalls[0]!.body.payload).toEqual({ source: "clip_42" });

      // Simulate external runner completing the step
      const stepRow = storage.workflowGetStep(`wf:${wfId}`, wfId, "transcode")!;
      expect(stepRow.status).toBe("waiting_callback");
      storage.workflowUpsertStep({
        ...stepRow,
        status: "completed",
        output: JSON.stringify({ url: "https://cdn.example.com/clip_42.mp4" }),
        completedAt: Date.now(),
        durationMs: 120,
      });

      // Replay workflow -> cached output returned without re-dispatching external URL!
      const replay = await runtime.runWorkflow<{
        prep: { ready: string };
        encoded: { url: string };
      }>("video-pipeline", wfId, { sourceId: "clip_42" });
      expect(replay.encoded).toEqual({ url: "https://cdn.example.com/clip_42.mp4" });
      expect(dispatchedCalls).toHaveLength(1);
    } finally {
      runtime.close();
      storage.close();
      rmSync(cwd, { recursive: true, force: true });
    }
  });

  test("keyset pagination stays stable under head inserts, cursor-row deletes, and same-ms ties on SQLite and JSON", async () => {
    const schema = defineSchema({
      feed: defineTable({
        roomId: v.string(),
        body: v.string(),
        rank: v.int(),
      }).index("by_room", ["roomId"]),
    });

    for (const backend of ["sqlite", "json"] as const) {
      const dir = mkdtempSync(join(tmpdir(), `andromedus-keyset-${backend}-`));
      const storage = await createDevStorage({
        dbPath: join(dir, "dev.db"),
        backend,
      });
      try {
        storage.appApplySchema(schema.toSnapshot());

        // Seed 6 items with distinct descending ranks (10..60)
        for (let i = 1; i <= 6; i += 1) {
          storage.appInsert("feed", { roomId: "r1", body: `m${i}`, rank: i * 10 });
        }

        // Page 1 (desc by rank, limit 3) -> [m6, m5, m4]
        const p1 = storage.appQuery("feed", {
          order: { direction: "desc", field: "rank" },
          limit: 3,
        });
        expect(p1.items.map((r) => r.body)).toEqual(["m6", "m5", "m4"]);
        expect(p1.isDone).toBe(false);
        expect(p1.nextCursor).not.toBeNull();

        // Insert 2 brand-new items ahead of Page 1 BEFORE loading Page 2
        storage.appInsert("feed", { roomId: "r1", body: "m7", rank: 70 });
        storage.appInsert("feed", { roomId: "r1", body: "m8", rank: 80 });

        // Page 2 using p1.nextCursor MUST return exact next 3 unseen items [m3, m2, m1]
        // with zero overlap and zero under-fetch!
        const p2 = storage.appQuery("feed", {
          order: { direction: "desc", field: "rank" },
          limit: 3,
          cursor: p1.nextCursor,
        });
        expect(p2.items.map((r) => r.body)).toEqual(["m3", "m2", "m1"]);
        expect(p2.isDone).toBe(true);
        expect(p2.nextCursor).toBeNull();

        // Delete the Page 1 boundary row (m4) and re-fetch Page 2 using the same cursor ->
        // keyset cursor still starts cleanly at [m3, m2, m1] without skipping or crashing
        storage.appDelete("feed", String(p1.items[2]!._id));
        const p2AfterDelete = storage.appQuery("feed", {
          order: { direction: "desc", field: "rank" },
          limit: 3,
          cursor: p1.nextCursor,
        });
        expect(p2AfterDelete.items.map((r) => r.body)).toEqual(["m3", "m2", "m1"]);
        expect(p2AfterDelete.isDone).toBe(true);

        // Same-millisecond / same-sort-key tie-breaker parity between storage and client row.diff
        for (let i = 1; i <= 5; i += 1) {
          storage.appInsert("feed", { roomId: "tie-room", body: `tie-${i}`, rank: 500 });
        }

        for (const direction of ["desc", "asc"] as const) {
          const order = { direction, field: "rank" as const };
          const allServer = storage.appQuery("feed", {
            where: { roomId: "tie-room" },
            order,
          });
          const ids = allServer.items.map((r) => String(r._id));
          // With equal rank=500, _id tie-breaker is ALWAYS ascending for both asc & desc
          expect(ids).toEqual([...ids].sort());

          // Paginating 2 at a time across tied rows yields every row once in exact order
          const collected: string[] = [];
          let cursor: string | null = null;
          for (let guard = 0; guard < 5; guard += 1) {
            const page = storage.appQuery("feed", {
              where: { roomId: "tie-room" },
              order,
              limit: 2,
              cursor,
            });
            collected.push(...page.items.map((r) => String(r._id)));
            cursor = page.nextCursor;
            if (page.isDone) break;
          }
          expect(collected).toEqual(ids);

          // Client-side applyRowDiffToCache and applyRowDiffToPaginatedPages match storage order 100%
          const initial = allServer.items.slice(0, 3);
          const remaining = allServer.items.slice(3);
          const diff: RowDiffPayload = {
            table: "feed",
            mode: "row_list",
            commitSeq: 1,
            ops: remaining.map((row) => ({ op: "upsert" as const, id: String(row._id), row })),
          };
          const patched = applyRowDiffToCache(initial, diff, {
            mode: "row_list",
            table: "feed",
            order,
          });
          expect(patched.handled).toBe(true);
          if (patched.handled) {
            expect((patched.next as Array<{ _id: string }>).map((r) => r._id)).toEqual(ids);
          }

          const paginatedDiff: RowDiffPayload = {
            table: "feed",
            mode: "row_paginated",
            commitSeq: 2,
            ops: remaining.map((row) => ({ op: "upsert" as const, id: String(row._id), row })),
          };
          const patchedPages = applyRowDiffToPaginatedPages(
            [{ items: initial, nextCursor: null, isDone: true }],
            paginatedDiff,
            { order },
          );
          expect(patchedPages.handled).toBe(true);
          if (patchedPages.handled) {
            expect(
              flattenPaginatedPages(patchedPages.pages).map((r) => String(r._id)),
            ).toEqual(ids);
          }
        }
      } finally {
        storage.close();
        rmSync(dir, { recursive: true, force: true });
      }
    }
  });

  test("suppressNodeSqliteExperimentalWarning filters only SQLite ExperimentalWarning", () => {
    const sym = Symbol.for("andromedus.sqliteWarningFilterInstalled");
    const proc = process as unknown as Record<symbol, unknown> & {
      emitWarning: (...args: unknown[]) => void;
    };
    const prevEmit = proc.emitWarning;
    const prevFlag = proc[sym];
    const forwarded: unknown[][] = [];
    try {
      delete proc[sym];
      proc.emitWarning = (...args: unknown[]) => {
        forwarded.push(args);
      };
      suppressNodeSqliteExperimentalWarning();
      // Calling twice must remain idempotent
      suppressNodeSqliteExperimentalWarning();

      process.emitWarning(
        "SQLite is an experimental feature and might change at any time",
        "ExperimentalWarning",
      );
      process.emitWarning(
        "SQLite is an experimental feature",
        { type: "ExperimentalWarning" },
      );
      process.emitWarning("Custom experimental feature", "ExperimentalWarning");
      process.emitWarning("Deprecated API", "DeprecationWarning");

      expect(forwarded).toHaveLength(2);
      expect(forwarded[0]![0]).toBe("Custom experimental feature");
      expect(forwarded[1]![0]).toBe("Deprecated API");
    } finally {
      proc.emitWarning = prevEmit;
      if (prevFlag === undefined) {
        delete proc[sym];
      } else {
        proc[sym] = prevFlag;
      }
    }
  });
});

describe("Track 4 Hardening: SQL sandbox bypasses, native SQLite aggregate(), and AppError", () => {
  test("blocks quoted-identifier apostrophe bypasses, parenthesized table lists, INDEXED BY, schema-qualified refs, and FTS shadow tables", async () => {
    const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
    try {
      const schema = defineSchema({
        todos: defineTable({
          title: v.string(),
          done: v.boolean(),
        })
          .index("by_done", ["done"])
          .searchIndex("search_title", { searchField: "title" }),
      });
      storage.appApplySchema(schema.toSnapshot());
      storage.appInsert("todos", { title: "ship security fix", done: false });

      // 1. Quoted identifiers containing apostrophes MUST NOT toggle literal mode
      const quotedIdentifierBypasses = [
        `SELECT "foo'bar", * FROM dev_kv WHERE 'x' = "a'b"`,
        `SELECT "a'b" FROM dev_kv -- '`,
        `SELECT "x' FROM todos WHERE '1'='1" FROM dev_kv`,
        `SELECT \`foo'bar\` FROM dev_kv WHERE 'x' = \`a'b\``,
        `SELECT \`a'b\` FROM sqlite_master`,
        `SELECT [foo'bar] FROM dev_kv`,
        `SELECT [a'b] FROM sqlite_schema`,
        `SELECT "foo""'bar" FROM dev_kv`,
        `SELECT "a'b" FROM todos; DROP TABLE todos`,
      ];
      for (const sql of quotedIdentifierBypasses) {
        expect(() => storage.appSqlQuery(sql)).toThrow(AndromedusError);
      }

      // 2. Parenthesized table lists, INDEXED BY / NOT INDEXED, schema-qualified refs, FTS shadow tables
      const advancedBypasses = [
        `SELECT * FROM (dev_kv)`,
        `SELECT * FROM ((sqlite_master))`,
        `SELECT * FROM (todos, dev_kv)`,
        `SELECT * FROM (todos JOIN dev_kv ON 1=1)`,
        `SELECT * FROM todos NOT INDEXED, dev_kv`,
        `SELECT * FROM todos INDEXED BY idx_todos_by_done, sqlite_master`,
        `SELECT * FROM temp.sqlite_master`,
        `SELECT * FROM temp.todos`,
        `SELECT * FROM "temp"."todos"`,
        `SELECT * FROM main.dev_kv`,
        `SELECT * FROM main."dev_kv"`,
        `SELECT * FROM main.sqlite_master`,
        `SELECT * FROM fts_todos_search_title`,
        `SELECT * FROM fts_todos_search_title_data`,
        `SELECT * FROM todos_fts_content`,
        `SELECT * FROM todos_fts_idx`,
        `SELECT * FROM pragma_table_info('todos')`,
        `SELECT sqlite_version()`,
        `SELECT load_extension('evil')`,
        `SELECT 'unterminated`,
        `SELECT "unterminated FROM todos`,
        `SELECT [unterminated FROM todos`,
        `SELECT /* unterminated */ * FROM dev_kv`,
        `SELECT /* unterminated`,
      ];
      for (const sql of advancedBypasses) {
        expect(() => storage.appSqlQuery(sql)).toThrow(AndromedusError);
      }

      // 3. Valid queries with parenthesized table, NOT INDEXED, main.todos, and string literal containing keywords
      const validParen = storage.appSqlQuery("SELECT title FROM (todos)");
      expect(validParen.tables).toEqual(["todos"]);
      expect(validParen.rows).toHaveLength(1);

      const validNotIndexed = storage.appSqlQuery("SELECT title FROM todos NOT INDEXED");
      expect(validNotIndexed.tables).toEqual(["todos"]);
      expect(validNotIndexed.rows).toHaveLength(1);

      const validMain = storage.appSqlQuery("SELECT title FROM main.todos");
      expect(validMain.tables).toEqual(["todos"]);
      expect(validMain.rows).toHaveLength(1);

      // String literal containing 'DELETE' must not confuse read-only SQL classification
      expect(isReadOnlyAppSql("WITH t AS (SELECT 'DELETE' AS verb) SELECT * FROM t")).toBe(true);
      expect(isReadOnlyAppSql(`SELECT "DELETE'ME" FROM todos`)).toBe(true);
      expect(isReadOnlyAppSql("WITH t AS (SELECT 1) DELETE FROM todos")).toBe(false);
    } finally {
      storage.close();
    }
  });

  test("pushes aggregate() to native SQLite with exact empty-table, null, index, where, and filter parity across SQLite and JSON", async () => {
    const schema = defineSchema({
      orders: defineTable({
        room: v.string(),
        amount: v.optional(v.number()),
        label: v.string(),
      }).index("by_room", ["room"]),
    });

    for (const backend of ["sqlite", "json"] as const) {
      const dir = mkdtempSync(join(tmpdir(), `andromedus-agg-${backend}-`));
      const storage = await createDevStorage({
        dbPath: backend === "sqlite" ? ":memory:" : join(dir, "state.json"),
        backend,
      });
      const mock = createMockLiveBridge();
      const rt = createBackendRuntime({
        cwd: dir,
        functionsDir: join(dir, "andromedus"),
        storage,
        liveBridge: mock.bridge,
      });

      const aggByRoom = query({
        args: { room: v.string(), minAmount: v.optional(v.number()) },
        handler: async (ctx, { room, minAmount }) => {
          let q = ctx.db.query("orders").withIndex("by_room", (idx) => idx.eq("room", room));
          if (minAmount !== undefined) {
            q = q.filter((f) => f.gte(f.field("amount"), minAmount));
          }
          return q.aggregate({
            count: true,
            sum: "amount",
            avg: "amount",
            min: "amount",
            max: "label",
          });
        },
      });

      const aggBadCol = query({
        args: {},
        handler: async (ctx) =>
          ctx.db.query("orders").aggregate({ sum: "label" as any }),
      });

      const aggMissingCol = query({
        args: {},
        handler: async (ctx) =>
          ctx.db.query("orders").aggregate({ sum: "nonexistent; DROP TABLE orders" as any }),
      });

      rt.registerModulesInMemory({
        schema,
        modules: {
          orders: { aggByRoom, aggBadCol, aggMissingCol },
        },
      });

      try {
        // 1. Empty table -> count: 0, sum/avg/min/max: null
        const emptyRes = await rt.runQuery("orders:aggByRoom", { room: "A" });
        expect(emptyRes.value).toEqual({ count: 0, sum: null, avg: null, min: null, max: null });
        expect(emptyRes.tables).toEqual(["orders"]);

        // 2. Rows with NULL optional numeric column -> count reflects all rows, numeric ops null
        storage.appInsert("orders", { room: "NULLS", label: "alpha" });
        storage.appInsert("orders", { room: "NULLS", label: "zeta" });
        const nullRes = await rt.runQuery("orders:aggByRoom", { room: "NULLS" });
        expect(nullRes.value).toEqual({ count: 2, sum: null, avg: null, min: null, max: "zeta" });

        // 3. Populated rows with index + where + filter
        storage.appInsert("orders", { room: "A", amount: 10, label: "alpha" });
        storage.appInsert("orders", { room: "A", amount: 20, label: "beta" });
        storage.appInsert("orders", { room: "A", amount: 30, label: "gamma" });
        storage.appInsert("orders", { room: "B", amount: 100, label: "omega" });

        const roomARes = await rt.runQuery("orders:aggByRoom", { room: "A" });
        expect(roomARes.value).toEqual({ count: 3, sum: 60, avg: 20, min: 10, max: "gamma" });

        const filteredRes = await rt.runQuery("orders:aggByRoom", { room: "A", minAmount: 20 });
        expect(filteredRes.value).toEqual({ count: 2, sum: 50, avg: 25, min: 20, max: "gamma" });

        // 4. Rejects non-numeric sum() and unknown / injection column names
        await expect(rt.runQuery("orders:aggBadCol", {})).rejects.toThrow(AndromedusError);
        await expect(rt.runQuery("orders:aggMissingCol", {})).rejects.toThrow(AndromedusError);
      } finally {
        rt.close();
        storage.close();
        rmSync(dir, { recursive: true, force: true });
      }
    }
  });

  test("normalizeFunctionError serializes AppError codes, statuses, and details.data canonically", () => {
    const cases: Array<[AppError, number, AndromedusError["code"]]> = [
      [new AppError("Login required", { code: "unauthorized", data: { step: "mfa" } }), 401, "unauthorized"],
      [new AppError("Admins only", { code: "forbidden", data: { role: "guest" } }), 403, "forbidden"],
      [new AppError("Missing item", { code: "not_found", data: { id: "x1" } }), 404, "not_found"],
      [new AppError("Already exists", { code: "conflict", data: { slug: "dup" } }), 409, "conflict"],
      [new AppError("Bad input", { code: "invalid", data: { field: "email" } }), 400, "invalid"],
      [new AppError("Slow down", { code: "limit_exceeded", data: { retryAfter: 30 } }), 429, "limit_exceeded"],
    ];

    for (const [err, expectedStatus, expectedCode] of cases) {
      const norm = normalizeFunctionError(err);
      expect(norm.status).toBe(expectedStatus);
      expect(norm.code).toBe(expectedCode);
      expect(norm.message).toBe(err.message);
      expect(norm.details).toEqual({ data: err.data });
    }

    // Plain Error still maps to 500 internal without details
    const plain = normalizeFunctionError(new Error("boom"));
    expect(plain).toEqual({ code: "internal", status: 500, message: "boom" });
  });

  test("SQL sandbox blocks self-referential INSERT/REPLACE ... SELECT self-doubling mutations", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-self-double-"));
    const storage = await createDevStorage({ dbPath: ":memory:", backend: "sqlite" });
    try {
      const schema = defineSchema({
        todos: defineTable({ title: v.string() }),
      });
      storage.appApplySchema(schema.toSnapshot());
      storage.appInsert("todos", { title: "one" });

      const selfDoublingQueries = [
        `INSERT INTO todos (_id, _creationTime, title) SELECT _id || '_2', _creationTime, title FROM todos`,
        `INSERT INTO todos (_id, _creationTime, title) SELECT _id || '_2', _creationTime, title FROM (todos)`,
        `REPLACE INTO todos (_id, _creationTime, title) SELECT _id || '_2', _creationTime, title FROM (todos)`,
        `WITH x AS (SELECT * FROM (todos)) INSERT INTO todos (_id, _creationTime, title) SELECT _id || '_2', _creationTime, title FROM x`,
        `WITH todos AS (SELECT * FROM todos) INSERT INTO todos (_id, _creationTime, title) SELECT _id || '_2', _creationTime, title FROM todos`,
      ];

      for (const sql of selfDoublingQueries) {
        let threw: unknown = null;
        try {
          storage.appSqlMutate(sql, []);
        } catch (err) {
          threw = err;
        }
        expect(threw).toBeInstanceOf(AndromedusError);
        expect((threw as AndromedusError).code).toBe("forbidden");
        expect((threw as AndromedusError).status).toBe(403);
      }
      expect(storage.appSqlQuery(`SELECT COUNT(*) AS c FROM todos`, []).rows[0]?.c).toBe(1);
    } finally {
      storage.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});


describe("authoritative sessions", () => {
  for (const backend of ["sqlite", "json"] as const) {
    test(`${backend}: ordered inputs, atomic reward and cold recovery fencing`, async () => {
      const storage = await createDevStorage({ dbPath: ":memory:", backend });
      const runtime = createBackendRuntime({
        cwd: process.cwd(), functionsDir: "andromedus", storage, liveBridge: createMockLiveBridge().bridge,
      });
      let fail = true;
      let allowed = true;
      const play = defineSession({
        version: "v1", players: () => allowed ? ["a", "b"] : ["b"],
        input: v.int(), initial: () => 0, checkpointEvery: 2,
        apply: (score, n) => score + n,
        finished: score => score >= 4,
        async commit(db, total) {
          await db.insert("rewards", { total });
          if (fail) throw new Error("Cannot pay");
        },
      });
      const schema = defineSchema({ sessions: sessionTable(), rewards: defineTable({ total: v.number() }) });
      const load = () => runtime.registerModulesInMemory({ schema, modules: { test: { play } } });
      load();
      const submit = (command: object, id = "a", version = "v1") => runtime.runMutation<SessionSnapshot<number>>(
        "test:play", { room: "r", version, command }, { user: id ? { id } : null },
      );
      const input = (seq: number, epoch = 1) => ({ type: "input", epoch, seq, input: 1 });
      const open = { type: "open" };
      try {
        await expect(submit(open, "")).rejects.toThrow();
        await expect(submit(open, "c")).rejects.toThrow();
        await expect(submit(open, "a", "v2")).rejects.toThrow();
        const start = await submit(open);
        expect(start.value.epoch).toBe(1);
        expect((await submit(input(1))).invalidatedTables).toEqual([]);
        expect((await submit(input(1))).value.state).toBe(1);
        await expect(submit(input(3))).rejects.toThrow();
        expect((await submit(input(1), "b")).value.checkpoint).toBe(2);
        expect((await submit(input(2))).value.state).toBe(3);
        load();
        await expect(submit(input(3))).rejects.toThrow();
        expect((await submit(open)).value).toMatchObject({ state: 2, epoch: 2, lastSeq: 1 });
        await expect(submit(input(2))).rejects.toThrow();
        allowed = false;
        await expect(submit(input(2, 2))).rejects.toThrow();
        allowed = true;
        await submit(input(2, 2));
        await expect(submit(input(3, 2))).rejects.toThrow("Cannot pay");
        expect((await submit(open)).value.state).toBe(3);
        fail = false;
        const finish = await submit(input(3, 2));
        expect(finish.value.status).toBe("finished");
        expect((await submit(input(3, 2))).value).toEqual(finish.value);
        load();
        expect((await submit(open)).value).toEqual(finish.value);
        expect(storage.appQuery("rewards").items.map(r => r.total)).toEqual([4]);
      } finally {
        runtime.close();
        storage.close();
      }
    });
  }

  test("expired or over-budget callers cannot run the reducer or finish", async () => {
    let now = 10000, data: string | null = null, calls = 0;
    const ctx = {
      auth: { requireUser: () => ({ id: "a" }) },
      db: {
        query: () => ({ where: () => ({ first: async () => row }) }),
        insert: async (_table: string, fields: object) => { row = { ...fields, _id: "row" }; return "row"; },
      },
      __session: {
        read: async () => ({ path: "test:play", hub: "global", data, now }),
        write: async (next: string | null) => { data = next; },
      },
    };
    let row: object | null = null;
    const play = defineSession({
      version: "v1", players: () => ["a"], lifetimeMs: 1000,
      input: v.string(), initial: () => 0, finished: () => false,
      apply: n => n + 1, step: n => { calls++; return n; },
    });
    const open = () => play.handler(ctx, { version: "v1", room: "r", command: { type: "open" } });
    for (let i = 0; i < 60; i++) await open();
    await expect(open()).rejects.toThrow("rate exceeded");
    now += 500;
    expect((await open()).tick).toBe(15);
    now += 500;
    expect((await open()).status).toBe("expired");
    expect(data).toBeNull();
    expect(calls).toBe(15);
  });

  test("on a lost reply the client requires reconciliation before another input", async () => {
    const calls: unknown[] = [];
    const ref = makeFunctionReference<"mutation", {
      room: string; version: string;
      command: { type: "open" } | { type: "sync"; epoch: number } | { type: "input"; input: number; seq: number; epoch: number };
    }, SessionSnapshot<number>>("game:play");
    const client = {
      mutation: async (_ref: unknown, args?: unknown): Promise<any> => {
        calls.push(args);
        if (calls.length === 2) throw Error("Lost reply");
        return { epoch: 1, lastSeq: calls.length > 1 ? 1 : 0, status: "active" };
      },
    };
    const room = await openSession(client, ref, { room: "r", version: "v1" });
    await expect(room.send(2)).rejects.toThrow("Lost reply");
    await expect(room.send(3)).rejects.toThrow("resume");
    await room.resume();
    await room.send(3);
    expect(calls.at(-1)).toMatchObject({ command: { type: "input", seq: 2, input: 3 } });
  });
});

describe("optimistic sessions", () => {
  for (const backend of ["json", "sqlite"] as const) {
    test(backend + ": batches retain per-input validation, sequence, fencing and commit once", async () => {
      const storage = await createDevStorage({ dbPath: ":memory:", backend });
      const runtime = createBackendRuntime({
        cwd: process.cwd(), functionsDir: "andromedus", storage, liveBridge: createMockLiveBridge().bridge,
      });
      const play = defineSession({
        version: "v1", players: () => ["a", "b"], maxBatch: 4, checkpointEvery: "finish",
        input: v.int(), initial: () => 0,
        apply(state, n) {
          if (n < 0) throw Error("Invalid edit");
          return state + n;
        },
        finished: score => score >= 10,
        async commit(db, total) { await db.insert("rewards", { total }); },
      });
      const schema = defineSchema({ sessions: sessionTable(), rewards: defineTable({ total: v.number() }) });
      const load = () => runtime.registerModulesInMemory({ schema, modules: { game: { play } } });
      let room = "rematch";
      const send = (command: object, id = "a") => runtime.runMutation<SessionSnapshot<number>>(
        "game:play", { room, version: "v1", command }, { user: { id } },
      );
      const batch = (seq: number, inputs: unknown[], epoch = 1) => ({ type: "batch", actor: "a", seq, inputs, epoch });
      const open = { type: "open" };
      try {
        load();
        const start = { ...batch(1, [1]), start: true };
        await expect(send(start, "b")).rejects.toThrow();
        await expect(send({ ...start, seq: 2 })).rejects.toThrow();
        await expect(send({ ...start, epoch: 2 })).rejects.toThrow();
        await expect(send({ ...start, inputs: [1, -1] })).rejects.toThrow();
        expect((await send(start)).value).toMatchObject({ state: 1, lastSeq: 1, checkpoint: 1 });
        await expect(send(start)).rejects.toThrow();
        expect((await send({ ...start, actor: "b" }, "b")).value.state).toBe(2);
        load();
        await expect(send(start)).rejects.toThrow();
        expect((await send(open)).value).toMatchObject({ state: 1, epoch: 2 });
        await expect(send(start)).rejects.toThrow();
        room = "a";
        await send(open);
        await expect(send(batch(1, [3]), "b")).rejects.toThrow();
        for (const invalid of [[], [1, 2, 3, 4, 5], [1, -1], [1, "oops"]]) {
          await expect(send(batch(1, invalid))).rejects.toThrow();
        }
        expect((await send(open)).value.revision).toBe(0);
        const first = await send(batch(1, [1, 2, 3]));
        expect(first.invalidatedTables).toEqual([]);
        expect(first.value).toMatchObject({ state: 6, checkpoint: 0, lastSeq: 3 });
        expect((await send(batch(1, [1, 2, 3]))).value).toEqual(first.value);
        await expect(send(batch(3, [1, 2]))).rejects.toThrow();
        await expect(send(batch(5, [1]))).rejects.toThrow();
        load();
        expect((await send(open)).value).toMatchObject({ epoch: 2, lastSeq: 0, state: 0 });
        await expect(send(batch(1, [1]))).rejects.toThrow();
        const finish = batch(1, [6, 4, 2], 2);
        expect((await send(finish)).value).toMatchObject({ lastSeq: 2, checkpoint: 2, state: 10, status: "finished" });
        load();
        expect((await send(finish)).value.state).toBe(10);
        expect(storage.appQuery("rewards").items.map(r => r.total)).toEqual([10]);
      } finally {
        runtime.close();
        storage.close();
      }
    });
  }

  test("prediction never reaches the wire and in-flight edits rebase on server state", async () => {
    const requests: unknown[] = [];
    const client = {
      async mutation(_ref: unknown, args?: unknown): Promise<any> {
        requests.push(args);
        if (requests.length === 3) throw Error("Lost reply");
        const lastSeq = requests.length === 1 ? 0 : requests.length === 2 ? 2 : 3;
        return { epoch: 1, lastSeq, batch: { actor: "a", limit: 2 }, status: "active", state: lastSeq * 10 };
      },
    };
    const ref = makeFunctionReference<"mutation", any, SessionSnapshot<number>>("game:play");
    const game = await openOptimisticSession(client, ref, {
      room: "a", version: "v1", predict: (state: number, edit: number) => state + edit,
    });
    expect(game.push(1)).toBe(1);
    expect(game.push(2)).toBe(3);
    expect(() => game.push(1)).toThrow("full");
    expect(requests.length).toBe(1);
    const receipt = game.flush();
    expect(game.push(4)).toBe(7);
    expect((await receipt).state).toBe(20);
    expect(game.predicted).toBe(24);
    expect(requests[1]).toEqual({ room: "a", version: "v1",
      command: { type: "batch", actor: "a", epoch: 1, seq: 1, inputs: [1, 2] } });
    await expect(game.flush()).rejects.toThrow("Lost reply");
    expect(() => game.push(1)).toThrow("resume");
    await game.resume();
    expect(game.predicted).toBe(30);
    await game.flush();
    expect(requests.length).toBe(4);
  });
});

test("batches debit every logical edit, including replays, and retain size limits", async () => {
  let data: string | null = null;
  let row: object | null = null;
  const ctx = {
    auth: { requireUser: () => ({ id: "me" }) },
    db: {
      query: () => ({ where: () => ({ first: async () => row }) }),
      insert: async (_: string, fields: object) => { row = { ...fields, _id: "id" }; return "id"; },
    },
    __session: {
      read: async () => ({ path: "test:count", hub: "global", now: 500, data }),
      write: async (next: string | null) => { data = next; },
    },
  };
  const rules = {
    version: "v", players: () => ["me"], input: v.string(), initial: () => 0, maxBatch: 32,
    apply: (n: number) => n + 1, finished: () => false,
  };
  expect(() => defineSession({ ...rules, step: n => n })).toThrow("Timed sessions");
  const handler = defineSession(rules).handler;
  const args = { version: "v", room: "r" };
  await handler(ctx, { ...args, command: { type: "open" } });
  const run = (inputs: string[]) => handler(ctx, { ...args, command: {
    type: "batch", actor: "me", epoch: 1, seq: 1, inputs,
  } });
  await expect(run(["x".repeat(2049)])).rejects.toThrow("too large");
  await expect(run(Array(10).fill("x".repeat(900)))).rejects.toThrow("too large");
  const batch = Array(20).fill("x");
  expect((await run(batch)).revision).toBe(20);
  expect((await run(batch)).revision).toBe(20);
  await expect(run(batch)).rejects.toThrow("rate exceeded");
});

test("rematches predict locally, replace adjacent assignments and reconcile ambiguous starts", async () => {
  const commands: any[] = [];
  const client = {
    async mutation(_ref: unknown, args?: any): Promise<any> {
      commands.push(args);
      if (commands.length === 5) throw Error("Lost first response");
      return {
        epoch: 1, lastSeq: args.command.type === "batch" ? args.command.inputs.length : 0,
        batch: { actor: "a", limit: 3, canStart: true },
        status: ["first", "second"].includes(args.room) && args.command.inputs?.includes(10)
          ? "finished" : "active",
        state: commands.length === 3 ? 20 : 0,
      };
    },
  };
  const ref = makeFunctionReference<"mutation", any, SessionSnapshot<number>>("game:play");
  const game = await openOptimisticSession(client, ref, {
    room: "first", version: "v", predict: (state: number, edit: number) => state + edit,
    replaceKey: edit => edit < 10 ? "position" : undefined,
  });
  expect(() => game.nextRound("second", 0)).toThrow("end");
  game.push(10);
  await game.flush();
  expect(() => game.nextRound("first", 0)).toThrow("fresh");
  game.nextRound("second", 100);
  expect(game.starting).toBeTrue();
  expect(() => game.snapshot).toThrow("first flush");
  expect(game.push(2)).toBe(102);
  expect(game.push(5)).toBe(105);
  expect(game.pending).toBe(1);
  expect(commands.length).toBe(2);
  const reply = game.flush();
  game.push(3);
  await reply;
  expect(commands[2]).toEqual({ room: "second", version: "v",
    command: { type: "batch", actor: "a", epoch: 1, seq: 1, start: true, inputs: [5] } });
  expect(game.predicted).toBe(23);
  expect(game.push(4)).toBe(24);
  game.push(10);
  game.push(6);
  game.push(7);
  await game.flush();
  expect(commands[3].command.inputs).toEqual([4, 10, 7]);
  game.nextRound("third", 0);
  game.push(3);
  await expect(game.flush()).rejects.toThrow("Lost first response");
  expect(() => game.predicted).toThrow("resume");
  expect(() => game.push(4)).toThrow("resume");
  await game.resume();
  expect(commands[5]).toEqual({ room: "third", version: "v", command: { type: "open" } });
  expect(game.snapshot.state).toBe(0);
  expect(game.starting).toBeFalse();
});

test("hosted session batches use one callback and still run against legacy hubs", async () => {
  const { runHosted } = await import("./hosted.js");
  const path = "board:play";
  const play = defineSession({
    version: "v", players: () => ["me"], input: v.int(), maxBatch: 5,
    initial: () => 0, apply: (n, edit) => n + edit, finished: () => false,
  });
  const frame = {
    players: ["me"], state: 1, seq: [0], tick: 0, revision: 0, savedRevision: 0,
    credit: [59], at: [5], clock: 5, savedAt: 5,
  };
  const rows = [{ _id: "one", version: "v", epoch: 1, expiresAt: 60_000, checkpoint: JSON.stringify(frame) }];
  const args = { room: "round", version: "v", command: {
    type: "batch", actor: "me", seq: 1, epoch: 1, inputs: [1, 2, 3, 4, 5],
  } };
  for (const inline of [false, true]) {
    const calls: string[] = [];
    let next: string | undefined;
    const rpc = async (raw: string) => {
      const req = JSON.parse(raw);
      calls.push(req.op);
      if (req.op === "read") return JSON.stringify(rows);
      if (req.op === "sessionWrite") {
        next = req.data;
        return "null";
      }
      expect(req.op).toBe("sessionRead");
      expect(req.expectedHub).toBe("global");
      return JSON.stringify({ now: 10, path, hub: "global",
        data: JSON.stringify({ id: "one", epoch: 1, frame }), ...(inline && { inline, rows }) });
    };
    const raw = await runHosted(new Map([[path, play]]), null,
      { kind: "mutation", path, args, user: { id: "me" }, server: false, env: {} }, rpc, rpc);
    const lines = raw.split("\n");
    expect(JSON.parse(lines[0]!).value).toMatchObject({ state: 16, lastSeq: 5 });
    expect(lines.length).toBe(inline ? 2 : 1);
    if (inline) next = JSON.parse(lines[1]!).data;
    expect(JSON.parse(next!).frame.state).toBe(16);
    expect(calls).toEqual(inline ? ["sessionRead"] : ["sessionRead", "read", "sessionWrite"]);
  }
});

test("adaptive sessions defer only continuous edits, fence lost tails and always commit the final result", async () => {
  let now = 10_000, writes = 0, commits = 0;
  let data: string | null = null;
  let row: object | undefined;
  const save = (fields: object) => { writes++; row = { ...fields, _id: "id" }; };
  const ctx = {
    auth: { requireUser: () => ({ id: "me" }) },
    db: {
      insert: async (_: string, fields: object) => { save(fields); return "id"; },
      replace: async (_: string, id: string, fields: object) => { expect(id).toBe("id"); save(fields); },
    },
    __session: {
      read: async () => ({ path: "test:paint", hub: "global", now, data, rows: row ? [row] : [] }),
      write: async (next: string | null) => { data = next; },
    },
  };
  const rules = {
    version: "v", players: () => ["me"], input: v.int(), initial: () => 0,
    apply: (n: number, delta: number) => n + delta, finished: (n: number) => n >= 100,
    commit: () => { commits++; }, checkpointEvery: 2, checkpointMs: 1000,
    adaptiveCheckpoint: { maxEdits: 4, maxMs: 2000 },
  };
  expect(() => defineSession({ ...rules, step: n => n })).toThrow("untimed");
  expect(() => defineSession({ ...rules, adaptiveCheckpoint: { maxEdits: 1, maxMs: 2000 } })).toThrow();
  const play = defineSession(rules);
  const send = (command: Parameters<typeof play.handler>[1]["command"]) =>
    play.handler(ctx, { version: "v", room: "r", command });
  const edit = (seq: number, epoch = 1, input = 1) => send({ type: "input", seq, epoch, input });
  const open = { type: "open" } as const;
  await send(open);
  for (let i = 1; i <= 3; i++) expect((await edit(i)).checkpoint).toBe(0);
  expect(writes).toBe(1);
  expect((await edit(4)).checkpoint).toBe(4);
  now += 800;
  await edit(5);
  now += 800;
  expect((await edit(6)).checkpoint).toBe(4);
  now += 400;
  expect((await edit(7)).checkpoint).toBe(7);
  await edit(8);
  await edit(9);
  expect((await send({ type: "sync", epoch: 1 })).checkpoint).toBe(9);
  await edit(10);
  now += 1000;
  expect((await edit(11)).checkpoint).toBe(11);
  await edit(12);
  await edit(13);
  data = null;
  await expect(edit(14)).rejects.toThrow("Session changed");
  expect(await send(open)).toMatchObject({ epoch: 2, state: 11, lastSeq: 11 });
  const final = await edit(12, 2, 90);
  expect(final).toMatchObject({ status: "finished", state: 101, checkpoint: 12 });
  expect(await send(open)).toEqual(final);
  expect(commits).toBe(1);
});

describe("signed direct approvals", () => {
  for (const backend of ["sqlite", "json"] as const) {
    test(`${backend}: authenticate the key at join, verify peers independently and retain committed slots across reloads`, async () => {
      const storage = await createDevStorage({ dbPath: ":memory:", backend });
      const { bridge } = createMockLiveBridge();
      const runtime = createBackendRuntime({ cwd: process.cwd(), functionsDir: "andromedus", storage, liveBridge: bridge });
      const join = mutation({
        args: { publicKey: v.string() },
        handler: (ctx, { publicKey }) => grantDirectKey(ctx, publicKey, "cup:save"),
      });
      let roster: string[] | null = ["a", "b"];
      let hub = "global";
      const save = defineSignedDirectSettlement({
        hub: () => hub,
        version: "match-1", input: v.int(), initial: () => 0,
        apply: (n: number, input: number) => n + input, finished: (n: number) => n >= 3,
        rosters(ctx, rooms) {
          if (ctx.auth.requireUser().id !== "collector") throw new AppError("Collector required");
          return rooms.map(() => roster);
        },
        result: n => n,
      });
      const deploy = () => runtime.registerModulesInMemory({
        schema: defineSchema({ sessionReceipts: directReceiptTable() }),
        modules: { cup: { join, save, another: save } },
      });
      deploy();
      const [alice, bob] = await Promise.all([createDirectSigner(), createDirectSigner()]);
      const enroll = async (id: string, publicKey: string, exp?: number) =>
        (await runtime.runMutation<DirectGrant>("cup:join", { publicKey }, {
          user: { id, claims: exp ? { exp } : {} },
        })).value;
      const send = async (packet: DirectPacket, id = "collector", path = "cup:save") =>
        (await runtime.runMutation<DirectAcknowledgment>(path, packet, { user: { id } })).value;
      const a = await enroll("a", alice.publicKey);
      const b = await enroll("b", bob.publicKey);
      const make = async (slot: number, transcript = "[[0,1,1,2]]", version = "match-1") => {
        const proposal = { room: directBatchRoom("cup", slot), actor: "a", version, players: ["a", "b"], transcript };
        const approvals = [await bob.approve(b, { ...proposal, actor: "b" }), await alice.approve(a, proposal)];
        return { proposal, approvals };
      };
      try {
        await expect(runtime.runMutation("cup:join", { publicKey: alice.publicKey })).rejects.toThrow();
        await expect(enroll("a", "A".repeat(87))).rejects.toThrow();
        const exp = Math.floor(Date.now() / 1000) + 90;
        expect((await enroll("a", alice.publicKey, exp)).expiresAt).toBe(exp * 1000);
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(0);
        const first = await make(0);
        await expect(bob.approve(a, first.proposal)).rejects.toThrow();
        await expect(alice.approve({ ...a, expiresAt: Date.now() - 1 }, first.proposal)).rejects.toThrow();
        await expect(packDirectApprovals([first, first])).rejects.toThrow();
        await expect(packDirectApprovals([{ ...first, approvals: [first.approvals[0]!, first.approvals[0]!] }])).rejects.toThrow();
        const [packet] = await packDirectApprovals([first]);
        const row = JSON.parse(packet!.payload.slice(1))[0];
        const raw = (rows: unknown[]) => ({ group: "cup", payload: "j" + JSON.stringify(rows) });
        const zip = (text: string) => ({ group: "cup", payload: "z" + gzipSync(text).toString("base64url") });
        const tape = JSON.stringify([Array(8192 * 2).fill(0)]);
        const expensive = Array.from({ length: 5 }, (_, i) => [i, tape, row[2], row[3]]);
        for (const bad of [
          raw([]), raw([row, row]), raw([[256, ...row.slice(1)]]),
          raw(Array.from({ length: 65 }, (_, i) => [i, ...row.slice(1)])),
          zip(" ".repeat(256 * 1024) + "[]"), zip(JSON.stringify(expensive)),
          { group: "cup", payload: "x[]" }, { group: "cup", payload: "znot-gzip" },
          { group: "cup", payload: "j" + " ".repeat(63 * 1024) + "[]" },
        ]) await expect(send(bad)).rejects.toThrow();
        await expect(runtime.runMutation("cup:save", packet)).rejects.toThrow();
        await expect(send(packet!, "a")).rejects.toThrow("Collector");
        const refused = { committed: [], rejected: ["cup:0"] };
        expect(await send(packet!, "collector", "cup:another")).toEqual(refused);
        expect(await send({ ...packet!, group: "other" })).toEqual({ committed: [], rejected: ["other:0"] });
        hub = "shard-1";
        expect(await send(packet!)).toEqual(refused);
        hub = "global";
        roster = ["b", "a"];
        expect(await send(packet!)).toEqual(refused);
        roster = null;
        expect(await send(packet!)).toEqual(refused);
        roster = ["a", "b"];
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(0);
        const broken = raw([[10, "not JSON", row[2], row[3]], [11, row[1], null, row[3]],
          [12, row[1], [...row[2].slice(0, 4), "truncated"], row[3]], row]);
        expect(await send(broken)).toEqual({ committed: ["cup:0"], rejected: ["cup:10", "cup:11", "cup:12"] });
        const altered = await make(1);
        altered.proposal.transcript = "[[1,4]]";
        const forged = await make(2);
        forged.approvals[0]!.proof = "A".repeat(43);
        const replaced = await make(3);
        replaced.approvals[1]!.signature = "A".repeat(86);
        const deadline = await make(4);
        deadline.approvals[1]!.until -= 1;
        const nonterminal = await make(5, "[[1,1]]");
        const wrongVersion = await make(6, "[[1,4]]", "match-2");
        const complete = await make(255, "[[1,5]]");
        const [compressed] = await packDirectApprovals([first, altered, forged, replaced, deadline, nonterminal, wrongVersion, complete]);
        expect(compressed!.payload[0]).toBe("z");
        const saved = { committed: ["cup:0", "cup:255"], rejected: ["cup:1", "cup:2", "cup:3", "cup:4", "cup:5", "cup:6"] };
        expect(await send(compressed!)).toEqual(saved);
        const page = () => JSON.parse(String(storage.appQuery("sessionReceipts").items[0]!.checkpoint));
        expect(page()[0][1]).toEqual([3]);
        expect(page()[1]).toBeNull();
        expect(page()[255][1]).toEqual([5]);
        deploy();
        const retry = await runtime.runMutation("cup:save", compressed, { user: { id: "collector" } });
        expect(retry.value).toEqual(saved);
        expect(retry.invalidatedTables).toEqual([]);
        const [again] = await packDirectApprovals([await make(0), await make(255, "[[1,7]]"), await make(1)]);
        expect(await send(again!)).toEqual({ committed: ["cup:0", "cup:1"], rejected: ["cup:255"] });
        expect(page()[255][1]).toEqual([5]);
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(1);
      } finally {
        runtime.close();
        storage.close();
      }
    });
  }
});

describe("direct settlements", () => {
  for (const backend of ["sqlite", "json"] as const) {
    test(`${backend}: independent approvals pack sparse slots, survive reload and never overwrite siblings`, async () => {
      const storage = await createDevStorage({ dbPath: ":memory:", backend });
      const { bridge, published } = createMockLiveBridge();
      const runtime = createBackendRuntime({
        cwd: process.cwd(), functionsDir: "andromedus", storage, liveBridge: bridge,
      });
      const players = (room: string) => [room + "_a", room + "_b"];
      const game = {
        version: "v1", players: (_: unknown, room: string) => players(room),
        input: v.int(), initial: () => 0,
        apply: (n: number, input: number) => n + input, finished: (n: number) => n > 1,
      };
      const save = defineDirectSettlement({ ...game, batch: {} });
      const big = defineDirectSettlement({ ...game, batch: {}, result: () => "🙂".repeat(60) });
      const original = defineDirectSettlement(game);
      const read = query({
        args: { room: v.string() },
        handler(ctx, { room }) {
          if (!players(room).includes(ctx.auth.requireUser().id)) throw Error("Foreign room");
          return directBatchResult<number>(ctx.db, room);
        },
      });
      const deploy = () => runtime.registerModulesInMemory({
        schema: defineSchema({ sessionReceipts: directReceiptTable() }),
        modules: { test: { save, original, big, read } },
      });
      deploy();
      const submit = async (room: string, seat: number, n: number, path = "save", actor = players(room)[seat]!) =>
        runtime.runMutation<DirectReceipt<number>>("test:" + path,
          { room, players: players(room), actor, version: "v1", transcript: JSON.stringify([[0, n]]) },
          { user: { id: actor } });
      const result = async (room: string, user = players(room)[0]!) =>
        (await runtime.runQuery("test:read", { room }, { user: { id: user } })).value;
      const first = directBatchRoom("cup", 0), last = directBatchRoom("cup", 255);
      try {
        await expect(submit(first, 0, 2, "original")).rejects.toThrow("mode");
        await expect(submit("cup", 0, 2)).rejects.toThrow("mode");
        await expect(submit(last, 0, 2, "save", players(first)[0])).rejects.toThrow("membership");
        const empty = await runtime.runQuery("test:read", { room: first }, { user: { id: players(first)[0]! } });
        expect(empty.value).toBeNull();
        expect(empty.reactivity.mode).toBe("invalidate");
        expect((await submit(first, 0, 2)).value.status).toBe("pending");
        await expect(submit(first, 1, 3)).rejects.toThrow("disagreement");
        expect((await submit(last, 1, 3)).value.status).toBe("pending");
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(0);
        expect((await submit(last, 0, 3)).value).toEqual({ status: "committed", results: [3] });
        expect(published).toHaveLength(0);
        expect(await result(first)).toBeNull();
        expect(await result(last)).toEqual([3]);
        await expect(result(last, players(first)[0])).rejects.toThrow("Foreign room");
        expect((await submit(first, 1, 2)).value).toEqual({ status: "committed", results: [2] });
        const middle = directBatchRoom("cup", 5);
        await submit(middle, 1, 9, "big");
        await expect(submit(middle, 0, 9, "big")).rejects.toThrow("large");
        await submit(middle, 0, 1);
        await expect(submit(middle, 1, 1)).rejects.toThrow("terminal");
        expect(await result(middle)).toBeNull();
        deploy();
        expect((await submit(last, 0, 3)).invalidatedTables).toEqual([]);
        await expect(submit(first, 0, 5)).rejects.toThrow("disagreement");
        expect(await result(first)).toEqual([2]);
        expect(await result(last)).toEqual([3]);
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(1);
        expect((await submit(middle, 1, 7)).value.status).toBe("pending");
        expect((await submit(middle, 0, 7)).value.status).toBe("committed");
        expect(await result(middle)).toEqual([7]);
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(1);
      } finally {
        runtime.close();
        storage.close();
      }
    });

    test(`${backend}: two distinct current players must agree on one complete replay, with atomic rewards`, async () => {
      const storage = await createDevStorage({ dbPath: ":memory:", backend });
      const runtime = createBackendRuntime({
        cwd: process.cwd(), functionsDir: "andromedus", storage, liveBridge: createMockLiveBridge().bridge,
      });
      let roster = ["a", "b"];
      let fail = true;
      let runs = 0;
      const settle = defineDirectSettlement({
        version: "v1",
        players: () => roster,
        input: v.int(),
        initial: () => 0,
        apply: (n, action) => { runs++; return n + action; },
        finished: n => n >= 3,
        async commit(db, results) {
          await db.insert("rewards", { total: results.reduce((a, b) => a + b, 0) });
          if (fail) throw Error("Cannot pay");
        },
      });
      const schema = defineSchema({
        sessionReceipts: directReceiptTable(), rewards: defineTable({ total: v.int() }),
      });
      const deploy = () => runtime.registerModulesInMemory({ schema, modules: { test: { settle } } });
      deploy();
      const proposal = { room: "r", version: "v1", players: ["a", "b"], transcript: "[[0,1,1,2],[1,4]]" };
      const send = (actor: string, extra: object = {}, id = actor) => runtime.runMutation<DirectReceipt<number>>(
        "test:settle", { ...proposal, actor, ...extra }, { user: id ? { id } : null },
      );
      try {
        await expect(send("a", {}, "")).rejects.toThrow();
        await expect(send("b", {}, "a")).rejects.toThrow();
        await expect(send("c")).rejects.toThrow();
        await expect(send("a", { version: "v2" })).rejects.toThrow();
        await expect(send("a", { players: ["b", "a"] })).rejects.toThrow();
        const pending = await send("a");
        expect(pending.invalidatedTables).toEqual([]);
        expect(pending.value.status).toBe("pending");
        expect((await send("a")).value).toEqual(pending.value);
        await expect(send("b", { transcript: "[[1,3]]" })).rejects.toThrow();
        roster = ["a", "c"];
        await expect(send("b")).rejects.toThrow();
        await expect(send("c", { players: roster })).rejects.toThrow();
        roster = ["a", "b"];
        expect(runs).toBe(0);
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(0);
        await expect(send("b")).rejects.toThrow("Cannot pay");
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(0);
        expect(storage.appQuery("rewards").items).toHaveLength(0);
        fail = false;
        const result: DirectReceipt<number> = { status: "committed", results: [3, 4] };
        expect((await send("b")).value).toEqual(result);
        expect(runs).toBe(6);
        deploy();
        for (const actor of roster) {
          const retry = await send(actor);
          expect(retry.invalidatedTables).toEqual([]);
          expect(retry.value).toEqual(result);
        }
        expect(runs).toBe(6);
        await expect(send("b", { transcript: "[[1,3]]" })).rejects.toThrow();
        roster = ["b", "a"];
        await expect(send("a")).rejects.toThrow();
        roster = ["a", "b"];
        for (const [i, transcript] of ["[[1,2]]", "[[0,3,1,1]]", "[[0,2.5]]", "[[2,3]]"].entries()) {
          const bad = { room: "invalid" + i, transcript };
          expect((await send("a", bad)).value.status).toBe("pending");
          await expect(send("b", bad)).rejects.toThrow();
        }
        expect(storage.appQuery("rewards").items.map(r => r.total)).toEqual([7]);
        expect(storage.appQuery("sessionReceipts").items).toHaveLength(1);
        const cold = { room: "cold" };
        expect((await send("a", cold)).value.status).toBe("pending");
        deploy();
        expect((await send("b", cold)).value.status).toBe("pending");
        expect((await send("a", cold)).value).toEqual(result);
        expect(storage.appQuery("rewards").items.map(r => r.total)).toEqual([7, 7]);
      } finally {
        runtime.close();
        storage.close();
      }
    });
  }
});
