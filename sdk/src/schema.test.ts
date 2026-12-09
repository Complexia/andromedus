import { describe, expect, test } from "bun:test";
import { AndromedusError } from "./types.js";
import { v } from "./values.js";
import {
  compileSchemaSql,
  defineSchema,
  defineTable,
  diffSchemas,
  isSchemaDefinition,
  isTableDefinition,
  validateColumnName,
  validateTableName,
  type DataModelFromSchema,
  type Doc,
  type GenericDataModel,
  type Id,
  type TableNamesInDataModel,
} from "./schema.js";

type AssertEqual<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
  ? true
  : false;
const assertType = <T extends true>(_v?: T) => {};

describe("schema: identifier validation", () => {
  test("accepts valid table and column names", () => {
    expect(() => validateTableName("tasks")).not.toThrow();
    expect(() => validateTableName("user_sessions_2")).not.toThrow();
    expect(() => validateColumnName("title")).not.toThrow();
    expect(() => validateColumnName("createdBy_id")).not.toThrow();
  });

  test("rejects reserved prefixes, SQL words, and invalid identifiers", () => {
    for (const bad of [
      "",
      "_internal",
      "sqlite_master",
      "SQLITE_sequence",
      "live_queue_jobs",
      "live_workflow_runs",
      "dev_tables",
      "select",
      "TABLE",
      "index",
      "where",
      "from",
      "order",
      "group",
      "limit",
      "123abc",
      "bad-name",
      "a".repeat(64),
    ]) {
      expect(() => validateTableName(bad)).toThrow(AndromedusError);
    }

    for (const badCol of ["", "_id", "_creationTime", "1col", "bad-col", "a".repeat(64)]) {
      expect(() => validateColumnName(badCol)).toThrow(AndromedusError);
    }
  });
});

describe("schema: defineTable, defineSchema & DataModel typing", () => {
  const schema = defineSchema({
    tasks: defineTable({
      title: v.string(),
      done: v.boolean(),
      priority: v.int(),
      score: v.number(),
      assigneeId: v.optional(v.id("users")),
      notes: v.nullable(v.string()),
      tags: v.array(v.string()),
      embedding: v.optional(v.array(v.number())),
    })
      .index("by_done", ["done", "_creationTime"])
      .uniqueIndex("by_title", ["title"])
      .searchIndex("search_title", { searchField: "title", filterFields: ["done"] })
      .vectorIndex("by_embedding", {
        vectorField: "embedding",
        dimensions: 1536,
        filterFields: ["done"],
      }),
    users: defineTable({
      email: v.string(),
      name: v.optional(v.string()),
    }).uniqueIndex("by_email", ["email"]),
  });

  test("type inference produces exact Doc & GenericDataModel-compatible DataModel", () => {
    type DM = DataModelFromSchema<typeof schema>;
    const _checkAssignable: GenericDataModel = {} as DM;
    void _checkAssignable;

    type TableNames = TableNamesInDataModel<DM>;
    assertType<AssertEqual<TableNames, "tasks" | "users">>(true);

    type TaskDoc = Doc<DM, "tasks">;
    assertType<
      AssertEqual<
        TaskDoc,
        {
          _id: Id<"tasks">;
          _creationTime: number;
          title: string;
          done: boolean;
          priority: number;
          score: number;
          notes: string | null;
          tags: string[];
          assigneeId?: Id<"users"> | undefined;
          embedding?: number[] | undefined;
        }
      >
    >(true);

    expect(isSchemaDefinition(schema)).toBe(true);
    expect(isTableDefinition(schema.tables.tasks)).toBe(true);
  });

  test("deterministic snapshot includes columns, refTable, indexes, searchIndexes, vectorIndexes", () => {
    const snap = schema.toSnapshot();
    expect(snap.version).toBe(1);
    expect(Object.keys(snap.tables)).toEqual(["tasks", "users"]);

    const tasks = snap.tables.tasks!;
    const assignee = tasks.columns.find((c) => c.name === "assigneeId");
    expect(assignee).toMatchObject({
      name: "assigneeId",
      kind: "optional",
      sqlType: "TEXT",
      optional: true,
      nullable: false,
      refTable: "users",
    });

    expect(tasks.indexes).toEqual([
      { name: "by_done", fields: ["done", "_creationTime"], unique: false },
      { name: "by_title", fields: ["title"], unique: true },
    ]);
    expect(tasks.searchIndexes).toEqual([
      { name: "search_title", searchField: "title", filterFields: ["done"] },
    ]);
    expect(tasks.vectorIndexes).toEqual([
      {
        name: "by_embedding",
        vectorField: "embedding",
        dimensions: 1536,
        filterFields: ["done"],
      },
    ]);

    // Deterministic regardless of input key ordering
    const reversed = defineSchema({
      users: schema.tables.users,
      tasks: schema.tables.tasks,
    });
    expect(JSON.stringify(reversed.toSnapshot())).toBe(JSON.stringify(snap));
  });

  test("defineTable rejects unknown index fields, duplicates, and invalid vector dimensions", () => {
    const base = defineTable({ title: v.string(), emb: v.array(v.number()) });
    expect(() => base.index("bad", ["missing" as "title"])).toThrow(AndromedusError);
    expect(() => base.index("empty", [])).toThrow(AndromedusError);
    expect(() => base.index("dup", ["title"]).index("dup", ["title"])).toThrow(AndromedusError);
    expect(() =>
      base.vectorIndex("vec", { vectorField: "emb", dimensions: 0 }),
    ).toThrow(AndromedusError);
    expect(() => defineTable({ _id: v.string() })).toThrow(AndromedusError);
    expect(() => defineTable({ _creationTime: v.number() })).toThrow(AndromedusError);
  });

  test("compiles valid SQL for both SQLite and Postgres dialects", () => {
    const sqliteSql = schema.toSql("sqlite");
    expect(sqliteSql[0]).toContain('CREATE TABLE IF NOT EXISTS "tasks"');
    expect(sqliteSql[0]).toContain('"_id" TEXT PRIMARY KEY NOT NULL');
    expect(sqliteSql[0]).toContain('"_creationTime" REAL NOT NULL');
    expect(sqliteSql[0]).toContain('"done" INTEGER NOT NULL');
    expect(sqliteSql[0]).toContain('"priority" INTEGER NOT NULL');
    expect(sqliteSql[0]).toContain('"score" REAL NOT NULL');
    expect(sqliteSql[0]).toContain('"tags" TEXT NOT NULL');
    expect(sqliteSql[0]).toContain('"assigneeId" TEXT,'); // optional -> nullable
    expect(sqliteSql[0]).toContain('"notes" TEXT,'); // nullable -> nullable

    expect(sqliteSql).toContain(
      'CREATE INDEX IF NOT EXISTS "idx_tasks_by_done" ON "tasks" ("done", "_creationTime")',
    );
    expect(sqliteSql).toContain(
      'CREATE UNIQUE INDEX IF NOT EXISTS "idx_tasks_by_title" ON "tasks" ("title")',
    );

    const pgSql = compileSchemaSql(schema.toSnapshot(), "postgres");
    expect(pgSql[0]).toContain('"_creationTime" DOUBLE PRECISION NOT NULL');
    expect(pgSql[0]).toContain('"done" BOOLEAN NOT NULL');
    expect(pgSql[0]).toContain('"priority" BIGINT NOT NULL');
    expect(pgSql[0]).toContain('"score" DOUBLE PRECISION NOT NULL');
    expect(pgSql[0]).toContain('"tags" JSONB NOT NULL');
  });
});

describe("schema: forward migration differ (diffSchemas)", () => {
  test("initial migration from null emits all CREATE TABLE and CREATE INDEX statements", () => {
    const s1 = defineSchema({
      tasks: defineTable({
        title: v.string(),
        done: v.boolean(),
      }).index("by_done", ["done"]),
    });

    const diff = diffSchemas(null, s1.toSnapshot(), "sqlite");
    expect(diff.destructiveChanges).toEqual([]);
    expect(diff.warnings).toEqual([]);
    expect(diff.statements).toHaveLength(2);
    expect(diff.statements[0]).toContain('CREATE TABLE IF NOT EXISTS "tasks"');
    expect(diff.statements[1]).toContain('CREATE INDEX IF NOT EXISTS "idx_tasks_by_done"');
  });

  test("identical schema produces empty diff", () => {
    const s1 = defineSchema({
      tasks: defineTable({ title: v.string() }),
    });
    const snap = s1.toSnapshot();
    const diff = diffSchemas(snap, snap, "sqlite");
    expect(diff.statements).toEqual([]);
    expect(diff.changes).toEqual([]);
    expect(diff.warnings).toEqual([]);
    expect(diff.destructiveChanges).toEqual([]);
  });

  test("safe forward changes: new table, new nullable/NOT NULL columns, new index", () => {
    const s1 = defineSchema({
      tasks: defineTable({
        title: v.string(),
      }),
    });
    const s2 = defineSchema({
      tasks: defineTable({
        title: v.string(),
        done: v.boolean(), // NOT NULL -> gets DEFAULT 0 (sqlite) / FALSE (pg)
        label: v.string(), // NOT NULL -> gets DEFAULT ''
        meta: v.object({ a: v.int() }), // NOT NULL JSON -> DEFAULT 'null'
        dueAt: v.optional(v.number()), // nullable -> no DEFAULT needed
      }).index("by_done", ["done"]),
      comments: defineTable({
        taskId: v.id("tasks"),
        body: v.string(),
      }).index("by_task", ["taskId"]),
    });

    const sqliteDiff = diffSchemas(s1.toSnapshot(), s2.toSnapshot(), "sqlite");
    expect(sqliteDiff.destructiveChanges).toEqual([]);
    expect(sqliteDiff.warnings).toEqual([]);
    expect(sqliteDiff.statements).toContain(
      'ALTER TABLE "tasks" ADD COLUMN "done" INTEGER NOT NULL DEFAULT 0',
    );
    expect(sqliteDiff.statements).toContain(
      'ALTER TABLE "tasks" ADD COLUMN "label" TEXT NOT NULL DEFAULT \'\'',
    );
    expect(sqliteDiff.statements).toContain(
      'ALTER TABLE "tasks" ADD COLUMN "meta" TEXT NOT NULL DEFAULT \'null\'',
    );
    expect(sqliteDiff.statements).toContain(
      'ALTER TABLE "tasks" ADD COLUMN "dueAt" REAL',
    );
    expect(sqliteDiff.statements).toContain(
      'CREATE INDEX IF NOT EXISTS "idx_tasks_by_done" ON "tasks" ("done")',
    );
    expect(sqliteDiff.statements.some((s) => s.includes('CREATE TABLE IF NOT EXISTS "comments"'))).toBe(
      true,
    );

    const pgDiff = diffSchemas(s1.toSnapshot(), s2.toSnapshot(), "postgres");
    expect(pgDiff.statements).toContain(
      'ALTER TABLE "tasks" ADD COLUMN "done" BOOLEAN NOT NULL DEFAULT FALSE',
    );
    expect(pgDiff.statements).toContain(
      'ALTER TABLE "tasks" ADD COLUMN "meta" JSONB NOT NULL DEFAULT \'null\'::jsonb',
    );
  });

  test("destructive changes are recorded as warnings and NEVER emitted as DROP SQL", () => {
    const s1 = defineSchema({
      tasks: defineTable({
        title: v.string(),
        count: v.int(),
        legacy: v.optional(v.string()),
      }).index("by_title", ["title"]),
      obsolete: defineTable({
        name: v.string(),
      }),
    });

    const s2 = defineSchema({
      tasks: defineTable({
        title: v.string(),
        count: v.string(), // type change INTEGER -> TEXT
        // legacy dropped
      }), // by_title index dropped
      // obsolete table dropped
    });

    const diff = diffSchemas(s1.toSnapshot(), s2.toSnapshot(), "sqlite");
    expect(diff.statements).toEqual([]);
    expect(diff.destructiveChanges.map((c) => c.kind).sort()).toEqual([
      "alter_column_type",
      "drop_column",
      "drop_index",
      "drop_table",
    ]);
    expect(diff.warnings).toHaveLength(4);
  });
});
