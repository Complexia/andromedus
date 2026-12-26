import { describe, expect, test } from "bun:test";
import { AndromedusError } from "./types.js";
import { v } from "./values.js";
import {
  compilePostgresExtensionsSql,
  compileSchemaSql,
  computeVectorSimilarity,
  defineSchema,
  defineTable,
  diffSchemas,
  isSchemaDefinition,
  isTableDefinition,
  validateColumnName,
  validateSchemaCompatibility,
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

    type TaskIndexNames = keyof DM["tasks"]["indexes"] & string;
    assertType<AssertEqual<TaskIndexNames, "by_done" | "by_title">>(true);
    type UserIndexNames = keyof DM["users"]["indexes"] & string;
    assertType<AssertEqual<UserIndexNames, "by_email">>(true);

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

describe("schema: Phase 4 search/vector DDL, extensions, compatibility & vector similarity", () => {
  const aiSchema = defineSchema({
    messages: defineTable({
      roomId: v.string(),
      authorId: v.string(),
      body: v.string(),
      embedding: v.optional(v.array(v.number())),
    })
      .searchIndex("by_body", { searchField: "body", filterFields: ["roomId"] })
      .vectorIndex("by_embedding", {
        vectorField: "embedding",
        dimensions: 384,
        filterFields: ["roomId", "authorId"],
      }),
  });

  test("SQLite emits FTS5 virtual table + sync triggers and vector filter index, and honors includeFts: false", () => {
    const snap = aiSchema.toSnapshot();
    const withFts = compileSchemaSql(snap, "sqlite");

    expect(withFts).toContain(
      'CREATE VIRTUAL TABLE IF NOT EXISTS "fts_messages_by_body" USING fts5("body", "_doc_id" UNINDEXED)',
    );
    expect(withFts.some((s) => s.includes('CREATE TRIGGER IF NOT EXISTS "trg_fts_messages_by_body_ai"'))).toBe(true);
    expect(withFts.some((s) => s.includes('CREATE TRIGGER IF NOT EXISTS "trg_fts_messages_by_body_ad"'))).toBe(true);
    expect(withFts.some((s) => s.includes('CREATE TRIGGER IF NOT EXISTS "trg_fts_messages_by_body_au"'))).toBe(true);
    expect(withFts).toContain(
      'CREATE INDEX IF NOT EXISTS "idx_messages_by_body_filters" ON "messages" ("roomId")',
    );
    expect(withFts).toContain(
      'CREATE INDEX IF NOT EXISTS "idx_messages_by_embedding_filters" ON "messages" ("roomId", "authorId")',
    );

    // includeFts: false skips FTS5 virtual table and triggers while keeping normal filter indexes
    const withoutFts = compileSchemaSql(snap, "sqlite", { includeFts: false });
    expect(withoutFts.some((s) => s.includes("fts5"))).toBe(false);
    expect(withoutFts.some((s) => s.includes("CREATE TRIGGER"))).toBe(false);
    expect(withoutFts).toContain(
      'CREATE INDEX IF NOT EXISTS "idx_messages_by_embedding_filters" ON "messages" ("roomId", "authorId")',
    );
  });

  test("Postgres emits GIN tsvector search index, pgvector HNSW index, filter indexes & extension DDL", () => {
    const snap = aiSchema.toSnapshot();
    const pgSql = compileSchemaSql(snap, "postgres");

    expect(pgSql).toContain(
      'CREATE INDEX IF NOT EXISTS "fts_messages_by_body" ON "messages" USING GIN (to_tsvector(\'english\', coalesce("body", \'\')))',
    );
    expect(pgSql).toContain(
      'CREATE INDEX IF NOT EXISTS "idx_messages_by_body_filters" ON "messages" ("roomId")',
    );
    expect(pgSql).toContain(
      'CREATE INDEX IF NOT EXISTS "vec_messages_by_embedding" ON "messages" USING hnsw (("embedding"::vector(384)) vector_cosine_ops)',
    );
    expect(pgSql).toContain(
      'CREATE INDEX IF NOT EXISTS "idx_messages_by_embedding_filters" ON "messages" ("roomId", "authorId")',
    );

    expect(compilePostgresExtensionsSql(snap)).toEqual([
      "CREATE EXTENSION IF NOT EXISTS vector;",
      "CREATE EXTENSION IF NOT EXISTS pg_trgm;",
    ]);

    const plainSnap = defineSchema({
      notes: defineTable({ title: v.string() }),
    }).toSnapshot();
    expect(compilePostgresExtensionsSql(plainSnap)).toEqual([]);

    const vectorOnlySnap = defineSchema({
      docs: defineTable({ emb: v.array(v.number()) }).vectorIndex("v", {
        vectorField: "emb",
        dimensions: 4,
      }),
    }).toSnapshot();
    expect(compilePostgresExtensionsSql(vectorOnlySnap)).toEqual([
      "CREATE EXTENSION IF NOT EXISTS vector;",
    ]);
  });

  test("diffSchemas emits DDL for newly added search and vector indexes on existing tables", () => {
    const s1 = defineSchema({
      messages: defineTable({
        roomId: v.string(),
        body: v.string(),
        embedding: v.optional(v.array(v.number())),
      }),
    });
    const s2 = defineSchema({
      messages: defineTable({
        roomId: v.string(),
        body: v.string(),
        embedding: v.optional(v.array(v.number())),
      })
        .searchIndex("by_body", { searchField: "body", filterFields: ["roomId"] })
        .vectorIndex("by_embedding", {
          vectorField: "embedding",
          dimensions: 128,
          filterFields: ["roomId"],
        }),
    });

    const sqliteDiff = diffSchemas(s1.toSnapshot(), s2.toSnapshot(), "sqlite");
    expect(sqliteDiff.destructiveChanges).toEqual([]);
    expect(sqliteDiff.changes.map((c) => c.kind)).toEqual([
      "create_search_index",
      "create_vector_index",
    ]);
    expect(sqliteDiff.statements.some((s) => s.includes('fts_messages_by_body'))).toBe(true);
    expect(sqliteDiff.statements.some((s) => s.includes('idx_messages_by_embedding_filters'))).toBe(true);

    const pgDiff = diffSchemas(s1.toSnapshot(), s2.toSnapshot(), "postgres");
    expect(pgDiff.destructiveChanges).toEqual([]);
    expect(pgDiff.statements).toContain(
      'CREATE INDEX IF NOT EXISTS "vec_messages_by_embedding" ON "messages" USING hnsw (("embedding"::vector(128)) vector_cosine_ops)',
    );
  });

  test("validateSchemaCompatibility classifies safe, requires_backfill, and breaking evolutions", () => {
    const base = defineSchema({
      tasks: defineTable({
        title: v.string(),
        priority: v.int(),
        notes: v.optional(v.string()),
        embedding: v.optional(v.array(v.number())),
      }).vectorIndex("by_emb", { vectorField: "embedding", dimensions: 64 }),
      legacy: defineTable({ name: v.string() }),
    });

    // 1. previous === null -> safe
    expect(validateSchemaCompatibility(null, base.toSnapshot())).toEqual({
      level: "safe",
      safe: true,
      issues: [],
      breakingChanges: [],
      backfillColumns: [],
    });

    // 2. Additive safe changes: new table, new optional/nullable columns, non-unique/search/vector indexes
    const safeNext = defineSchema({
      tasks: defineTable({
        title: v.string(),
        priority: v.int(),
        notes: v.optional(v.string()),
        summary: v.nullable(v.string()),
        tag: v.optional(v.string()),
        embedding: v.optional(v.array(v.number())),
      })
        .index("by_priority", ["priority"])
        .searchIndex("search_title", { searchField: "title" })
        .vectorIndex("by_emb", { vectorField: "embedding", dimensions: 64 }),
      legacy: defineTable({ name: v.string() }),
      comments: defineTable({
        body: v.string(), // required column on a BRAND NEW table is safe
      }).uniqueIndex("by_body", ["body"]), // unique index on a BRAND NEW table is safe
    });

    const safeReport = validateSchemaCompatibility(base.toSnapshot(), safeNext.toSnapshot());
    expect(safeReport).toEqual({
      level: "safe",
      safe: true,
      issues: [],
      breakingChanges: [],
      backfillColumns: [],
    });

    // 3. New required column on existing table -> requires_backfill (safe to apply with default)
    const backfillNext = defineSchema({
      tasks: defineTable({
        title: v.string(),
        priority: v.int(),
        notes: v.optional(v.string()),
        embedding: v.optional(v.array(v.number())),
        status: v.string(), // required non-nullable column on existing table
      }).vectorIndex("by_emb", { vectorField: "embedding", dimensions: 64 }),
      legacy: defineTable({ name: v.string() }),
    });

    const backfillReport = validateSchemaCompatibility(base.toSnapshot(), backfillNext.toSnapshot());
    expect(backfillReport.level).toBe("requires_backfill");
    expect(backfillReport.safe).toBe(true);
    expect(backfillReport.breakingChanges).toEqual([]);
    expect(backfillReport.backfillColumns).toHaveLength(1);
    expect(backfillReport.backfillColumns[0]).toMatchObject({
      level: "requires_backfill",
      kind: "add_required_column",
      table: "tasks",
      column: "status",
    });

    // 4. Breaking changes: dropped table, dropped column, type change, nullability tightening,
    //    new unique index on existing table, vector dimension change
    const breakingNext = defineSchema({
      tasks: defineTable({
        title: v.string(),
        priority: v.string(), // INTEGER -> TEXT
        notes: v.string(), // optional -> required
        embedding: v.optional(v.array(v.number())),
        // (simulate removed column by dropping title? Keep title so unique index tests cleanly)
      })
        .uniqueIndex("uniq_title", ["title"])
        .vectorIndex("by_emb", { vectorField: "embedding", dimensions: 128 }), // 64 -> 128
      // legacy table dropped
    });

    const breakingReport = validateSchemaCompatibility(base.toSnapshot(), breakingNext.toSnapshot());
    expect(breakingReport.level).toBe("breaking");
    expect(breakingReport.safe).toBe(false);
    expect(breakingReport.breakingChanges.map((c) => c.kind).sort()).toEqual([
      "add_unique_index",
      "alter_column_nullability",
      "alter_column_type",
      "alter_vector_dimensions",
      "drop_table",
    ]);

    // Dropped column specifically
    const dropColNext = defineSchema({
      tasks: defineTable({
        title: v.string(),
        // priority removed
        notes: v.optional(v.string()),
        embedding: v.optional(v.array(v.number())),
      }).vectorIndex("by_emb", { vectorField: "embedding", dimensions: 64 }),
      legacy: defineTable({ name: v.string() }),
    });
    const dropColReport = validateSchemaCompatibility(base.toSnapshot(), dropColNext.toSnapshot());
    expect(dropColReport.level).toBe("breaking");
    expect(dropColReport.safe).toBe(false);
    expect(dropColReport.breakingChanges).toHaveLength(1);
    expect(dropColReport.breakingChanges[0]).toMatchObject({
      kind: "drop_column",
      table: "tasks",
      column: "priority",
    });
  });

  test("computeVectorSimilarity computes cosine, dot, and negative-euclidean scores and validates inputs", () => {
    // Cosine
    expect(computeVectorSimilarity([1, 0, 0], [1, 0, 0])).toBeCloseTo(1, 10);
    expect(computeVectorSimilarity([1, 0, 0], [0, 1, 0], "cosine")).toBeCloseTo(0, 10);
    expect(computeVectorSimilarity([1, 0], [-1, 0], "cosine")).toBeCloseTo(-1, 10);
    expect(computeVectorSimilarity([0, 0], [1, 2], "cosine")).toBe(0);

    // Dot product
    expect(computeVectorSimilarity([1, 2, 3], [4, 5, 6], "dot")).toBe(32);

    // Euclidean (negative distance: higher is better, identical = 0)
    expect(computeVectorSimilarity([1, 2], [1, 2], "euclidean")).toBe(0);
    expect(computeVectorSimilarity([0, 0], [3, 4], "euclidean")).toBeCloseTo(-5, 10);
    expect(
      computeVectorSimilarity([0, 0], [1, 0], "euclidean") >
        computeVectorSimilarity([0, 0], [3, 4], "euclidean"),
    ).toBe(true);

    // Validation errors
    expect(() => computeVectorSimilarity([], [])).toThrow(AndromedusError);
    expect(() => computeVectorSimilarity([1, 2], [1, 2, 3])).toThrow(AndromedusError);
    expect(() => computeVectorSimilarity([1, Number.NaN], [1, 2])).toThrow(AndromedusError);
    expect(() => computeVectorSimilarity([1, 2], [1, Number.POSITIVE_INFINITY])).toThrow(
      AndromedusError,
    );
  });
});

describe("schema: clustered WITHOUT ROWID tables and partitionBy sharding metadata", () => {
  test("serializes clustered and partitionBy metadata and compiles WITHOUT ROWID DDL cleanly", () => {
    const schema = defineSchema({
      messages: defineTable({
        room: v.string(),
        seq: v.int(),
        author: v.string(),
        body: v.string(),
      })
        .clustered(["room", "seq"])
        .partitionBy("room")
        .index("by_room", ["room"])
        .index("by_room_seq", ["room", "seq"])
        .uniqueIndex("uniq_room_seq", ["room", "seq"])
        .index("by_author", ["author"]),
      auditLogs: defineTable({
        tenantId: v.string(),
        ts: v.int(),
        action: v.string(),
      })
        .index("by_tenant_ts", ["tenantId", "ts"])
        .clustered(["tenantId", "ts"], { idIndex: false })
        .partitionBy("tenantId"),
      kv: defineTable({
        val: v.string(),
      }).clustered(["_id"]),
    });

    const snap = schema.toSnapshot();
    expect(snap.tables.messages!.clustered).toEqual({
      fields: ["room", "seq"],
      idIndex: true,
    });
    expect(snap.tables.messages!.partitionBy).toBe("room");
    // Redundant indexes remain in snapshot metadata so .withIndex(...) still works
    expect(snap.tables.messages!.indexes.map((i) => i.name)).toEqual([
      "by_author",
      "by_room",
      "by_room_seq",
      "uniq_room_seq",
    ]);
    expect(snap.tables.auditLogs!.clustered).toEqual({
      fields: ["tenantId", "ts"],
      idIndex: false,
    });
    expect(snap.tables.auditLogs!.partitionBy).toBe("tenantId");
    expect(snap.tables.kv!.clustered).toEqual({
      fields: ["_id"],
      idIndex: true,
    });
    expect(snap.tables.kv!.partitionBy).toBeUndefined();

    // SQLite DDL
    const sqliteSql = schema.toSql("sqlite");
    // auditLogs (idIndex: false, only redundant by_tenant_ts index -> 1 single CREATE TABLE statement!)
    expect(sqliteSql).toContain(
      'CREATE TABLE IF NOT EXISTS "auditLogs" ("_id" TEXT NOT NULL, "_creationTime" REAL NOT NULL, "action" TEXT NOT NULL, "tenantId" TEXT NOT NULL, "ts" INTEGER NOT NULL, PRIMARY KEY ("tenantId", "ts", "_id")) WITHOUT ROWID',
    );
    expect(sqliteSql.some((s) => s.includes("idx_auditLogs__id"))).toBe(false);
    expect(sqliteSql.some((s) => s.includes("idx_auditLogs_by_tenant_ts"))).toBe(false);

    // kv (clustered on ["_id"] -> _id not duplicated, no redundant idx_kv__id)
    expect(sqliteSql).toContain(
      'CREATE TABLE IF NOT EXISTS "kv" ("_id" TEXT NOT NULL, "_creationTime" REAL NOT NULL, "val" TEXT NOT NULL, PRIMARY KEY ("_id")) WITHOUT ROWID',
    );
    expect(sqliteSql.some((s) => s.includes("idx_kv__id"))).toBe(false);

    // messages (idIndex: true -> emits idx_messages__id, skips by_room & by_room_seq, keeps uniq_room_seq & by_author)
    expect(sqliteSql).toContain(
      'CREATE TABLE IF NOT EXISTS "messages" ("_id" TEXT NOT NULL, "_creationTime" REAL NOT NULL, "author" TEXT NOT NULL, "body" TEXT NOT NULL, "room" TEXT NOT NULL, "seq" INTEGER NOT NULL, PRIMARY KEY ("room", "seq", "_id")) WITHOUT ROWID',
    );
    expect(sqliteSql).toContain(
      'CREATE UNIQUE INDEX IF NOT EXISTS "idx_messages__id" ON "messages" ("_id")',
    );
    expect(sqliteSql).toContain(
      'CREATE INDEX IF NOT EXISTS "idx_messages_by_author" ON "messages" ("author")',
    );
    expect(sqliteSql).toContain(
      'CREATE UNIQUE INDEX IF NOT EXISTS "idx_messages_uniq_room_seq" ON "messages" ("room", "seq")',
    );
    expect(sqliteSql.some((s) => s.includes("idx_messages_by_room"))).toBe(false);

    // Postgres DDL uses composite PRIMARY KEY without SQLite's WITHOUT ROWID keyword
    const pgSql = schema.toSql("postgres");
    expect(pgSql).toContain(
      'CREATE TABLE IF NOT EXISTS "auditLogs" ("_id" TEXT NOT NULL, "_creationTime" DOUBLE PRECISION NOT NULL, "action" TEXT NOT NULL, "tenantId" TEXT NOT NULL, "ts" BIGINT NOT NULL, PRIMARY KEY ("tenantId", "ts", "_id"))',
    );
    expect(pgSql.some((s) => s.includes("WITHOUT ROWID"))).toBe(false);

    // diffSchemas(null, snap) matches compileSchemaSql(snap)
    const initialDiff = diffSchemas(null, snap, "sqlite");
    expect(initialDiff.statements).toEqual(sqliteSql);
  });

  test("validates clustered() and partitionBy() constraints strictly", () => {
    const base = defineTable({
      room: v.string(),
      seq: v.int(),
      opt: v.optional(v.string()),
      nil: v.nullable(v.string()),
      meta: v.object({ a: v.int() }),
      tags: v.array(v.string()),
    });

    // clustered() rejections
    expect(() => base.clustered([])).toThrow(AndromedusError);
    expect(() => base.clustered(["missing" as "room"])).toThrow(AndromedusError);
    expect(() => base.clustered(["room", "room"])).toThrow(AndromedusError);
    expect(() => base.clustered(["opt"])).toThrow(AndromedusError);
    expect(() => base.clustered(["nil"])).toThrow(AndromedusError);
    expect(() => base.clustered(["meta"])).toThrow(AndromedusError);
    expect(() => base.clustered(["tags"])).toThrow(AndromedusError);
    expect(() => base.clustered(["room"]).clustered(["seq"])).toThrow(AndromedusError);

    // Cannot combine clustered() with searchIndex() in either order
    expect(() =>
      base.clustered(["room"]).searchIndex("s_room", { searchField: "room" }),
    ).toThrow(AndromedusError);
    expect(() =>
      base.searchIndex("s_room", { searchField: "room" }).clustered(["room"]),
    ).toThrow(AndromedusError);

    // System columns _creationTime and _id are allowed in clustered()
    expect(() => base.clustered(["room", "_creationTime"])).not.toThrow();
    expect(() => base.clustered(["room", "_id"])).not.toThrow();

    // partitionBy() rejections
    expect(() => base.partitionBy("missing" as "room")).toThrow(AndromedusError);
    expect(() => base.partitionBy("opt")).toThrow(AndromedusError);
    expect(() => base.partitionBy("nil")).toThrow(AndromedusError);
    expect(() => base.partitionBy("meta")).toThrow(AndromedusError);
    expect(() => base.partitionBy("tags")).toThrow(AndromedusError);
    expect(() => base.partitionBy("_id" as "room")).toThrow(AndromedusError);
    expect(() => base.partitionBy("room").partitionBy("seq")).toThrow(AndromedusError);
  });

  test("flags clustered and partitionBy mutations as breaking in diffSchemas and validateSchemaCompatibility", () => {
    const v1 = defineSchema({
      messages: defineTable({
        room: v.string(),
        seq: v.int(),
        author: v.string(),
      })
        .clustered(["room", "seq"], { idIndex: true })
        .partitionBy("room"),
    });

    // Safe forward addition on clustered table: new prefix index skipped, new non-prefix index emitted
    const v2Safe = defineSchema({
      messages: defineTable({
        room: v.string(),
        seq: v.int(),
        author: v.string(),
      })
        .clustered(["room", "seq"], { idIndex: true })
        .partitionBy("room")
        .index("by_room", ["room"])
        .index("by_author", ["author"]),
    });
    expect(validateSchemaCompatibility(v1.toSnapshot(), v2Safe.toSnapshot()).safe).toBe(true);
    const safeDiff = diffSchemas(v1.toSnapshot(), v2Safe.toSnapshot(), "sqlite");
    expect(safeDiff.destructiveChanges).toEqual([]);
    expect(safeDiff.statements).toEqual([
      'CREATE INDEX IF NOT EXISTS "idx_messages_by_author" ON "messages" ("author")',
    ]);

    // Breaking: changing clustered fields/idIndex and partitionBy
    const v2Breaking = defineSchema({
      messages: defineTable({
        room: v.string(),
        seq: v.int(),
        author: v.string(),
      })
        .clustered(["room", "seq"], { idIndex: false })
        .partitionBy("author"),
    });
    const compat = validateSchemaCompatibility(v1.toSnapshot(), v2Breaking.toSnapshot());
    expect(compat.level).toBe("breaking");
    expect(compat.safe).toBe(false);
    expect(compat.breakingChanges.map((c) => c.kind).sort()).toEqual([
      "clustered_changed",
      "partition_changed",
    ]);

    const breakingDiff = diffSchemas(v1.toSnapshot(), v2Breaking.toSnapshot(), "sqlite");
    expect(breakingDiff.destructiveChanges.map((c) => c.kind).sort()).toEqual([
      "alter_clustered",
      "alter_partition_by",
    ]);
  });
});
