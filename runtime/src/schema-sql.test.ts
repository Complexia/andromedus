import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import {
  buildFtsStatementsForTable,
  computeVectorSimilarity,
  diffAndCompileSqliteSchema,
  extractMutatedTables,
  extractReferencedTables,
  normalizeSchemaSnapshot,
  rankFullTextRows,
  validateColumnName,
  validateIndexName,
  validateSchemaCompatibility,
  validateSchemaSnapshot,
  validateTableName,
  validateUserSqlQuery,
  type SchemaSnapshot,
} from "./schema-sql";
import { LiveError } from "./types";

function expectLiveError(fn: () => unknown, code?: LiveError["code"]): LiveError {
  try {
    fn();
  } catch (err) {
    expect(err).toBeInstanceOf(LiveError);
    if (code) {
      expect((err as LiveError).code).toBe(code);
    }
    return err as LiveError;
  }
  throw new Error("Expected function to throw LiveError, but it succeeded.");
}

describe("Schema identifier and snapshot validation", () => {
  test("accepts valid table, column, and index names", () => {
    expect(validateTableName("todos")).toBe("todos");
    expect(validateTableName("User_Profiles_2")).toBe("User_Profiles_2");
    expect(validateTableName("a".repeat(63))).toBe("a".repeat(63));
    expect(validateColumnName("createdBy")).toBe("createdBy");
    expect(validateColumnName("dev_mode")).toBe("dev_mode");
    expect(validateIndexName("by_user_and_time")).toBe("by_user_and_time");
  });

  test("rejects reserved prefixes, SQL reserved words, and invalid identifiers for table names", () => {
    for (const bad of [
      "_internal",
      "_live_kv",
      "sqlite_master",
      "SQLITE_sequence",
      "live_queue_jobs",
      "live_workflow_runs",
      "dev_seed",
      "DEV_local",
      "select",
      "SELECT",
      "table",
      "index",
      "where",
      "from",
      "order",
      "group",
      "limit",
      "123abc",
      "bad-name",
      "has space",
      "a".repeat(64),
      "",
    ]) {
      expectLiveError(() => validateTableName(bad), "invalid");
    }
  });

  test("rejects _id and _creationTime as user-defined columns and invalid index specs", () => {
    expectLiveError(() => validateColumnName("_id"), "invalid");
    expectLiveError(() => validateColumnName("_creationTime"), "invalid");
    expectLiveError(() => validateColumnName("_creationtime"), "invalid");
    expectLiveError(() => validateColumnName("_private"), "invalid");
    expectLiveError(() => validateIndexName("1_bad"), "invalid");

    // Allows indexing on system columns _id and _creationTime
    const valid = validateSchemaSnapshot({
      version: 1,
      tables: [
        {
          name: "todos",
          columns: [{ name: "userId", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [{ name: "by_user_created", fields: ["userId", "_creationTime"] }],
          searchIndexes: [{ name: "search_user", searchField: "userId" }],
          vectorIndexes: [{ name: "vec_user", vectorField: "userId", dimensions: 1536 }],
        },
      ],
    });
    expect(valid.tables).toHaveLength(1);

    // Rejects unknown column in index
    expectLiveError(
      () =>
        validateSchemaSnapshot({
          version: 1,
          tables: [
            {
              name: "todos",
              columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
              indexes: [{ name: "by_missing", fields: ["missingCol"] }],
            },
          ],
        }),
      "invalid",
    );

    // Rejects duplicate columns (case-insensitive)
    expectLiveError(
      () =>
        validateSchemaSnapshot({
          version: 1,
          tables: [
            {
              name: "todos",
              columns: [
                { name: "Title", sqlType: "TEXT", optional: false, nullable: false },
                { name: "title", sqlType: "TEXT", optional: false, nullable: false },
              ],
              indexes: [],
            },
          ],
        }),
      "invalid",
    );
  });

  test("normalizes record-map tables (SDK SchemaSnapshot format) to SchemaTableSpec[]", () => {
    const normalized = normalizeSchemaSnapshot({
      version: 1,
      tables: {
        tasks: {
          name: "tasks",
          columns: [
            {
              name: "title",
              kind: "string",
              sqlType: "TEXT",
              optional: false,
              nullable: false,
              jsonSchema: { type: "string" },
            },
            {
              name: "done",
              kind: "boolean",
              sqlType: "BOOLEAN",
              optional: false,
              nullable: false,
              jsonSchema: { type: "boolean" },
            },
          ],
          indexes: [{ name: "by_done", fields: ["done"], unique: false }],
          searchIndexes: [],
          vectorIndexes: [],
        },
        users: {
          // Omitting `name` inside record-map entry falls back to the map key
          columns: [{ name: "email", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [{ name: "by_email", fields: ["email"], unique: true }],
        },
      },
    });

    expect(normalized.version).toBe(1);
    expect(Array.isArray(normalized.tables)).toBe(true);
    expect(normalized.tables.map((t) => t.name)).toEqual(["tasks", "users"]);
    expect(normalized.tables[0]!.columns).toEqual([
      { name: "title", kind: "string", sqlType: "TEXT", optional: false, nullable: false, jsonSchema: { type: "string" } },
      { name: "done", kind: "boolean", sqlType: "BOOLEAN", optional: false, nullable: false, jsonSchema: { type: "boolean" } },
    ]);

    // Works seamlessly with diffAndCompileSqliteSchema directly
    const diff = diffAndCompileSqliteSchema(null, {
      version: 1,
      tables: {
        tasks: {
          name: "tasks",
          columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
        },
      },
    });
    expect(diff.tables).toEqual(["tasks"]);
    expect(diff.statements).toHaveLength(1);

    // Rejects mismatched record key vs table.name
    expectLiveError(
      () =>
        normalizeSchemaSnapshot({
          version: 1,
          tables: {
            tasks: {
              name: "other_name",
              columns: [],
              indexes: [],
            },
          },
        }),
      "invalid",
    );
  });
});

describe("diffAndCompileSqliteSchema", () => {
  test("compiles CREATE TABLE and CREATE INDEX DDL and migrates existing rows safely on ALTER TABLE", () => {
    const v1: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "todos",
          columns: [
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
            { name: "done", sqlType: "BOOLEAN", optional: false, nullable: false },
            { name: "notes", sqlType: "TEXT", optional: true, nullable: false },
            { name: "meta", sqlType: "JSON", optional: false, nullable: true },
          ],
          indexes: [
            { name: "by_done", fields: ["done"] },
            { name: "uniq_title", fields: ["title"], unique: true },
          ],
        },
      ],
    };

    const diff1 = diffAndCompileSqliteSchema(null, v1);
    expect(diff1.warnings).toEqual([]);
    expect(diff1.destructiveChanges).toEqual([]);
    expect(diff1.tables).toEqual(["todos"]);
    expect(diff1.statements).toEqual([
      `CREATE TABLE IF NOT EXISTS "todos" ("_id" TEXT PRIMARY KEY NOT NULL, "_creationTime" REAL NOT NULL, "title" TEXT NOT NULL, "done" INTEGER NOT NULL, "notes" TEXT, "meta" TEXT)`,
      `CREATE INDEX IF NOT EXISTS "idx_todos_by_done" ON "todos" ("done")`,
      `CREATE UNIQUE INDEX IF NOT EXISTS "idx_todos_uniq_title" ON "todos" ("title")`,
    ]);

    // Execute DDL on real SQLite DB and insert a row
    const db = new Database(":memory:");
    for (const stmt of diff1.statements) db.exec(stmt);
    db.query(`INSERT INTO "todos" ("_id", "_creationTime", "title", "done", "notes", "meta") VALUES (?, ?, ?, ?, ?, ?)`).run(
      "todo_1",
      1700000000000,
      "Ship phase 2",
      0,
      null,
      null,
    );

    // Re-applying identical schema produces no statements
    const noopDiff = diffAndCompileSqliteSchema(v1, v1);
    expect(noopDiff.statements).toEqual([]);
    expect(noopDiff.warnings).toEqual([]);
    expect(noopDiff.destructiveChanges).toEqual([]);

    // Forward migration: add required column (with safe default), optional column, new index, and new table
    const v2: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          name: "todos",
          columns: [
            ...v1.tables[0]!.columns,
            { name: "priority", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "payload", sqlType: "JSON", optional: false, nullable: false },
            { name: "dueAt", sqlType: "REAL", optional: true, nullable: false },
          ],
          indexes: [
            ...v1.tables[0]!.indexes,
            { name: "by_priority", fields: ["priority", "_creationTime"] },
          ],
        },
        {
          name: "users",
          columns: [{ name: "email", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [{ name: "by_email", fields: ["email"], unique: true }],
        },
      ],
    };

    const diff2 = diffAndCompileSqliteSchema(v1, v2);
    expect(diff2.destructiveChanges).toEqual([]);
    expect(diff2.warnings).toHaveLength(2); // fallback defaults for priority and payload
    expect(diff2.statements).toEqual([
      `ALTER TABLE "todos" ADD COLUMN "priority" INTEGER NOT NULL DEFAULT 0`,
      `ALTER TABLE "todos" ADD COLUMN "payload" TEXT NOT NULL DEFAULT 'null'`,
      `ALTER TABLE "todos" ADD COLUMN "dueAt" REAL`,
      `CREATE INDEX IF NOT EXISTS "idx_todos_by_priority" ON "todos" ("priority", "_creationTime")`,
      `CREATE TABLE IF NOT EXISTS "users" ("_id" TEXT PRIMARY KEY NOT NULL, "_creationTime" REAL NOT NULL, "email" TEXT NOT NULL)`,
      `CREATE UNIQUE INDEX IF NOT EXISTS "idx_users_by_email" ON "users" ("email")`,
    ]);

    // Existing row migrates cleanly with defaults
    for (const stmt of diff2.statements) db.exec(stmt);
    const migrated = db.query(`SELECT _id, title, priority, payload, dueAt FROM "todos"`).all() as Array<
      Record<string, unknown>
    >;
    expect(migrated).toEqual([
      { _id: "todo_1", title: "Ship phase 2", priority: 0, payload: "null", dueAt: null },
    ]);
  });

  test("tracks destructive changes and warnings without auto-dropping tables, columns, or indexes", () => {
    const prev: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "todos",
          columns: [
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
            { name: "score", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "tag", sqlType: "TEXT", optional: true, nullable: false },
            { name: "legacy", sqlType: "TEXT", optional: true, nullable: false },
          ],
          indexes: [
            { name: "by_title", fields: ["title"] },
            { name: "by_score", fields: ["score"] },
          ],
        },
        {
          name: "archived",
          columns: [{ name: "body", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
        },
      ],
    };

    const next: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          name: "todos",
          columns: [
            // Loosened from required to optional -> warning
            { name: "title", sqlType: "TEXT", optional: true, nullable: false },
            // Type change INTEGER -> TEXT -> destructive
            { name: "score", sqlType: "TEXT", optional: false, nullable: false },
            // Tightened from optional to required -> destructive
            { name: "tag", sqlType: "TEXT", optional: false, nullable: false },
            // legacy removed -> destructive
          ],
          indexes: [
            // by_title changed to unique -> destructive
            { name: "by_title", fields: ["title"], unique: true },
            // by_score removed -> destructive
          ],
        },
        // archived table removed -> destructive
      ],
    };

    const diff = diffAndCompileSqliteSchema(prev, next);
    expect(diff.statements).toEqual([]);
    expect(diff.warnings).toHaveLength(1);
    expect(diff.warnings[0]).toContain("todos.title");
    expect(diff.destructiveChanges).toHaveLength(6);
    expect(diff.destructiveChanges.some((d) => d.includes('Table "archived"'))).toBe(true);
    expect(diff.destructiveChanges.some((d) => d.includes("todos.legacy"))).toBe(true);
    expect(diff.destructiveChanges.some((d) => d.includes("todos.score"))).toBe(true);
    expect(diff.destructiveChanges.some((d) => d.includes("todos.tag"))).toBe(true);
    expect(diff.destructiveChanges.some((d) => d.includes("todos.by_title"))).toBe(true);
    expect(diff.destructiveChanges.some((d) => d.includes("todos.by_score"))).toBe(true);
  });
});

describe("SQL safety guard & table extraction", () => {
  test("allows safe read queries including CTEs, joins, string literals, comments, TRIM, and REPLACE()", () => {
    const q1 = validateUserSqlQuery(
      `SELECT t._id, REPLACE(t.title, 'a', 'b') AS t2, TRIM(' ' FROM t.title) AS trimmed
       FROM todos t
       INNER JOIN users u ON t.userId = u._id
       WHERE t.title != 'DROP TABLE todos; PRAGMA user_version' -- safe literal
       /* block comment */`,
      "read",
    );
    expect(q1.tables).toEqual(["todos", "users"]);
    expect(q1.mutatedTables).toEqual([]);

    const q2 = validateUserSqlQuery(
      `WITH recent AS (SELECT * FROM todos WHERE done = 0)
       SELECT r._id, c.name FROM recent r, categories AS c WHERE r.categoryId = c._id;`,
      "read",
    );
    expect(q2.tables).toEqual(["todos", "categories"]);
    expect(q2.sql.endsWith(";")).toBe(false);

    // User column starting with dev_ is allowed on a non-reserved table
    const q3 = validateUserSqlQuery(`SELECT dev_mode FROM settings WHERE _id = ?`, "read");
    expect(q3.tables).toEqual(["settings"]);
  });

  test("extracts mutated tables for INSERT, UPDATE, DELETE, REPLACE, and upsert without mistaking DO UPDATE SET", () => {
    const ins = validateUserSqlQuery(
      `INSERT INTO todos (_id, _creationTime, title) VALUES (?, ?, ?)
       ON CONFLICT(_id) DO UPDATE SET title = excluded.title`,
      "write",
    );
    expect(ins.mutatedTables).toEqual(["todos"]);
    expect(ins.tables).toEqual(["todos"]);

    const upd = validateUserSqlQuery(
      `UPDATE todos SET done = 1 WHERE userId IN (SELECT _id FROM users WHERE active = 1)`,
      "write",
    );
    expect(upd.mutatedTables).toEqual(["todos"]);
    expect(upd.tables).toEqual(["todos", "users"]);

    const del = validateUserSqlQuery(`DELETE FROM todos WHERE _id = ?`, "write");
    expect(del.mutatedTables).toEqual(["todos"]);

    expect(extractReferencedTables(`WITH c AS (SELECT _id FROM items) DELETE FROM items WHERE _id IN (SELECT _id FROM c)`)).toEqual([
      "items",
    ]);
    expect(extractMutatedTables(`WITH c AS (SELECT _id FROM items) DELETE FROM items WHERE _id IN (SELECT _id FROM c)`)).toEqual([
      "items",
    ]);
  });

  test("rejects multi-statement queries, DDL/admin keywords, writes in read mode, and internal tables", () => {
    // Multi-statement
    expectLiveError(() => validateUserSqlQuery("SELECT 1; SELECT 2", "read"), "invalid");
    expectLiveError(() => validateUserSqlQuery("SELECT * FROM todos; DROP TABLE todos", "write"), "invalid");
    expectLiveError(() => validateUserSqlQuery("SELECT 1;;", "read"), "invalid");

    // Forbidden DDL / admin
    for (const badSql of [
      "PRAGMA table_info(todos)",
      "ATTACH DATABASE ':memory:' AS extra",
      "DETACH DATABASE extra",
      "VACUUM",
      "DROP TABLE todos",
      "ALTER TABLE todos ADD COLUMN x TEXT",
      "CREATE TABLE hacked (id TEXT)",
      "BEGIN TRANSACTION",
      "SELECT load_extension('evil')",
      "SELECT * FROM todos /* unclosed comment",
    ]) {
      expectLiveError(() => validateUserSqlQuery(badSql, "write"), "invalid");
      expectLiveError(() => validateUserSqlQuery(badSql, "read"), "invalid");
    }

    // Write statements rejected in read mode
    for (const writeSql of [
      "INSERT INTO todos (_id, _creationTime, title) VALUES ('1', 1, 'a')",
      "UPDATE todos SET done = 1",
      "DELETE FROM todos",
      "REPLACE INTO todos (_id, _creationTime, title) VALUES ('1', 1, 'a')",
      "WITH x AS (SELECT _id FROM todos) DELETE FROM todos WHERE _id IN (SELECT _id FROM x)",
    ]) {
      expectLiveError(() => validateUserSqlQuery(writeSql, "read"), "invalid");
    }

    // Internal / reserved table access rejected in every quoting style
    for (const internalSql of [
      "SELECT * FROM _live_kv",
      'SELECT * FROM "_live_kv"',
      "SELECT * FROM `_live_events`",
      "SELECT * FROM [_live_app_schema]",
      "SELECT * FROM main._live_app_manifest",
      "SELECT * FROM live_queue_messages",
      "SELECT * FROM live_workflow_instances",
      "SELECT * FROM sqlite_master",
      "SELECT * FROM sqlite_schema",
      "SELECT * FROM dev_internal",
      "SELECT * FROM todos, dev_secret",
      "SELECT * FROM pragma_table_info('todos')",
      "SELECT * FROM temp.todos",
      "WITH x AS (SELECT * FROM _live_kv) SELECT * FROM x",
      "DELETE FROM _live_kv WHERE key = 'a'",
    ]) {
      expectLiveError(() => validateUserSqlQuery(internalSql, "write"), "forbidden");
    }
  });
});

describe("Phase 4: Schema compatibility validation, search/vector DDL, vector similarity & full-text fallback", () => {
  test("classifies safe, requires_backfill, and breaking schema changes accurately", () => {
    const v1: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "docs",
          columns: [
            { name: "title", sqlType: "TEXT", optional: false, nullable: false },
            { name: "summary", sqlType: "TEXT", optional: true, nullable: false },
            { name: "embedding", sqlType: "JSON", optional: true, nullable: true },
          ],
          indexes: [{ name: "by_title", fields: ["title"] }],
          searchIndexes: [{ name: "search_title", searchField: "title" }],
          vectorIndexes: [{ name: "vec_embedding", vectorField: "embedding", dimensions: 3 }],
        },
      ],
    };

    // Initial schema is safe
    const initial = validateSchemaCompatibility(null, v1);
    expect(initial.level).toBe("safe");
    expect(initial.safe).toBe(true);
    expect(initial.breaking).toBe(false);
    expect(initial.requiresBackfill).toBe(false);
    expect(initial.issues).toEqual([]);

    // Additive table, optional column, non-unique index, search/vector index -> safe
    const v2Safe: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          ...v1.tables[0]!,
          columns: [
            ...v1.tables[0]!.columns,
            { name: "category", sqlType: "TEXT", optional: true, nullable: false },
          ],
          indexes: [
            ...v1.tables[0]!.indexes,
            { name: "by_category", fields: ["category"] },
          ],
          searchIndexes: [
            ...v1.tables[0]!.searchIndexes!,
            { name: "search_summary", searchField: "summary", filterFields: ["category"] },
          ],
          vectorIndexes: [
            ...v1.tables[0]!.vectorIndexes!,
          ],
        },
        {
          name: "comments",
          columns: [{ name: "body", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [{ name: "uniq_body", fields: ["body"], unique: true }],
        },
      ],
    };
    const repSafe = validateSchemaCompatibility(v1, v2Safe);
    expect(repSafe.level).toBe("safe");
    expect(repSafe.safe).toBe(true);
    expect(repSafe.issues).toEqual([]);

    // New required (non-optional, non-nullable) column on existing table -> requires_backfill (non-breaking)
    const v2Backfill: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          ...v1.tables[0]!,
          columns: [
            ...v1.tables[0]!.columns,
            { name: "rank", sqlType: "INTEGER", optional: false, nullable: false },
          ],
        },
      ],
    };
    const repBackfill = validateSchemaCompatibility(v1, v2Backfill);
    expect(repBackfill.level).toBe("requires_backfill");
    expect(repBackfill.safe).toBe(true);
    expect(repBackfill.requiresBackfill).toBe(true);
    expect(repBackfill.breaking).toBe(false);
    expect(repBackfill.issues).toHaveLength(1);
    expect(repBackfill.issues[0]!.code).toBe("column_added_requires_backfill");

    // Breaking changes: dropped column, type change, tightened optional->required, new unique index, vector dim change
    const v2Breaking: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          name: "docs",
          columns: [
            { name: "title", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "summary", sqlType: "TEXT", optional: false, nullable: false },
            { name: "embedding", sqlType: "JSON", optional: true, nullable: true },
          ],
          indexes: [
            { name: "by_title", fields: ["title"] },
            { name: "uniq_summary", fields: ["summary"], unique: true },
          ],
          searchIndexes: [{ name: "search_title", searchField: "title" }],
          vectorIndexes: [{ name: "vec_embedding", vectorField: "embedding", dimensions: 1536 }],
        },
      ],
    };
    const repBreaking = validateSchemaCompatibility(v1, v2Breaking);
    expect(repBreaking.level).toBe("breaking");
    expect(repBreaking.safe).toBe(false);
    expect(repBreaking.breaking).toBe(true);
    const codes = repBreaking.issues.map((i) => i.code);
    expect(codes).toContain("column_type_changed");
    expect(codes).toContain("column_tightened_not_null");
    expect(codes).toContain("unique_index_added");
    expect(codes).toContain("vector_dimensions_changed");

    // Dropped table -> breaking
    const repDroppedTable = validateSchemaCompatibility(v1, { version: 2, tables: [] });
    expect(repDroppedTable.level).toBe("breaking");
    expect(repDroppedTable.safe).toBe(false);
    expect(repDroppedTable.issues[0]!.code).toBe("table_dropped");
  });

  test("emits filter indexes for searchIndexes/vectorIndexes and builds executable FTS5 DDL", () => {
    const snap: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "articles",
          columns: [
            { name: "body", sqlType: "TEXT", optional: false, nullable: false },
            { name: "category", sqlType: "TEXT", optional: false, nullable: false },
            { name: "embedding", sqlType: "JSON", optional: true, nullable: true },
          ],
          indexes: [],
          searchIndexes: [{ name: "search_body", searchField: "body", filterFields: ["category"] }],
          vectorIndexes: [{ name: "vec_body", vectorField: "embedding", dimensions: 3, filterFields: ["category"] }],
        },
      ],
    };

    const diff = diffAndCompileSqliteSchema(null, snap);
    expect(diff.statements).toEqual([
      `CREATE TABLE IF NOT EXISTS "articles" ("_id" TEXT PRIMARY KEY NOT NULL, "_creationTime" REAL NOT NULL, "body" TEXT NOT NULL, "category" TEXT NOT NULL, "embedding" TEXT)`,
      `CREATE INDEX IF NOT EXISTS "idx_articles_search_search_body_filter" ON "articles" ("category")`,
      `CREATE INDEX IF NOT EXISTS "idx_articles_vector_vec_body_filter" ON "articles" ("category")`,
    ]);

    const ftsStmts = buildFtsStatementsForTable(snap.tables[0]!);
    expect(ftsStmts.length).toBeGreaterThanOrEqual(4);
    expect(ftsStmts[0]).toContain("USING fts5");

    const db = new Database(":memory:");
    for (const stmt of diff.statements) db.exec(stmt);
    for (const stmt of ftsStmts) db.exec(stmt);
    db.query(`INSERT INTO "articles" ("_id", "_creationTime", "body", "category", "embedding") VALUES (?, ?, ?, ?, ?)`).run(
      "a1",
      1,
      "Cloudflare Workers Durable Objects SQLite",
      "edge",
      "[1,0,0]",
    );
    const hits = db.query(`SELECT rowid FROM "_live_fts_articles_search_body" WHERE "_live_fts_articles_search_body" MATCH '"Durable"'`).all();
    expect(hits).toHaveLength(1);
    const changes = () => (db.query("SELECT total_changes() AS n").get() as { n: number }).n;
    const before = changes();
    db.exec("UPDATE articles SET category = 'storage', body = body WHERE _id = 'a1'");
    expect(changes() - before).toBe(1);
    db.exec("UPDATE articles SET body = 'lobby', rowid = 42 WHERE _id = 'a1'");
    const search = db.query('SELECT rowid FROM "_live_fts_articles_search_body" WHERE "_live_fts_articles_search_body" MATCH ?');
    expect(search.all("Durable")).toEqual([]);
    expect(search.all("lobby")).toEqual([{ rowid: 42 }]);
    db.exec("UPDATE articles SET rowid = 43 WHERE _id = 'a1'");
    expect(search.all("lobby")).toEqual([{ rowid: 43 }]);
    db.close();
  });

  test("computes cosine, dot, and euclidean vector similarity and ranks full-text fallback rows", () => {
    expect(computeVectorSimilarity([1, 0, 0], [1, 0, 0], "cosine")).toBeCloseTo(1, 6);
    expect(computeVectorSimilarity([1, 0, 0], [0, 1, 0], "cosine")).toBeCloseTo(0, 6);
    expect(computeVectorSimilarity([1, 0, 0], [-1, 0, 0], "cosine")).toBeCloseTo(-1, 6);
    expect(computeVectorSimilarity([0, 0, 0], [1, 0, 0], "cosine")).toBe(0);
    expect(computeVectorSimilarity([2, 3, 4], [1, 2, 3], "dot")).toBe(20);
    expect(computeVectorSimilarity([1, 2, 3], [1, 2, 3], "euclidean")).toBeCloseTo(1, 6);
    expect(computeVectorSimilarity([0, 0], [3, 4], "euclidean")).toBeCloseTo(1 / 6, 6);
    expectLiveError(() => computeVectorSimilarity([1, 2], [1, 2, 3], "cosine"), "invalid");

    const rows = [
      { _id: "1", _creationTime: 100, body: "General cloud hosting guide" },
      { _id: "2", _creationTime: 200, body: "Realtime edge database with Durable Objects SQLite" },
      { _id: "3", _creationTime: 300, body: "Edge database performance tuning for realtime apps" },
    ];
    const ranked = rankFullTextRows(rows, "body", "realtime edge database", 10);
    expect(ranked).toHaveLength(2);
    expect(ranked[0]!._id).toBe("2");
    expect(ranked[0]!._score).toBeGreaterThan(ranked[1]!._score);
  });

  test("blocks WITH RECURSIVE CPU bombs and randomblob/zeroblob memory bombs", () => {
    expectLiveError(
      () =>
        validateUserSqlQuery(
          "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x < 1000000) SELECT COUNT(*) FROM c",
          "read",
        ),
      "invalid",
    );
    expectLiveError(() => validateUserSqlQuery("SELECT hex(zeroblob(100000000))", "read"), "forbidden");
    expectLiveError(() => validateUserSqlQuery("SELECT randomblob(100000000)", "read"), "forbidden");
    expectLiveError(
      () => validateUserSqlQuery("INSERT INTO todos (_id, title) VALUES ('1', hex(randomblob(50000000)))", "write"),
      "forbidden",
    );
    expectLiveError(() => validateUserSqlQuery("SELECT printf('%100000000s', '')", "read"), "forbidden");
    expectLiveError(() => validateUserSqlQuery("SELECT format('%100000000s', '')", "read"), "forbidden");
    expectLiveError(
      () => validateUserSqlQuery("INSERT INTO todos (_id, title) SELECT _id || '_dup', title FROM todos", "write"),
      "forbidden",
    );
    // Cross-table INSERT ... SELECT remains allowed
    expect(validateUserSqlQuery("INSERT INTO archive (_id, title) SELECT _id, title FROM todos", "write").mutatedTables).toEqual([
      "archive",
    ]);

    // Caps searchIndexes, vectorIndexes, and vector dimensions
    expectLiveError(
      () =>
        validateSchemaSnapshot({
          version: 1,
          tables: [
            {
              name: "docs",
              columns: [{ name: "body", sqlType: "TEXT", optional: false, nullable: false }],
              indexes: [],
              searchIndexes: [
                { name: "s1", searchField: "body" },
                { name: "s2", searchField: "body" },
                { name: "s3", searchField: "body" },
                { name: "s4", searchField: "body" },
                { name: "s5", searchField: "body" },
              ],
            },
          ],
        }),
      "invalid",
    );
    expectLiveError(
      () =>
        validateSchemaSnapshot({
          version: 1,
          tables: [
            {
              name: "docs",
              columns: [{ name: "vec", sqlType: "JSON", optional: false, nullable: false }],
              indexes: [],
              vectorIndexes: [{ name: "v1", vectorField: "vec", dimensions: 8192 }],
            },
          ],
        }),
      "invalid",
    );
  });

  test("Wave 4: blocks nested REPLACE(), deep parens, Cartesian joins, subquery comma-join bypasses, and self-referential INSERT ... SELECT bypasses", () => {
    // Nested replace() string-expansion memory bomb blocked, single replace() allowed
    expect(validateUserSqlQuery("SELECT REPLACE(title, 'a', 'b') FROM todos", "read").tables).toEqual(["todos"]);
    expectLiveError(
      () => validateUserSqlQuery("SELECT REPLACE(REPLACE('a', 'a', 'aaaaaaaaaa'), 'a', 'aaaaaaaaaa')", "read"),
      "forbidden",
    );

    // Excessive paren nesting (> 16) blocked
    const deepParens = `${"(".repeat(18)}1${")".repeat(18)}`;
    expectLiveError(() => validateUserSqlQuery(`SELECT ${deepParens}`, "read"), "invalid");

    // Excessive || concatenation chaining (> 16) blocked
    const manyConcats = Array.from({ length: 20 }, () => "'x'").join(" || ");
    expectLiveError(() => validateUserSqlQuery(`SELECT ${manyConcats}`, "read"), "forbidden");

    // Cartesian cross-join bomb (> 6 table sources) blocked
    expectLiveError(
      () =>
        validateUserSqlQuery(
          "WITH a AS (VALUES (1),(2),(3)) SELECT * FROM a a1, a a2, a a3, a a4, a a5, a a6, a a7",
          "read",
        ),
      "forbidden",
    );

    // Subquery & TVF comma-join bypasses caught
    expectLiveError(
      () => validateUserSqlQuery("SELECT * FROM (SELECT 1) s, _live_meta", "read"),
      "forbidden",
    );
    expectLiveError(
      () => validateUserSqlQuery("SELECT * FROM (SELECT 1) AS s, temp.secret_tbl", "read"),
      "forbidden",
    );
    expectLiveError(
      () => validateUserSqlQuery("SELECT * FROM json_each('[1]') j, _live_kv", "read"),
      "forbidden",
    );

    // Self-referential INSERT/REPLACE ... SELECT bypasses caught (main., comma-join, CTE)
    expectLiveError(
      () => validateUserSqlQuery("INSERT INTO todos (_id, title) SELECT _id || '_2', title FROM main.todos", "write"),
      "forbidden",
    );
    expectLiveError(
      () => validateUserSqlQuery("INSERT INTO todos (_id, title) SELECT t._id || '_2', t.title FROM other o, todos t", "write"),
      "forbidden",
    );
    expectLiveError(
      () =>
        validateUserSqlQuery(
          "WITH copy AS (SELECT _id, title FROM todos) INSERT INTO todos (_id, title) SELECT _id || '_2', title FROM copy",
          "write",
        ),
      "forbidden",
    );
  });

  test("Wave 5: blocks CTE name-shadowing bypasses and sequential REPLACE/CONCAT/HEX/QUOTE bombs", () => {
    // CTE name-shadowing: write targets & schema-qualified main.<table> are NEVER hidden by a CTE of the same name
    expectLiveError(
      () =>
        validateUserSqlQuery(
          "WITH items AS (SELECT 1) INSERT INTO main.items (_id, title) SELECT _id || '_2', title FROM main.items",
          "write",
        ),
      "forbidden",
    );
    expectLiveError(
      () =>
        validateUserSqlQuery(
          "WITH items AS (SELECT 1) INSERT INTO items (_id, title) SELECT _id || '_2', title FROM main.items",
          "write",
        ),
      "forbidden",
    );
    expect(
      extractMutatedTables("WITH items AS (SELECT 1) INSERT INTO main.items (_id, title) SELECT _id, title FROM main.items"),
    ).toEqual(["items"]);
    const shadowedInsert = validateUserSqlQuery(
      "WITH items AS (SELECT 1 AS x) INSERT INTO items (_id, title) VALUES ('1', 'hello')",
      "write",
    );
    expect(shadowedInsert.mutatedTables).toEqual(["items"]);

    // Sequential REPLACE() (> 1 call) blocked
    expectLiveError(
      () => validateUserSqlQuery("SELECT REPLACE(a, 'x', 'y'), REPLACE(b, 'x', 'y') FROM todos", "read"),
      "forbidden",
    );

    // REPLACE() inside CTE (WITH) or subquery blocked
    expectLiveError(
      () => validateUserSqlQuery("WITH a AS (SELECT REPLACE('x', 'x', 'xxxx') AS s) SELECT s FROM a", "read"),
      "forbidden",
    );
    expectLiveError(
      () => validateUserSqlQuery("WITH a AS (SELECT 'x' AS s) SELECT REPLACE(s, 'x', 'xxxx') FROM a", "read"),
      "forbidden",
    );
    expectLiveError(
      () => validateUserSqlQuery("SELECT * FROM (SELECT REPLACE(title, 'a', 'b') FROM todos)", "read"),
      "forbidden",
    );

    // Oversized inline string literal inside REPLACE() blocked
    expectLiveError(
      () => validateUserSqlQuery(`SELECT REPLACE('${"a".repeat(5000)}', 'a', 'b')`, "read"),
      "payload_too_large",
    );

    // HEX()/QUOTE() capped to 2 total calls across the query
    expect(validateUserSqlQuery("SELECT HEX(title), QUOTE(title) FROM todos", "read").tables).toEqual(["todos"]);
    expectLiveError(
      () => validateUserSqlQuery("SELECT HEX(a), HEX(b), QUOTE(c) FROM todos", "read"),
      "forbidden",
    );

    // CONCAT() and CONCAT_WS() counted toward concatOpCount (max 16)
    expect(validateUserSqlQuery("SELECT CONCAT(title, '-', _id) FROM todos", "read").tables).toEqual(["todos"]);
    const manyConcatArgs = Array.from({ length: 18 }, () => "'x'").join(", ");
    expectLiveError(() => validateUserSqlQuery(`SELECT CONCAT(${manyConcatArgs})`, "read"), "forbidden");
    expectLiveError(() => validateUserSqlQuery(`SELECT CONCAT_WS('-', ${manyConcatArgs})`, "read"), "forbidden");
  });

  test("Wave 6: tracks hasReplaceCall through SQL comments, caps REPLACE literals at 256 chars, and blocks multi-table group_concat/json_group_* Cartesian bombs", () => {
    const commented = validateUserSqlQuery("SELECT length(replace/*x*/(?, 'a', ?))", "read");
    expect(commented.hasReplaceCall).toBe(true);
    expect(validateUserSqlQuery("SELECT title FROM todos", "read").hasReplaceCall).toBe(false);

    // Literal > 256 chars inside REPLACE() blocked
    expectLiveError(
      () => validateUserSqlQuery(`SELECT REPLACE(title, 'a', '${"b".repeat(300)}') FROM todos`, "read"),
      "payload_too_large",
    );

    // Single-table group_concat / json_group_array still allowed
    expect(validateUserSqlQuery("SELECT group_concat(title) FROM todos", "read").tables).toEqual(["todos"]);
    expect(validateUserSqlQuery("SELECT json_group_array(title) FROM todos", "read").tables).toEqual(["todos"]);

    // Multi-table Cartesian aggregate bombs blocked
    expectLiveError(
      () => validateUserSqlQuery("SELECT length(group_concat(a.title)) FROM todos a, todos b", "read"),
      "forbidden",
    );
    expectLiveError(
      () => validateUserSqlQuery("SELECT json_group_array(a.title) FROM todos a JOIN todos b ON 1=1", "read"),
      "forbidden",
    );
    expectLiveError(
      () => validateUserSqlQuery("SELECT json_group_object(a._id, b.title) FROM todos a, todos b", "read"),
      "forbidden",
    );
  });
});

describe("Clustered WITHOUT ROWID tables and partitionBy sharding metadata", () => {
  test("compiles WITHOUT ROWID DDL, skips redundant prefix indexes, honors idIndex, and executes cleanly on SQLite", () => {
    const snap: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "messages",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "author", sqlType: "TEXT", optional: false, nullable: false },
            { name: "body", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [
            { name: "by_room", fields: ["room"] },
            { name: "by_room_seq", fields: ["room", "seq"] },
            { name: "uniq_room_seq", fields: ["room", "seq"], unique: true },
            { name: "by_author", fields: ["author"] },
          ],
          clustered: { fields: ["room", "seq"] },
          partitionBy: "room",
        },
        {
          name: "events",
          columns: [
            { name: "orgId", sqlType: "TEXT", optional: false, nullable: false },
            { name: "ts", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "payload", sqlType: "JSON", optional: false, nullable: false },
          ],
          indexes: [
            { name: "by_org_ts", fields: ["orgId", "ts"] },
            { name: "by_org", fields: ["orgId"] },
          ],
          clustered: { fields: ["orgId", "ts"], idIndex: false },
          partitionBy: "orgId",
        },
        {
          name: "direct_id",
          columns: [{ name: "val", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
          clustered: { fields: ["_id"] },
        },
      ],
    };

    const diff = diffAndCompileSqliteSchema(null, snap);
    expect(diff.warnings).toEqual([]);
    expect(diff.destructiveChanges).toEqual([]);
    expect(diff.statements).toEqual([
      `CREATE TABLE IF NOT EXISTS "messages" ("_id" TEXT NOT NULL, "_creationTime" REAL NOT NULL, "room" TEXT NOT NULL, "seq" INTEGER NOT NULL, "author" TEXT NOT NULL, "body" TEXT NOT NULL, PRIMARY KEY ("room", "seq", "_id")) WITHOUT ROWID`,
      `CREATE UNIQUE INDEX IF NOT EXISTS "idx_messages__id" ON "messages" ("_id")`,
      `CREATE UNIQUE INDEX IF NOT EXISTS "idx_messages_uniq_room_seq" ON "messages" ("room", "seq")`,
      `CREATE INDEX IF NOT EXISTS "idx_messages_by_author" ON "messages" ("author")`,
      `CREATE TABLE IF NOT EXISTS "events" ("_id" TEXT NOT NULL, "_creationTime" REAL NOT NULL, "orgId" TEXT NOT NULL, "ts" INTEGER NOT NULL, "payload" TEXT NOT NULL, PRIMARY KEY ("orgId", "ts", "_id")) WITHOUT ROWID`,
      `CREATE TABLE IF NOT EXISTS "direct_id" ("_id" TEXT NOT NULL, "_creationTime" REAL NOT NULL, "val" TEXT NOT NULL, PRIMARY KEY ("_id")) WITHOUT ROWID`,
    ]);

    // Execute all DDL against real SQLite and verify physical query plans and indexes
    const db = new Database(":memory:");
    for (const stmt of diff.statements) db.exec(stmt);

    // events (idIndex: false) has ZERO secondary indexes — only the clustered PRIMARY KEY B-tree
    const eventIndexes = db.query(`PRAGMA index_list("events")`).all() as Array<{ name: string; origin: string }>;
    expect(eventIndexes.filter((idx) => idx.origin === "c")).toEqual([]);

    // messages has idx_messages__id, idx_messages_uniq_room_seq, idx_messages_by_author (no by_room or by_room_seq)
    const msgIndexes = db.query(`PRAGMA index_list("messages")`).all() as Array<{ name: string; origin: string }>;
    expect(msgIndexes.filter((idx) => idx.origin === "c").map((i) => i.name).sort()).toEqual([
      "idx_messages__id",
      "idx_messages_by_author",
      "idx_messages_uniq_room_seq",
    ]);

    db.query(`INSERT INTO "messages" ("_id", "_creationTime", "room", "seq", "author", "body") VALUES (?, ?, ?, ?, ?, ?)`).run(
      "m1",
      100,
      "general",
      1,
      "alice",
      "hello",
    );
    db.query(`INSERT INTO "messages" ("_id", "_creationTime", "room", "seq", "author", "body") VALUES (?, ?, ?, ?, ?, ?)`).run(
      "m2",
      101,
      "general",
      2,
      "bob",
      "world",
    );

    // Range scan by (room, seq) uses the clustered PRIMARY KEY directly
    const rangePlan = db
      .query(`EXPLAIN QUERY PLAN SELECT * FROM "messages" WHERE "room" = ? AND "seq" > ? ORDER BY "seq" ASC`)
      .all("general", 0) as Array<{ detail: string }>;
    expect(rangePlan.some((p) => p.detail.includes("USING PRIMARY KEY"))).toBe(true);

    // Point lookup by _id uses the unique _id secondary index
    const idPlan = db
      .query(`EXPLAIN QUERY PLAN SELECT * FROM "messages" WHERE "_id" = ?`)
      .all("m1") as Array<{ detail: string }>;
    expect(idPlan.some((p) => p.detail.includes("idx_messages__id"))).toBe(true);

    // Forward migration: add column, add prefix index (skipped), add non-prefix index (emitted)
    const v2: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          ...snap.tables[0]!,
          columns: [
            ...snap.tables[0]!.columns,
            { name: "edited", sqlType: "BOOLEAN", optional: true, nullable: false },
          ],
          indexes: [
            ...snap.tables[0]!.indexes,
            { name: "by_room_prefix_again", fields: ["room"] },
            { name: "by_creation", fields: ["_creationTime"] },
          ],
        },
        snap.tables[1]!,
        snap.tables[2]!,
      ],
    };
    const diff2 = diffAndCompileSqliteSchema(snap, v2);
    expect(diff2.destructiveChanges).toEqual([]);
    expect(diff2.statements).toEqual([
      `ALTER TABLE "messages" ADD COLUMN "edited" INTEGER`,
      `CREATE INDEX IF NOT EXISTS "idx_messages_by_creation" ON "messages" ("_creationTime")`,
    ]);
    for (const stmt of diff2.statements) db.exec(stmt);
  });

  test("normalizes SDK record-map snapshots with clustered/partitionBy and rejects invalid specs", () => {
    // Record-map snapshot with empty searchIndexes: [] (as emitted by SDK toSnapshot()) succeeds
    const normalized = normalizeSchemaSnapshot({
      version: 1,
      tables: {
        messages: {
          name: "messages",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
          ],
          indexes: [{ name: "by_room_seq", fields: ["room", "seq"], unique: false }],
          searchIndexes: [],
          vectorIndexes: [],
          clustered: { fields: ["ROOM", "seq"], idIndex: false },
          partitionBy: "ROOM",
        },
      },
    });
    expect(normalized.tables[0]!.clustered).toEqual({
      fields: ["room", "seq"],
      idIndex: false,
    });
    expect(normalized.tables[0]!.partitionBy).toBe("room");

    // Rejects invalid clustered specs
    const baseCols = [
      { name: "room", sqlType: "TEXT" as const, optional: false, nullable: false },
      { name: "opt", sqlType: "TEXT" as const, optional: true, nullable: false },
      { name: "nil", sqlType: "TEXT" as const, optional: false, nullable: true },
      { name: "meta", sqlType: "JSON" as const, optional: false, nullable: false },
    ];
    for (const badTable of [
      { name: "t", columns: baseCols, indexes: [], clustered: { fields: [] } },
      { name: "t", columns: baseCols, indexes: [], clustered: { fields: ["missing"] } },
      { name: "t", columns: baseCols, indexes: [], clustered: { fields: ["room", "room"] } },
      { name: "t", columns: baseCols, indexes: [], clustered: { fields: ["opt"] } },
      { name: "t", columns: baseCols, indexes: [], clustered: { fields: ["nil"] } },
      { name: "t", columns: baseCols, indexes: [], clustered: { fields: ["meta"] } },
      { name: "t", columns: baseCols, indexes: [], clustered: { fields: ["room"], idIndex: "yes" } },
      {
        name: "t",
        columns: baseCols,
        indexes: [],
        searchIndexes: [{ name: "s", searchField: "room" }],
        clustered: { fields: ["room"] },
      },
      // Invalid partitionBy specs
      { name: "t", columns: baseCols, indexes: [], partitionBy: "" },
      { name: "t", columns: baseCols, indexes: [], partitionBy: "missing" },
      { name: "t", columns: baseCols, indexes: [], partitionBy: "opt" },
      { name: "t", columns: baseCols, indexes: [], partitionBy: "nil" },
      { name: "t", columns: baseCols, indexes: [], partitionBy: "meta" },
      { name: "t", columns: baseCols, indexes: [], partitionBy: "_id" },
    ]) {
      expectLiveError(
        () => validateSchemaSnapshot({ version: 1, tables: [badTable] }),
        "invalid",
      );
    }

    // buildFtsStatementsForTable rejects clustered table with searchIndexes
    expectLiveError(
      () =>
        buildFtsStatementsForTable({
          name: "t",
          columns: [{ name: "body", sqlType: "TEXT", optional: false, nullable: false }],
          indexes: [],
          searchIndexes: [{ name: "s", searchField: "body" }],
          clustered: { fields: ["body"] },
        }),
      "invalid",
    );
  });

  test("marks clustered and partitionBy changes as breaking compatibility issues", () => {
    const v1: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "messages",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "tenantId", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [],
          clustered: { fields: ["room", "seq"] }, // idIndex omitted -> defaults to true
          partitionBy: "room",
        },
      ],
    };

    // Omitted idIndex vs explicit idIndex: true is identical -> safe
    const v1Same: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          ...v1.tables[0]!,
          clustered: { fields: ["room", "seq"], idIndex: true },
          partitionBy: "room",
        },
      ],
    };
    const sameReport = validateSchemaCompatibility(v1, v1Same);
    expect(sameReport.level).toBe("safe");
    expect(sameReport.safe).toBe(true);
    expect(sameReport.issues).toEqual([]);

    // Changing clustered idIndex or fields, or changing partitionBy -> breaking
    const v2Breaking: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          ...v1.tables[0]!,
          clustered: { fields: ["room", "seq"], idIndex: false },
          partitionBy: "tenantId",
        },
      ],
    };
    const breakReport = validateSchemaCompatibility(v1, v2Breaking);
    expect(breakReport.level).toBe("breaking");
    expect(breakReport.safe).toBe(false);
    expect(breakReport.issues.map((i) => i.code).sort()).toEqual([
      "clustered_changed",
      "partition_changed",
    ]);

    const breakDiff = diffAndCompileSqliteSchema(v1, v2Breaking);
    expect(breakDiff.destructiveChanges).toHaveLength(2);
    expect(breakDiff.statements).toEqual([]);

    // Removing clustered or partitionBy -> breaking
    const v2Removed: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          name: "messages",
          columns: v1.tables[0]!.columns,
          indexes: [],
        },
      ],
    };
    const removedReport = validateSchemaCompatibility(v1, v2Removed);
    expect(removedReport.level).toBe("breaking");
    expect(removedReport.issues.map((i) => i.code).sort()).toEqual([
      "clustered_changed",
      "partition_changed",
    ]);

    // Bug 8b: effectiveSnapshot preserves ACTUAL SQLite table layout when unsupported in-place changes are skipped
    expect(breakDiff.effectiveSnapshot.tables[0]!.clustered).toEqual(v1.tables[0]!.clustered);
    expect(breakDiff.effectiveSnapshot.tables[0]!.partitionBy).toBe("room");

    const removedDiff = diffAndCompileSqliteSchema(v1, v2Removed);
    expect(removedDiff.effectiveSnapshot.tables[0]!.clustered).toEqual(v1.tables[0]!.clustered);
    expect(removedDiff.effectiveSnapshot.tables[0]!.partitionBy).toBe("room");
  });

  test("Track 1 Bug 3: blocks parenthesized table lists, NOT INDEXED / INDEXED BY comma-joins, CTE self-shadowing, and apostrophe identifiers", () => {
    // Parenthesized table lists: FROM (t), FROM ((t)), FROM (_cf_*), FROM (dev_*), FROM (temp.*)
    expect(extractReferencedTables("SELECT * FROM (todos)")).toEqual(["todos"]);
    expect(extractReferencedTables("SELECT * FROM ((todos))")).toEqual(["todos"]);
    expect(extractReferencedTables("SELECT * FROM (todos a, items b)")).toEqual(["todos", "items"]);
    expect(extractReferencedTables("SELECT * FROM ((todos a) JOIN (items b) ON a._id = b._id)")).toEqual(["todos", "items"]);

    const bypassReads = [
      "SELECT * FROM (_cf_KV)",
      "SELECT * FROM ((_cf_KV))",
      "SELECT * FROM (main._cf_KV)",
      "SELECT * FROM (dev_secret)",
      "SELECT * FROM ((temp.todos))",
      "SELECT * FROM (sqlite_master)",
      "SELECT * FROM todos NOT INDEXED, _cf_KV",
      "SELECT * FROM todos t NOT INDEXED, dev_secret",
      "SELECT * FROM todos INDEXED BY idx_a, _cf_KV",
      "SELECT * FROM todos AS t INDEXED BY idx_a, temp.todos",
      "SELECT * FROM todos NOT INDEXED, (dev_secret)",
      `SELECT * FROM "todos'x" AS t, _cf_KV`,
      "SELECT * FROM `todos'x`, dev_secret",
      "SELECT * FROM [todos'x], temp.evil",
      "SELECT * FROM (SELECT 1) s NOT INDEXED, _cf_KV",
      "WITH dev_secret AS (SELECT * FROM dev_secret) SELECT * FROM dev_secret",
      "SELECT group_concat(a.title) FROM (todos a, todos b)",
      "SELECT group_concat(a.title) FROM (todos a JOIN todos b ON 1=1)",
      "SELECT group_concat(a.title) FROM todos a NOT INDEXED, todos b",
      "SELECT group_concat(a.title) FROM todos a INDEXED BY idx_a, todos b",
      "SELECT * FROM (todos a, todos b, todos c, todos d, todos e, todos f, todos g)",
    ];
    for (const q of bypassReads) {
      expectLiveError(() => validateUserSqlQuery(q, "read"), "forbidden");
    }

    // Exponential self-doubling writes via parens, NOT INDEXED, INDEXED BY, and CTE self-shadowing
    const selfDoublingWrites = [
      "INSERT INTO todos (_id, title) SELECT _id || '_2', title FROM (todos)",
      "INSERT INTO todos (_id, title) SELECT _id || '_2', title FROM ((todos))",
      "INSERT INTO todos (_id, title) SELECT _id || '_2', title FROM other NOT INDEXED, todos",
      "INSERT INTO todos (_id, title) SELECT _id || '_2', title FROM other INDEXED BY idx_o, (todos)",
      "WITH todos AS (SELECT * FROM todos) INSERT INTO todos (_id, title) SELECT _id || '_2', title FROM todos",
    ];
    for (const w of selfDoublingWrites) {
      expectLiveError(() => validateUserSqlQuery(w, "write"), "forbidden");
    }

    // Optional allowedTables enforcement rejects non-schema tables
    expect(validateUserSqlQuery("SELECT * FROM (todos)", "read", ["todos"]).tables).toEqual(["todos"]);
    expectLiveError(() => validateUserSqlQuery("SELECT * FROM (other_tbl)", "read", ["todos"]), "forbidden");
  });

  test("Track 1 Bug 8b: breaking migration preserves column sqlType and skips FTS5 searchIndexes when table remains clustered", () => {
    const v1: SchemaSnapshot = {
      version: 1,
      tables: [
        {
          name: "events",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "seq", sqlType: "INTEGER", optional: false, nullable: false },
            { name: "body", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [],
          clustered: { fields: ["room", "seq"], idIndex: false },
        },
      ],
    };
    const v2: SchemaSnapshot = {
      version: 2,
      tables: [
        {
          name: "events",
          columns: [
            { name: "room", sqlType: "TEXT", optional: false, nullable: false },
            { name: "seq", sqlType: "TEXT", optional: false, nullable: false },
            { name: "body", sqlType: "TEXT", optional: false, nullable: false },
          ],
          indexes: [],
          searchIndexes: [{ name: "by_body", searchField: "body" }],
        },
      ],
    };

    const diff = diffAndCompileSqliteSchema(v1, v2);
    const eff = diff.effectiveSnapshot.tables[0]!;
    expect(eff.clustered).toEqual({ fields: ["room", "seq"], idIndex: false });
    expect(eff.columns.find((c) => c.name === "seq")!.sqlType).toBe("INTEGER");
    expect(eff.searchIndexes).toBeUndefined();
    expect(diff.warnings.some((w) => w.includes("WITHOUT ROWID"))).toBe(true);
  });
});
