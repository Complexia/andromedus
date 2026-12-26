import { describe, expect, test } from "bun:test";
import { defineSchema, defineTable } from "./schema.js";
import { AndromedusError } from "./types.js";
import { v } from "./values.js";
import {
  attachPostgresOutboxTriggersSql,
  createPostgresOutboxRelay,
  createPostgresWalCdcProcessor,
  decodePgOutputMessage,
  decodeWal2JsonMessage,
  formatLsn,
  generatePostgresFullSetupSql,
  generatePostgresOutboxSql,
  generatePostgresPublicationSql,
  parseLsn,
  runPgQuery,
  type CdcIngestInput,
  type CdcIngestResult,
  type CdcIngestTarget,
  type PgOutputRelation,
  type PostgresOutboxRow,
  type PostgresQueryExecutor,
} from "./postgres.js";

// ---------------------------------------------------------------------------
// Binary `pgoutput` v1 test packet builders (exact Postgres wire format)
// ---------------------------------------------------------------------------

const utf8Encoder = new TextEncoder();

class PgPacketBuilder {
  private readonly chunks: Uint8Array[] = [];

  u8(val: number): this {
    this.chunks.push(new Uint8Array([val & 0xff]));
    return this;
  }

  char(ch: string): this {
    return this.u8(ch.charCodeAt(0));
  }

  u16(val: number): this {
    const buf = new Uint8Array(2);
    new DataView(buf.buffer).setUint16(0, val, false);
    this.chunks.push(buf);
    return this;
  }

  u32(val: number): this {
    const buf = new Uint8Array(4);
    new DataView(buf.buffer).setUint32(0, val, false);
    this.chunks.push(buf);
    return this;
  }

  i32(val: number): this {
    const buf = new Uint8Array(4);
    new DataView(buf.buffer).setInt32(0, val, false);
    this.chunks.push(buf);
    return this;
  }

  u64(val: bigint): this {
    const buf = new Uint8Array(8);
    new DataView(buf.buffer).setBigUint64(0, val, false);
    this.chunks.push(buf);
    return this;
  }

  i64(val: bigint): this {
    const buf = new Uint8Array(8);
    new DataView(buf.buffer).setBigInt64(0, val, false);
    this.chunks.push(buf);
    return this;
  }

  cstring(str: string): this {
    const encoded = utf8Encoder.encode(str);
    const buf = new Uint8Array(encoded.byteLength + 1);
    buf.set(encoded, 0);
    buf[encoded.byteLength] = 0;
    this.chunks.push(buf);
    return this;
  }

  bytes(data: Uint8Array): this {
    this.chunks.push(data);
    return this;
  }

  tuple(
    cols: Array<
      | { kind: "n" }
      | { kind: "u" }
      | { kind: "t"; value: string }
      | { kind: "b"; value: Uint8Array }
    >,
  ): this {
    this.u16(cols.length);
    for (const col of cols) {
      this.char(col.kind);
      if (col.kind === "t") {
        const encoded = utf8Encoder.encode(col.value);
        this.i32(encoded.byteLength);
        this.bytes(encoded);
      } else if (col.kind === "b") {
        this.i32(col.value.byteLength);
        this.bytes(col.value);
      }
    }
    return this;
  }

  build(): Uint8Array {
    const total = this.chunks.reduce((acc, c) => acc + c.byteLength, 0);
    const out = new Uint8Array(total);
    let offset = 0;
    for (const chunk of this.chunks) {
      out.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return out;
  }
}

function encodeRelationPacket(rel: {
  relId: number;
  namespace: string;
  name: string;
  replicaIdentity?: string;
  columns: Array<{ flags?: number; name: string; typeOid: number; typeMod?: number }>;
}): Uint8Array {
  const b = new PgPacketBuilder()
    .char("R")
    .u32(rel.relId)
    .cstring(rel.namespace)
    .cstring(rel.name)
    .char(rel.replicaIdentity ?? "f")
    .u16(rel.columns.length);

  for (const col of rel.columns) {
    b.u8(col.flags ?? 0)
      .cstring(col.name)
      .u32(col.typeOid)
      .i32(col.typeMod ?? -1);
  }
  return b.build();
}

function encodeBeginPacket(finalLsn: bigint, commitTimeMicros: bigint, xid: number): Uint8Array {
  return new PgPacketBuilder()
    .char("B")
    .u64(finalLsn)
    .i64(commitTimeMicros)
    .u32(xid)
    .build();
}

function encodeCommitPacket(
  commitLsn: bigint,
  endLsn: bigint,
  commitTimeMicros: bigint,
  flags = 0,
): Uint8Array {
  return new PgPacketBuilder()
    .char("C")
    .u8(flags)
    .u64(commitLsn)
    .u64(endLsn)
    .i64(commitTimeMicros)
    .build();
}

// ---------------------------------------------------------------------------
// In-memory mock Postgres outbox executor + mock CDC ingest target
// ---------------------------------------------------------------------------

class MockPostgresOutboxDb implements PostgresQueryExecutor {
  readonly rows: Array<PostgresOutboxRow & { published_at: Date | null }> = [];
  readonly sqlLog: string[] = [];
  private nextSeq = 1;
  private returnPlainArray: boolean;
  private snapshotBeforeTx: Array<PostgresOutboxRow & { published_at: Date | null }> | null = null;

  constructor(options?: { returnPlainArray?: boolean }) {
    this.returnPlainArray = options?.returnPlainArray ?? false;
  }

  insertOutboxRow(input: {
    table: string;
    op: "insert" | "update" | "delete";
    rowId: string;
    before?: Record<string, unknown> | null;
    after?: Record<string, unknown> | null;
    createdAt?: Date | string;
    stringifyJson?: boolean;
  }): number {
    const seq = this.nextSeq++;
    const beforeVal = input.before ?? null;
    const afterVal = input.after ?? null;
    this.rows.push({
      seq,
      table_name: input.table,
      op: input.op,
      row_id: input.rowId,
      before_json: input.stringifyJson && beforeVal ? JSON.stringify(beforeVal) : beforeVal,
      after_json: input.stringifyJson && afterVal ? JSON.stringify(afterVal) : afterVal,
      created_at: input.createdAt ?? new Date(1_700_000_000_000 + seq * 1000),
      published_at: null,
    });
    return seq;
  }

  async query<Row extends Record<string, unknown> = Record<string, unknown>>(
    sql: string,
    params?: readonly unknown[],
  ): Promise<{ rows: Row[] } | Row[]> {
    this.sqlLog.push(sql);
    const trimmed = sql.trim().toUpperCase();

    if (trimmed === "BEGIN") {
      this.snapshotBeforeTx = this.rows.map((r) => ({ ...r }));
      return this.wrap<Row>([]);
    }
    if (trimmed === "COMMIT") {
      this.snapshotBeforeTx = null;
      return this.wrap<Row>([]);
    }
    if (trimmed === "ROLLBACK") {
      if (this.snapshotBeforeTx) {
        this.rows.length = 0;
        this.rows.push(...this.snapshotBeforeTx);
        this.snapshotBeforeTx = null;
      }
      return this.wrap<Row>([]);
    }

    if (trimmed.startsWith("SELECT")) {
      const limit = Number(params?.[0] ?? 200);
      const selected = this.rows
        .filter((r) => r.published_at === null)
        .sort((a, b) => Number(a.seq) - Number(b.seq))
        .slice(0, limit)
        .map((r) => ({ ...r }) as unknown as Row);
      return this.wrap<Row>(selected);
    }

    if (trimmed.startsWith("UPDATE")) {
      const seqs = new Set((params?.[0] as number[]) ?? []);
      const now = new Date();
      for (const row of this.rows) {
        if (seqs.has(Number(row.seq)) && row.published_at === null) {
          row.published_at = now;
        }
      }
      return this.wrap<Row>([]);
    }

    if (trimmed.startsWith("DELETE")) {
      const ageMs = Number(params?.[0] ?? 0);
      const cutoff = Date.now() - ageMs;
      for (let i = this.rows.length - 1; i >= 0; i--) {
        const row = this.rows[i]!;
        if (row.published_at !== null && row.published_at.getTime() < cutoff) {
          this.rows.splice(i, 1);
        }
      }
      return this.wrap<Row>([]);
    }

    return this.wrap<Row>([]);
  }

  private wrap<Row extends Record<string, unknown>>(rows: Row[]): { rows: Row[] } | Row[] {
    return this.returnPlainArray ? rows : { rows };
  }
}

class MockCdcTarget implements CdcIngestTarget {
  readonly calls: CdcIngestInput[] = [];
  failNextErrors: Error[] = [];
  deduplicatedKeys = new Set<string>();
  delayMs = 0;
  maxConcurrent = 0;
  private activeCalls = 0;

  async ingest(input: CdcIngestInput): Promise<CdcIngestResult> {
    this.activeCalls += 1;
    this.maxConcurrent = Math.max(this.maxConcurrent, this.activeCalls);
    try {
      if (this.delayMs > 0) {
        await new Promise((resolve) => setTimeout(resolve, this.delayMs));
      }
      const err = this.failNextErrors.shift();
      if (err) {
        throw err;
      }
      this.calls.push(input);
      const deduplicated =
        input.idempotencyKey !== undefined && this.deduplicatedKeys.has(input.idempotencyKey);
      if (input.idempotencyKey) {
        this.deduplicatedKeys.add(input.idempotencyKey);
      }
      return {
        accepted: input.changes.length,
        deduplicated,
      };
    } finally {
      this.activeCalls -= 1;
    }
  }
}

// ---------------------------------------------------------------------------
// 1. Outbox SQL, Trigger SQL, Full Setup SQL, Publication SQL
// ---------------------------------------------------------------------------

describe("postgres: SQL generators", () => {
  const appSchema = defineSchema({
    tasks: defineTable({
      title: v.string(),
      done: v.boolean(),
      priority: v.int(),
    }).index("by_done", ["done"]),
    users: defineTable({
      email: v.string(),
      name: v.optional(v.string()),
    }).uniqueIndex("by_email", ["email"]),
  });

  test("generatePostgresOutboxSql emits table, partial index, and trigger function", () => {
    const stmts = generatePostgresOutboxSql();
    expect(stmts).toHaveLength(4);

    const [tableSql, indexSql, fnSql, publishedIndexSql] = stmts;
    expect(tableSql).toContain('CREATE TABLE IF NOT EXISTS "public"."_andromedus_outbox"');
    expect(tableSql).toContain('"seq" BIGSERIAL PRIMARY KEY');
    expect(tableSql).toContain(`CHECK ("op" IN ('insert', 'update', 'delete'))`);
    expect(tableSql).toContain('"before_json" JSONB');
    expect(tableSql).toContain('"after_json" JSONB');
    expect(tableSql).toContain('"published_at" TIMESTAMPTZ');

    expect(indexSql).toContain('CREATE INDEX IF NOT EXISTS "idx__andromedus_outbox_unpublished"');
    expect(indexSql).toContain('ON "public"."_andromedus_outbox" ("seq") WHERE "published_at" IS NULL');
    expect(publishedIndexSql).toContain('CREATE INDEX IF NOT EXISTS "idx__andromedus_outbox_published_at"');
    expect(publishedIndexSql).toContain('ON "public"."_andromedus_outbox" ("published_at") WHERE "published_at" IS NOT NULL');

    expect(fnSql).toContain('CREATE OR REPLACE FUNCTION "public"."andromedus_capture_change"()');
    expect(fnSql).toContain("to_jsonb(NEW)");
    expect(fnSql).toContain("to_jsonb(OLD)");
    expect(fnSql).toContain("v_after->>'_id'");
    expect(fnSql).toContain("v_after->>'id'");
    expect(fnSql).toContain("PERFORM pg_notify('andromedus_changes', TG_TABLE_NAME || ':' || TG_OP)");
  });

  test("generatePostgresOutboxSql supports custom schema, outboxTable, notifyChannel, idColumn", () => {
    const stmts = generatePostgresOutboxSql({
      schema: "app",
      outboxTable: "_cdc_events",
      notifyChannel: "app_cdc",
      idColumn: "uuid",
      functionName: "capture_cdc",
    });

    expect(stmts[0]).toContain('CREATE TABLE IF NOT EXISTS "app"."_cdc_events"');
    expect(stmts[1]).toContain('ON "app"."_cdc_events" ("seq") WHERE "published_at" IS NULL');
    expect(stmts[2]).toContain('CREATE OR REPLACE FUNCTION "app"."capture_cdc"()');
    expect(stmts[2]).toContain("v_after->>'uuid'");
    expect(stmts[2]).toContain("pg_notify('app_cdc'");
  });

  test("attachPostgresOutboxTriggersSql works with string arrays, SchemaDefinition, and SchemaSnapshot", () => {
    const fromArray = attachPostgresOutboxTriggersSql(["tasks", "users", "tasks"]);
    expect(fromArray).toHaveLength(4); // deduplicated 2 tables * 2 statements
    expect(fromArray[0]).toBe('DROP TRIGGER IF EXISTS "andromedus_outbox_tasks" ON "public"."tasks"');
    expect(fromArray[1]).toBe(
      'CREATE TRIGGER "andromedus_outbox_tasks" AFTER INSERT OR UPDATE OR DELETE ON "public"."tasks" FOR EACH ROW EXECUTE FUNCTION "public"."andromedus_capture_change"()',
    );

    const fromSchema = attachPostgresOutboxTriggersSql(appSchema, {
      schema: "billing",
      triggerPrefix: "cdc_trig",
      functionName: "capture_row",
    });
    expect(fromSchema).toHaveLength(4);
    expect(fromSchema[0]).toContain('DROP TRIGGER IF EXISTS "cdc_trig_tasks" ON "billing"."tasks"');
    expect(fromSchema[1]).toContain('EXECUTE FUNCTION "billing"."capture_row"()');

    const fromSnapshot = attachPostgresOutboxTriggersSql(appSchema.toSnapshot());
    expect(fromSnapshot).toEqual(fromArray);
  });

  test("rejects reserved and invalid table names", () => {
    for (const bad of ["_internal", "sqlite_master", "select", "123tasks", "bad-table", ""]) {
      expect(() => attachPostgresOutboxTriggersSql([bad])).toThrow(AndromedusError);
      expect(() => generatePostgresPublicationSql([bad])).toThrow(AndromedusError);
    }
    expect(() => generatePostgresOutboxSql({ schema: "bad-schema" })).toThrow(AndromedusError);
    expect(() => generatePostgresOutboxSql({ notifyChannel: "bad;drop" })).toThrow(AndromedusError);
  });

  test("generatePostgresFullSetupSql combines Postgres schema DDL, outbox SQL, and triggers", () => {
    const full = generatePostgresFullSetupSql(appSchema);
    // 2 CREATE TABLE + 2 CREATE INDEX + 4 outbox stmts + 4 trigger stmts = 12
    expect(full).toHaveLength(12);
    expect(full[0]).toContain('CREATE TABLE IF NOT EXISTS "tasks"');
    expect(full[0]).toContain("BIGINT NOT NULL"); // Postgres dialect mapping
    expect(full.some((s) => s.includes('CREATE TABLE IF NOT EXISTS "public"."_andromedus_outbox"'))).toBe(true);
    expect(full.some((s) => s.includes('CREATE TRIGGER "andromedus_outbox_users"'))).toBe(true);

    const withoutDdl = generatePostgresFullSetupSql(appSchema, { includeSchemaDdl: false });
    expect(withoutDdl).toHaveLength(8); // 4 outbox + 4 triggers

    const fromSnapshot = generatePostgresFullSetupSql(appSchema.toSnapshot());
    expect(fromSnapshot).toEqual(full);
  });

  test("generatePostgresPublicationSql emits REPLICA IDENTITY FULL and CREATE PUBLICATION", () => {
    const stmts = generatePostgresPublicationSql(appSchema, {
      publicationName: "my_pub",
      schema: "public",
    });
    expect(stmts).toEqual([
      'ALTER TABLE "public"."tasks" REPLICA IDENTITY FULL',
      'ALTER TABLE "public"."users" REPLICA IDENTITY FULL',
      'CREATE PUBLICATION "my_pub" FOR TABLE "public"."tasks", "public"."users"',
    ]);

    const withoutFull = generatePostgresPublicationSql(["tasks"], {
      replicaIdentityFull: false,
    });
    expect(withoutFull).toEqual([
      'CREATE PUBLICATION "andromedus_pub" FOR TABLE "public"."tasks"',
    ]);

    expect(() => generatePostgresPublicationSql([])).toThrow(AndromedusError);
  });
});

// ---------------------------------------------------------------------------
// 2. PostgresOutboxRelay + runPgQuery
// ---------------------------------------------------------------------------

describe("postgres: PostgresOutboxRelay", () => {
  test("runPgQuery normalizes both { rows } and plain Row[] executor results", async () => {
    const pgStyle: PostgresQueryExecutor = {
      async query<Row extends Record<string, unknown>>() {
        return { rows: [{ id: 1 } as unknown as Row] };
      },
    };
    const arrayStyle: PostgresQueryExecutor = {
      async query<Row extends Record<string, unknown>>() {
        return [{ id: 2 } as unknown as Row];
      },
    };

    expect(await runPgQuery(pgStyle, "SELECT 1")).toEqual([{ id: 1 }]);
    expect(await runPgQuery(arrayStyle, "SELECT 2")).toEqual([{ id: 2 }]);
  });

  test("batches rows, sets deterministic idempotencyKey, and marks published_at after ingest", async () => {
    const db = new MockPostgresOutboxDb();
    const target = new MockCdcTarget();
    const batches: Array<{ processed: number; lastSeq: number | null }> = [];

    for (let i = 1; i <= 5; i++) {
      db.insertOutboxRow({
        table: "tasks",
        op: i === 5 ? "delete" : i % 2 === 0 ? "update" : "insert",
        rowId: `t_${i}`,
        before: i === 1 || i === 3 ? null : { _id: `t_${i}`, done: false },
        after: i === 5 ? null : { _id: `t_${i}`, done: i % 2 === 0 },
        stringifyJson: i === 2, // also verify JSON string parsing
      });
    }

    const relay = createPostgresOutboxRelay({
      db,
      target,
      batchSize: 2,
      onBatch: (stats) => batches.push({ processed: stats.processed, lastSeq: stats.lastSeq }),
    });

    const r1 = await relay.flushOnce();
    expect(r1).toEqual({
      processed: 2,
      lastSeq: 2,
      deduplicated: false,
      idempotencyKey: "pg_outbox:1-2",
    });
    expect(db.rows[0]!.published_at).not.toBeNull();
    expect(db.rows[1]!.published_at).not.toBeNull();
    expect(db.rows[2]!.published_at).toBeNull();

    const r2 = await relay.flushOnce();
    expect(r2.processed).toBe(2);
    expect(r2.lastSeq).toBe(4);
    expect(r2.idempotencyKey).toBe("pg_outbox:3-4");

    const r3 = await relay.flushOnce();
    expect(r3.processed).toBe(1);
    expect(r3.lastSeq).toBe(5);
    expect(r3.idempotencyKey).toBe("pg_outbox:5-5");

    const r4 = await relay.flushOnce();
    expect(r4.processed).toBe(0);
    expect(r4.lastSeq).toBe(5);

    expect(target.calls).toHaveLength(3);
    expect(target.calls[0]!.source).toBe("postgres_outbox");
    expect(target.calls[0]!.cursor).toBe("2");
    expect(target.calls[0]!.changes[0]!.commitSeq).toBe(1);
    expect(target.calls[0]!.changes[1]!.after).toEqual({ _id: "t_2", done: true });
    expect(batches).toEqual([
      { processed: 2, lastSeq: 2 },
      { processed: 2, lastSeq: 4 },
      { processed: 1, lastSeq: 5 },
    ]);
    expect(relay.stats.batchesProcessed).toBe(3);
    expect(relay.stats.rowsProcessed).toBe(5);
    expect(relay.stats.lastSeq).toBe(5);
  });

  test("works identically with plain Row[] executors (postgres.js / Bun.sql)", async () => {
    const db = new MockPostgresOutboxDb({ returnPlainArray: true });
    const target = new MockCdcTarget();

    db.insertOutboxRow({
      table: "users",
      op: "insert",
      rowId: "u_1",
      after: { _id: "u_1", email: "ada@example.com" },
    });

    const relay = createPostgresOutboxRelay({ db, target });
    const res = await relay.flushOnce();
    expect(res.processed).toBe(1);
    expect(res.lastSeq).toBe(1);
    expect(target.calls[0]!.changes[0]!.id).toBe("u_1");
    expect(db.rows[0]!.published_at).not.toBeNull();
  });

  test("does NOT mark rows published on transient ingest failure and retries without data loss", async () => {
    const db = new MockPostgresOutboxDb();
    const target = new MockCdcTarget();

    db.insertOutboxRow({
      table: "tasks",
      op: "insert",
      rowId: "t_1",
      after: { _id: "t_1", title: "Retry me" },
    });

    target.failNextErrors.push(new Error("edge unavailable"));
    const relay = createPostgresOutboxRelay({ db, target });

    await expect(relay.flushOnce()).rejects.toThrow("edge unavailable");
    expect(db.rows[0]!.published_at).toBeNull();
    expect(target.calls).toHaveLength(0);

    // Retry succeeds and delivers the exact row
    const retryRes = await relay.flushOnce();
    expect(retryRes.processed).toBe(1);
    expect(retryRes.idempotencyKey).toBe("pg_outbox:1-1");
    expect(db.rows[0]!.published_at).not.toBeNull();
    expect(target.calls).toHaveLength(1);
  });

  test("useTransaction mode wraps with BEGIN/FOR UPDATE SKIP LOCKED/COMMIT and rolls back on failure", async () => {
    const db = new MockPostgresOutboxDb();
    const target = new MockCdcTarget();

    db.insertOutboxRow({
      table: "tasks",
      op: "insert",
      rowId: "tx_1",
      after: { _id: "tx_1" },
    });

    target.failNextErrors.push(new Error("boom"));
    const relay = createPostgresOutboxRelay({
      db,
      target,
      useTransaction: true,
      prunePublishedAfterMs: 60_000,
    });

    await expect(relay.flushOnce()).rejects.toThrow("boom");
    expect(db.sqlLog.some((s) => s === "BEGIN")).toBe(true);
    expect(db.sqlLog.some((s) => s.includes("FOR UPDATE SKIP LOCKED"))).toBe(true);
    expect(db.sqlLog.some((s) => s === "ROLLBACK")).toBe(true);
    expect(db.rows[0]!.published_at).toBeNull();

    db.sqlLog.length = 0;
    const ok = await relay.flushOnce();
    expect(ok.processed).toBe(1);
    expect(db.sqlLog.some((s) => s === "COMMIT")).toBe(true);
    expect(db.sqlLog.some((s) => s.startsWith("DELETE FROM"))).toBe(true);
    expect(db.rows[0]!.published_at).not.toBeNull();
  });

  test("notify() wakes relay immediately without overlapping concurrent flushes", async () => {
    const db = new MockPostgresOutboxDb();
    const target = new MockCdcTarget();
    target.delayMs = 20;

    db.insertOutboxRow({
      table: "tasks",
      op: "insert",
      rowId: "n_1",
      after: { _id: "n_1" },
    });

    const relay = createPostgresOutboxRelay({ db, target, batchSize: 10 });

    // Trigger first notify
    relay.notify();
    await new Promise((r) => setTimeout(r, 5));

    // Insert a second row while first flush is still in flight and call notify() repeatedly
    db.insertOutboxRow({
      table: "tasks",
      op: "insert",
      rowId: "n_2",
      after: { _id: "n_2" },
    });
    relay.notify();
    relay.notify();

    await new Promise((r) => setTimeout(r, 80));

    expect(target.maxConcurrent).toBe(1);
    expect(target.calls).toHaveLength(2);
    expect(target.calls[0]!.changes.map((c) => c.id)).toEqual(["n_1"]);
    expect(target.calls[1]!.changes.map((c) => c.id)).toEqual(["n_2"]);
  });

  test("start() polls automatically and stop() halts cleanly", async () => {
    const db = new MockPostgresOutboxDb();
    const target = new MockCdcTarget();
    const relay = createPostgresOutboxRelay({ db, target, pollIntervalMs: 15 });

    relay.start();
    expect(relay.isRunning).toBe(true);

    db.insertOutboxRow({
      table: "tasks",
      op: "insert",
      rowId: "p_1",
      after: { _id: "p_1" },
    });

    await new Promise((r) => setTimeout(r, 60));
    relay.stop();
    expect(relay.isRunning).toBe(false);

    expect(target.calls).toHaveLength(1);
    expect(target.calls[0]!.changes[0]!.id).toBe("p_1");
  });
});

// ---------------------------------------------------------------------------
// 3. LSN formatting & parsing
// ---------------------------------------------------------------------------

describe("postgres: LSN helpers", () => {
  test("formatLsn and parseLsn round-trip across boundary values", () => {
    const cases: Array<[bigint, string]> = [
      [0n, "0/0"],
      [0x16b3748n, "0/16B3748"],
      [0x1_0000_0001n, "1/1"],
      [0xdeadbeef_cafebaben, "DEADBEEF/CAFEBABE"],
      [0xffffffff_ffffffffn, "FFFFFFFF/FFFFFFFF"],
    ];

    for (const [lsn, formatted] of cases) {
      expect(formatLsn(lsn)).toBe(formatted);
      expect(parseLsn(formatted)).toBe(lsn);
      expect(parseLsn(formatted.toLowerCase())).toBe(lsn);
    }
  });

  test("formatLsn and parseLsn reject invalid values", () => {
    expect(() => formatLsn(-1n)).toThrow(AndromedusError);
    expect(() => formatLsn(1n << 64n)).toThrow(AndromedusError);
    expect(() => parseLsn("")).toThrow(AndromedusError);
    expect(() => parseLsn("0/ZZZZ")).toThrow(AndromedusError);
    expect(() => parseLsn("123456789/0")).toThrow(AndromedusError);
    expect(() => parseLsn("not-an-lsn")).toThrow(AndromedusError);
  });
});

// ---------------------------------------------------------------------------
// 4. Pure TypeScript `pgoutput` v1 Binary Decoder + PostgresWalCdcProcessor
// ---------------------------------------------------------------------------

describe("postgres: pgoutput binary decoder & PostgresWalCdcProcessor", () => {
  const relId = 16384;
  const tasksRelationPacket = encodeRelationPacket({
    relId,
    namespace: "public",
    name: "tasks",
    replicaIdentity: "f",
    columns: [
      { flags: 1, name: "_id", typeOid: 25 }, // text (key)
      { flags: 0, name: "title", typeOid: 25 }, // text
      { flags: 0, name: "done", typeOid: 16 }, // bool
      { flags: 0, name: "priority", typeOid: 23 }, // int4
      { flags: 0, name: "count64", typeOid: 20 }, // int8
      { flags: 0, name: "score", typeOid: 701 }, // float8
      { flags: 0, name: "meta", typeOid: 3802 }, // jsonb
      { flags: 0, name: "notes", typeOid: 25 }, // nullable / toasted text
    ],
  });

  test("decodes Relation, Begin, Insert, Update (with O/N + typed columns + unchanged TOAST), Delete, Truncate, Commit", () => {
    const relations = new Map<number, PgOutputRelation>();

    // Test sliced Uint8Array with non-zero byteOffset to confirm DataView offset handling
    const padded = new Uint8Array(tasksRelationPacket.byteLength + 7);
    padded.set(tasksRelationPacket, 5);
    const slicedRel = padded.subarray(5, 5 + tasksRelationPacket.byteLength);

    const relMsg = decodePgOutputMessage(slicedRel, relations);
    expect(relMsg.type).toBe("relation");
    if (relMsg.type === "relation") {
      expect(relMsg.relation.relId).toBe(relId);
      expect(relMsg.relation.namespace).toBe("public");
      expect(relMsg.relation.name).toBe("tasks");
      expect(relMsg.relation.columns).toHaveLength(8);
    }

    const beginMsg = decodePgOutputMessage(
      encodeBeginPacket(0x16b3748n, 820_000_000_000_000n, 42),
      relations,
    );
    expect(beginMsg).toEqual({
      type: "begin",
      finalLsn: 0x16b3748n,
      commitTimeMicros: 820_000_000_000_000n,
      xid: 42,
    });

    const insertPacket = new PgPacketBuilder()
      .char("I")
      .u32(relId)
      .char("N")
      .tuple([
        { kind: "t", value: "task_1" },
        { kind: "t", value: "Ship Postgres Mode" },
        { kind: "t", value: "f" },
        { kind: "t", value: "3" },
        { kind: "t", value: "9007199254740991" },
        { kind: "t", value: "99.5" },
        { kind: "t", value: '{"tags":["cdc","wal"]}' },
        { kind: "n" },
      ])
      .build();

    const insertMsg = decodePgOutputMessage(insertPacket, relations);
    expect(insertMsg.type).toBe("insert");
    if (insertMsg.type === "insert") {
      expect(insertMsg.row).toEqual({
        _id: "task_1",
        title: "Ship Postgres Mode",
        done: false,
        priority: 3,
        count64: 9007199254740991,
        score: 99.5,
        meta: { tags: ["cdc", "wal"] },
        notes: null,
      });
    }

    // Update with 'O' full old tuple and 'N' new tuple with 'u' unchanged TOAST
    const updatePacket = new PgPacketBuilder()
      .char("U")
      .u32(relId)
      .char("O")
      .tuple([
        { kind: "t", value: "task_1" },
        { kind: "t", value: "Ship Postgres Mode" },
        { kind: "t", value: "f" },
        { kind: "t", value: "3" },
        { kind: "t", value: "10" },
        { kind: "t", value: "1.25" },
        { kind: "t", value: '{"v":1}' },
        { kind: "t", value: "large toasted body" },
      ])
      .char("N")
      .tuple([
        { kind: "t", value: "task_1" },
        { kind: "t", value: "Ship Postgres Mode v2" },
        { kind: "t", value: "t" },
        { kind: "t", value: "1" },
        { kind: "t", value: "11" },
        { kind: "t", value: "2.5" },
        { kind: "t", value: '{"v":2}' },
        { kind: "u" }, // unchanged toast should inherit "large toasted body"
      ])
      .build();

    const updateMsg = decodePgOutputMessage(updatePacket, relations);
    expect(updateMsg.type).toBe("update");
    if (updateMsg.type === "update") {
      expect(updateMsg.oldTupleKind).toBe("O");
      expect(updateMsg.oldRow?.done).toBe(false);
      expect(updateMsg.newRow.done).toBe(true);
      expect(updateMsg.newRow.notes).toBe("large toasted body");
      expect(updateMsg.newRow.meta).toEqual({ v: 2 });
    }

    const deletePacket = new PgPacketBuilder()
      .char("D")
      .u32(relId)
      .char("O")
      .tuple([
        { kind: "t", value: "task_1" },
        { kind: "t", value: "Ship Postgres Mode v2" },
        { kind: "t", value: "t" },
        { kind: "t", value: "1" },
        { kind: "t", value: "11" },
        { kind: "t", value: "2.5" },
        { kind: "t", value: '{"v":2}' },
        { kind: "n" },
      ])
      .build();

    const deleteMsg = decodePgOutputMessage(deletePacket, relations);
    expect(deleteMsg.type).toBe("delete");
    if (deleteMsg.type === "delete") {
      expect(deleteMsg.oldTupleKind).toBe("O");
      expect(deleteMsg.oldRow._id).toBe("task_1");
    }

    const truncatePacket = new PgPacketBuilder()
      .char("T")
      .u32(1)
      .u8(3) // CASCADE | RESTART IDENTITY
      .u32(relId)
      .build();
    const truncateMsg = decodePgOutputMessage(truncatePacket, relations);
    expect(truncateMsg.type).toBe("truncate");
    if (truncateMsg.type === "truncate") {
      expect(truncateMsg.cascade).toBe(true);
      expect(truncateMsg.restartIdentity).toBe(true);
      expect(truncateMsg.relIds).toEqual([relId]);
      expect(truncateMsg.relations[0]?.name).toBe("tasks");
    }

    const commitMsg = decodePgOutputMessage(
      encodeCommitPacket(0x16b3748n, 0x16b3790n, 820_000_000_000_000n),
      relations,
    );
    expect(commitMsg).toEqual({
      type: "commit",
      flags: 0,
      commitLsn: 0x16b3748n,
      endLsn: 0x16b3790n,
      commitTimeMicros: 820_000_000_000_000n,
    });
  });

  test("rejects malformed or unknown-relation pgoutput packets", () => {
    const emptyMap = new Map<number, PgOutputRelation>();
    expect(() => decodePgOutputMessage(new Uint8Array(), emptyMap)).toThrow(AndromedusError);
    expect(() => decodePgOutputMessage(new Uint8Array([0x42, 0x00]), emptyMap)).toThrow(
      AndromedusError,
    );
    expect(() =>
      decodePgOutputMessage(
        new PgPacketBuilder().char("I").u32(999).char("N").u16(0).build(),
        emptyMap,
      ),
    ).toThrow(AndromedusError);
    expect(() => decodePgOutputMessage(new Uint8Array([0x5a]), emptyMap)).toThrow(AndromedusError);
  });

  test("PostgresWalCdcProcessor emits ZERO changes before Commit and flushes atomically on Commit", async () => {
    const target = new MockCdcTarget();
    const processor = createPostgresWalCdcProcessor({ target });

    // Postgres timestamp: 2026-01-01T00:00:00.000Z in micros since 2000-01-01T00:00:00Z
    const unix2026Ms = Date.UTC(2026, 0, 1, 0, 0, 0);
    const pgMicros = BigInt(unix2026Ms - Date.UTC(2000, 0, 1, 0, 0, 0)) * 1000n;
    const endLsn = 0x0_016b3748n;

    await processor.processPgOutput(tasksRelationPacket);
    await processor.processPgOutput(encodeBeginPacket(endLsn, pgMicros, 1001));

    const insertPacket = new PgPacketBuilder()
      .char("I")
      .u32(relId)
      .char("N")
      .tuple([
        { kind: "t", value: "t1" },
        { kind: "t", value: "Alpha" },
        { kind: "t", value: "f" },
        { kind: "t", value: "1" },
        { kind: "t", value: "100" },
        { kind: "t", value: "0.5" },
        { kind: "t", value: '{"k":"v"}' },
        { kind: "n" },
      ])
      .build();

    const updatePacket = new PgPacketBuilder()
      .char("U")
      .u32(relId)
      .char("O")
      .tuple([
        { kind: "t", value: "t1" },
        { kind: "t", value: "Alpha" },
        { kind: "t", value: "f" },
        { kind: "t", value: "1" },
        { kind: "t", value: "100" },
        { kind: "t", value: "0.5" },
        { kind: "t", value: '{"k":"v"}' },
        { kind: "n" },
      ])
      .char("N")
      .tuple([
        { kind: "t", value: "t1" },
        { kind: "t", value: "Alpha Done" },
        { kind: "t", value: "t" },
        { kind: "t", value: "2" },
        { kind: "t", value: "101" },
        { kind: "t", value: "1.0" },
        { kind: "t", value: '{"k":"v2"}' },
        { kind: "t", value: "ok" },
      ])
      .build();

    const deletePacket = new PgPacketBuilder()
      .char("D")
      .u32(relId)
      .char("O")
      .tuple([
        { kind: "t", value: "t0" },
        { kind: "t", value: "Old" },
        { kind: "t", value: "t" },
        { kind: "t", value: "0" },
        { kind: "t", value: "0" },
        { kind: "t", value: "0" },
        { kind: "n" },
        { kind: "n" },
      ])
      .build();

    const rInsert = await processor.processPgOutput(insertPacket);
    const rUpdate = await processor.processPgOutput(updatePacket);
    const rDelete = await processor.processPgOutput(deletePacket);

    // Strictly ZERO emissions before Commit!
    expect(rInsert.committed).toBe(false);
    expect(rUpdate.committed).toBe(false);
    expect(rDelete.committed).toBe(false);
    expect(target.calls).toHaveLength(0);
    expect(processor.confirmedLsn).toBeNull();
    expect(processor.stats.inTransaction).toBe(true);
    expect(processor.stats.bufferedChanges).toBe(3);

    // Commit flushes the entire transaction atomically
    const rCommit = await processor.processPgOutput(encodeCommitPacket(endLsn, endLsn, pgMicros));
    expect(rCommit).toEqual({
      committed: true,
      flushed: true,
      changesCount: 3,
      lsn: "0/16B3748",
      idempotencyKey: "pg_wal:0/16B3748",
      deduplicated: false,
    });

    expect(target.calls).toHaveLength(1);
    const batch = target.calls[0]!;
    expect(batch.source).toBe("postgres_wal");
    expect(batch.cursor).toBe("0/16B3748");
    expect(batch.idempotencyKey).toBe("pg_wal:0/16B3748");
    expect(batch.changes).toHaveLength(3);

    expect(batch.changes[0]).toEqual({
      table: "tasks",
      op: "insert",
      id: "t1",
      before: null,
      after: {
        _id: "t1",
        title: "Alpha",
        done: false,
        priority: 1,
        count64: 100,
        score: 0.5,
        meta: { k: "v" },
        notes: null,
      },
      ts: unix2026Ms,
    });

    expect(batch.changes[1]!.op).toBe("update");
    expect(batch.changes[1]!.before?.done).toBe(false);
    expect(batch.changes[1]!.after?.done).toBe(true);
    expect(batch.changes[1]!.after?.meta).toEqual({ k: "v2" });

    expect(batch.changes[2]!.op).toBe("delete");
    expect(batch.changes[2]!.id).toBe("t0");
    expect(batch.changes[2]!.before?.title).toBe("Old");
    expect(batch.changes[2]!.after).toBeNull();

    expect(processor.confirmedLsn).toBe(endLsn);
    expect(processor.stats).toEqual({
      transactionsProcessed: 1,
      changesProcessed: 3,
      lastLsn: "0/16B3748",
      confirmedLsn: endLsn,
      bufferedChanges: 0,
      inTransaction: false,
    });
  });

  test("does not advance confirmedLsn when ingest fails on Commit", async () => {
    const target = new MockCdcTarget();
    target.failNextErrors.push(new Error("ingest down"));
    const processor = createPostgresWalCdcProcessor({ target });

    await processor.processPgOutput(tasksRelationPacket);
    await processor.processPgOutput(encodeBeginPacket(0x100n, 1000n, 1));
    await processor.processPgOutput(
      new PgPacketBuilder()
        .char("I")
        .u32(relId)
        .char("N")
        .tuple([
          { kind: "t", value: "t1" },
          { kind: "t", value: "x" },
          { kind: "t", value: "t" },
          { kind: "t", value: "1" },
          { kind: "t", value: "1" },
          { kind: "t", value: "1" },
          { kind: "n" },
          { kind: "n" },
        ])
        .build(),
    );

    await expect(
      processor.processPgOutput(encodeCommitPacket(0x100n, 0x120n, 1000n)),
    ).rejects.toThrow("ingest down");
    expect(processor.confirmedLsn).toBeNull();
    expect(processor.stats.transactionsProcessed).toBe(0);
  });
});

// ---------------------------------------------------------------------------
// 5. `wal2json` v1 & v2 Decoding + Processor
// ---------------------------------------------------------------------------

describe("postgres: wal2json v1 & v2 decoder", () => {
  test("decodes wal2json v1 payloads (insert, update, delete) from JSON string and object", () => {
    const v1Payload = {
      timestamp: "2026-02-01T12:00:00.000Z",
      change: [
        {
          kind: "insert",
          schema: "public",
          table: "tasks",
          columnnames: ["_id", "title", "done"],
          columntypes: ["text", "text", "boolean"],
          columnvalues: ["t1", "Hello", false],
        },
        {
          kind: "update",
          schema: "public",
          table: "tasks",
          columnnames: ["_id", "title", "done"],
          columntypes: ["text", "text", "boolean"],
          columnvalues: ["t1", "Hello!", true],
          oldkeys: {
            keynames: ["_id", "title", "done"],
            keytypes: ["text", "text", "boolean"],
            keyvalues: ["t1", "Hello", false],
          },
        },
        {
          kind: "delete",
          schema: "public",
          table: "tasks",
          oldkeys: {
            keynames: ["_id", "title"],
            keytypes: ["text", "text"],
            keyvalues: ["t1", "Hello!"],
          },
        },
      ],
    };

    const changes = decodeWal2JsonMessage(JSON.stringify(v1Payload));
    expect(changes).toHaveLength(3);
    expect(changes[0]).toEqual({
      table: "tasks",
      op: "insert",
      id: "t1",
      before: null,
      after: { _id: "t1", title: "Hello", done: false },
      ts: Date.UTC(2026, 1, 1, 12, 0, 0),
    });
    expect(changes[1]!.op).toBe("update");
    expect(changes[1]!.before).toEqual({ _id: "t1", title: "Hello", done: false });
    expect(changes[1]!.after).toEqual({ _id: "t1", title: "Hello!", done: true });
    expect(changes[2]!.op).toBe("delete");
    expect(changes[2]!.before).toEqual({ _id: "t1", title: "Hello!" });
    expect(changes[2]!.after).toBeNull();
  });

  test("decodes wal2json v2 messages with custom idColumn and ignores B/C/T control actions", () => {
    const insert = decodeWal2JsonMessage(
      {
        action: "I",
        schema: "public",
        table: "orders",
        columns: [
          { name: "order_uuid", type: "uuid", value: "ord-99" },
          { name: "total", type: "numeric", value: 42.5 },
        ],
      },
      "order_uuid",
    );
    expect(insert).toHaveLength(1);
    expect(insert[0]!.id).toBe("ord-99");
    expect(insert[0]!.after).toEqual({ order_uuid: "ord-99", total: 42.5 });

    const update = decodeWal2JsonMessage(
      {
        action: "U",
        schema: "public",
        table: "orders",
        columns: [
          { name: "order_uuid", type: "uuid", value: "ord-99" },
          { name: "total", type: "numeric", value: 50 },
        ],
        identity: [
          { name: "order_uuid", type: "uuid", value: "ord-99" },
          { name: "total", type: "numeric", value: 42.5 },
        ],
      },
      "order_uuid",
    );
    expect(update[0]!.op).toBe("update");
    expect(update[0]!.before).toEqual({ order_uuid: "ord-99", total: 42.5 });
    expect(update[0]!.after).toEqual({ order_uuid: "ord-99", total: 50 });

    const del = decodeWal2JsonMessage({
      action: "D",
      schema: "public",
      table: "orders",
      identity: [{ name: "id", type: "text", value: "ord-1" }],
    });
    expect(del[0]!.op).toBe("delete");
    expect(del[0]!.id).toBe("ord-1");
    expect(del[0]!.after).toBeNull();

    expect(decodeWal2JsonMessage({ action: "B" })).toEqual([]);
    expect(decodeWal2JsonMessage({ action: "C" })).toEqual([]);
    expect(() => decodeWal2JsonMessage("{not json")).toThrow(AndromedusError);
  });

  test("PostgresWalCdcProcessor buffers wal2json v2 B..C transactions and flushes v1 transactions", async () => {
    const target = new MockCdcTarget();
    const processor = createPostgresWalCdcProcessor({
      target,
      tables: ["tasks"],
    });

    // v2 framed transaction
    await processor.processWal2Json({ action: "B" });
    await processor.processWal2Json({
      action: "I",
      schema: "public",
      table: "tasks",
      columns: [
        { name: "_id", type: "text", value: "w1" },
        { name: "title", type: "text", value: "From WAL" },
      ],
    });
    // Filtered-out table should be ignored
    await processor.processWal2Json({
      action: "I",
      schema: "public",
      table: "audit_logs",
      columns: [{ name: "id", type: "text", value: "a1" }],
    });

    expect(target.calls).toHaveLength(0);

    const v2Commit = await processor.processWal2Json({ action: "C" }, "0/2000");
    expect(v2Commit).toEqual({
      committed: true,
      flushed: true,
      changesCount: 1,
      lsn: "0/2000",
      idempotencyKey: "pg_wal:0/2000",
      deduplicated: false,
    });
    expect(target.calls).toHaveLength(1);
    expect(target.calls[0]!.changes[0]!.id).toBe("w1");

    // v1 transaction with embedded nextlsn
    const v1Commit = await processor.processWal2Json({
      nextlsn: "0/2100",
      change: [
        {
          kind: "delete",
          schema: "public",
          table: "tasks",
          oldkeys: {
            keynames: ["_id"],
            keytypes: ["text"],
            keyvalues: ["w1"],
          },
        },
      ],
    });
    expect(v1Commit.flushed).toBe(true);
    expect(v1Commit.lsn).toBe("0/2100");
    expect(processor.confirmedLsn).toBe(0x2100n);
    expect(processor.stats.transactionsProcessed).toBe(2);
    expect(processor.stats.changesProcessed).toBe(2);
  });
});
