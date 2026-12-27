// Zero-dependency Postgres Mode (Transactional Outbox + Logical Replication WAL CDC)
// for streaming atomic row changes from any Postgres database into Andromedus.

import {
  compileSchemaSql,
  isSchemaDefinition,
  validateTableName,
  type SchemaDefinition,
  type SchemaSnapshot,
} from "./schema.js";
import { hashString64Hex } from "./reactivity.js";
import { ROW_CHANGE_EVENT, type RowChangeEvent } from "./row-change.js";
import { AndromedusError } from "./types.js";

// ---------------------------------------------------------------------------
// Core structural interfaces (zero driver lock-in)
// ---------------------------------------------------------------------------

/**
 * Minimal Postgres query executor accepted by Andromedus.
 * Compatible with `pg` (`Pool`/`Client`), `@neondatabase/serverless`,
 * `postgres` (`postgres.js`), `Bun.sql`, Drizzle raw clients, and Hyperdrive wrappers.
 */
export interface PostgresQueryExecutor {
  query<Row extends Record<string, unknown> = Record<string, unknown>>(
    sql: string,
    params?: readonly unknown[],
  ): Promise<{ rows: Row[] } | Row[]>;
}

/**
 * Normalize query results from drivers returning either `{ rows: Row[] }` (e.g. `pg`)
 * or plain `Row[]` (e.g. `postgres.js`, `Bun.sql`).
 */
export async function runPgQuery<Row extends Record<string, unknown> = Record<string, unknown>>(
  db: PostgresQueryExecutor,
  sql: string,
  params?: readonly unknown[],
): Promise<Row[]> {
  const result = await db.query<Row>(sql, params);
  if (Array.isArray(result)) {
    return result;
  }
  if (result && typeof result === "object" && Array.isArray(result.rows)) {
    return result.rows;
  }
  return [];
}

export type CdcRowChangeOp = "insert" | "update" | "delete";

/**
 * Structurally identical to `RowChange` from `./reactivity.js`.
 */
export interface CdcRowChange {
  table: string;
  op: CdcRowChangeOp;
  id: string;
  before: Record<string, unknown> | null;
  after: Record<string, unknown> | null;
  commitSeq?: number;
  ts: number;
}

export interface CdcIngestInput {
  changes: readonly CdcRowChange[];
  source?: string;
  cursor?: string;
  idempotencyKey?: string;
}

export interface CdcIngestResult {
  accepted: number;
  deduplicated?: boolean;
  commitSeq?: number;
  matchedSubscriptions?: number;
  deltaCount?: number;
  invalidationCount?: number;
}

export interface CdcIngestTarget {
  ingest(input: CdcIngestInput): Promise<CdcIngestResult>;
}

export type PostgresTablesInput =
  | readonly string[]
  | SchemaDefinition<any>
  | SchemaSnapshot;

// ---------------------------------------------------------------------------
// Identifier & SQL helpers
// ---------------------------------------------------------------------------

const PG_IDENT_RE = /^[a-zA-Z_][a-zA-Z0-9_]{0,62}$/;
const PG_MAX_IDENT_LEN = 63;

function validatePgIdentifier(value: string, label: string): string {
  if (typeof value !== "string" || !PG_IDENT_RE.test(value)) {
    throw new AndromedusError(
      "invalid",
      `Invalid Postgres ${label} "${String(value)}": must match /^[a-zA-Z_][a-zA-Z0-9_]{0,62}$/.`,
    );
  }
  return value;
}

function quotePgIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

function quotePgLiteral(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function qualifyPgName(schema: string, name: string): string {
  return `${quotePgIdent(schema)}.${quotePgIdent(name)}`;
}

function buildSafePgIdent(name: string): string {
  return name.length <= PG_MAX_IDENT_LEN ? name : name.slice(0, PG_MAX_IDENT_LEN);
}

function isSchemaSnapshot(value: unknown): value is SchemaSnapshot {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    (value as Record<string, unknown>).version === 1 &&
    typeof (value as Record<string, unknown>).tables === "object" &&
    (value as Record<string, unknown>).tables !== null &&
    !Array.isArray((value as Record<string, unknown>).tables)
  );
}

function extractTableNames(tablesOrSchema: PostgresTablesInput): string[] {
  let rawNames: string[];
  if (Array.isArray(tablesOrSchema)) {
    rawNames = [...tablesOrSchema];
  } else if (isSchemaDefinition(tablesOrSchema)) {
    rawNames = Object.keys(tablesOrSchema.tables).sort();
  } else if (isSchemaSnapshot(tablesOrSchema)) {
    rawNames = Object.keys(tablesOrSchema.tables).sort();
  } else {
    throw new AndromedusError(
      "invalid",
      "Expected an array of table names, a SchemaDefinition, or a SchemaSnapshot.",
    );
  }

  const seen = new Set<string>();
  const validated: string[] = [];
  for (const name of rawNames) {
    validateTableName(name);
    if (!seen.has(name)) {
      seen.add(name);
      validated.push(name);
    }
  }
  return validated;
}

function extractRowId(
  after: Record<string, unknown> | null,
  before: Record<string, unknown> | null,
  idColumn?: string,
  fallbackKeyCols?: readonly string[],
): string {
  const candidates: string[] = [];
  if (idColumn) candidates.push(idColumn);
  if (idColumn !== "_id") candidates.push("_id");
  if (idColumn !== "id") candidates.push("id");
  if (fallbackKeyCols) {
    for (const col of fallbackKeyCols) {
      if (!candidates.includes(col)) candidates.push(col);
    }
  }

  for (const key of candidates) {
    const val = after?.[key];
    if (val !== undefined && val !== null) {
      return String(val);
    }
  }
  for (const key of candidates) {
    const val = before?.[key];
    if (val !== undefined && val !== null) {
      return String(val);
    }
  }
  return "";
}

function parseTimestampMs(value: unknown, fallback: number = Date.now()): number {
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }
  if (value instanceof Date) {
    const ms = value.getTime();
    return Number.isFinite(ms) ? ms : fallback;
  }
  if (typeof value === "string" && value.length > 0) {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }
  return fallback;
}

// ---------------------------------------------------------------------------
// Postgres Transactional Outbox SQL Generators
// ---------------------------------------------------------------------------

export interface PostgresOutboxSqlOptions {
  /** Postgres schema name (default `"public"`). */
  schema?: string;
  /** Outbox table name (default `"_andromedus_outbox"`). */
  outboxTable?: string;
  /** `pg_notify` channel name (default `"andromedus_changes"`). */
  notifyChannel?: string;
  /** Optional primary ID column checked before `_id` and `id`. */
  idColumn?: string;
  /** Trigger function name (default `"andromedus_capture_change"`). */
  functionName?: string;
}

export interface PostgresTriggerSqlOptions {
  /** Postgres schema name (default `"public"`). */
  schema?: string;
  /** Prefix for generated trigger names (default `"andromedus_outbox"`). */
  triggerPrefix?: string;
  /** Trigger function name (default `"andromedus_capture_change"`). */
  functionName?: string;
}

export interface PostgresFullSetupSqlOptions
  extends PostgresOutboxSqlOptions,
    PostgresTriggerSqlOptions {
  /** Whether to include table/index DDL when given a `SchemaDefinition` or `SchemaSnapshot` (default `true`). */
  includeSchemaDdl?: boolean;
}

/**
 * Generates idempotent Postgres SQL statements that create:
 * 1. The transactional outbox table (default `public."_andromedus_outbox"`).
 * 2. A partial index on `(seq) WHERE published_at IS NULL` for O(1) unpublished polling.
 * 3. The `andromedus_capture_change()` PL/pgSQL trigger function that captures `OLD`/`NEW`
 *    JSONB atomically inside the caller's transaction and emits `pg_notify`.
 */
export function generatePostgresOutboxSql(options: PostgresOutboxSqlOptions = {}): string[] {
  const schema = validatePgIdentifier(options.schema ?? "public", "schema");
  const outboxTable = validatePgIdentifier(
    options.outboxTable ?? "_andromedus_outbox",
    "outboxTable",
  );
  const notifyChannel = validatePgIdentifier(
    options.notifyChannel ?? "andromedus_changes",
    "notifyChannel",
  );
  const functionName = validatePgIdentifier(
    options.functionName ?? "andromedus_capture_change",
    "functionName",
  );
  const idColumn =
    options.idColumn !== undefined
      ? validatePgIdentifier(options.idColumn, "idColumn")
      : undefined;

  const qualifiedOutbox = qualifyPgName(schema, outboxTable);
  const qualifiedFunction = qualifyPgName(schema, functionName);
  const indexName = buildSafePgIdent(`idx_${outboxTable}_unpublished`);
  const publishedIndexName = buildSafePgIdent(`idx_${outboxTable}_published_at`);

  const idExtractors: string[] = [];
  const pushExtractor = (source: "v_after" | "v_before", col: string) => {
    const expr = `${source}->>${quotePgLiteral(col)}`;
    if (!idExtractors.includes(expr)) {
      idExtractors.push(expr);
    }
  };
  if (idColumn) pushExtractor("v_after", idColumn);
  pushExtractor("v_after", "_id");
  pushExtractor("v_after", "id");
  if (idColumn) pushExtractor("v_before", idColumn);
  pushExtractor("v_before", "_id");
  pushExtractor("v_before", "id");

  const createOutboxTableSql = [
    `CREATE TABLE IF NOT EXISTS ${qualifiedOutbox} (`,
    `  "seq" BIGSERIAL PRIMARY KEY,`,
    `  "table_name" TEXT NOT NULL,`,
    `  "op" TEXT NOT NULL CHECK ("op" IN ('insert', 'update', 'delete')),`,
    `  "row_id" TEXT NOT NULL,`,
    `  "before_json" JSONB,`,
    `  "after_json" JSONB,`,
    `  "created_at" TIMESTAMPTZ NOT NULL DEFAULT NOW(),`,
    `  "published_at" TIMESTAMPTZ`,
    `)`,
  ].join("\n");

  const createPartialIndexSql = `CREATE INDEX IF NOT EXISTS ${quotePgIdent(indexName)} ON ${qualifiedOutbox} ("seq") WHERE "published_at" IS NULL`;
  const createPublishedIndexSql = `CREATE INDEX IF NOT EXISTS ${quotePgIdent(publishedIndexName)} ON ${qualifiedOutbox} ("published_at") WHERE "published_at" IS NOT NULL`;

  const createTriggerFnSql = [
    `CREATE OR REPLACE FUNCTION ${qualifiedFunction}()`,
    `RETURNS TRIGGER`,
    `LANGUAGE plpgsql`,
    `AS $$`,
    `DECLARE`,
    `  v_op TEXT;`,
    `  v_before JSONB := NULL;`,
    `  v_after JSONB := NULL;`,
    `  v_row_id TEXT;`,
    `BEGIN`,
    `  IF TG_OP = 'INSERT' THEN`,
    `    v_op := 'insert';`,
    `    v_after := to_jsonb(NEW);`,
    `  ELSIF TG_OP = 'UPDATE' THEN`,
    `    v_op := 'update';`,
    `    v_before := to_jsonb(OLD);`,
    `    v_after := to_jsonb(NEW);`,
    `  ELSIF TG_OP = 'DELETE' THEN`,
    `    v_op := 'delete';`,
    `    v_before := to_jsonb(OLD);`,
    `  ELSE`,
    `    RETURN NULL;`,
    `  END IF;`,
    ``,
    `  v_row_id := COALESCE(${idExtractors.join(", ")}, '');`,
    ``,
    `  INSERT INTO ${qualifiedOutbox} ("table_name", "op", "row_id", "before_json", "after_json")`,
    `  VALUES (TG_TABLE_NAME, v_op, v_row_id, v_before, v_after);`,
    ``,
    `  PERFORM pg_notify(${quotePgLiteral(notifyChannel)}, TG_TABLE_NAME || ':' || TG_OP);`,
    ``,
    `  IF TG_OP = 'DELETE' THEN`,
    `    RETURN OLD;`,
    `  END IF;`,
    `  RETURN NEW;`,
    `END;`,
    `$$`,
  ].join("\n");

  return [createOutboxTableSql, createPartialIndexSql, createTriggerFnSql, createPublishedIndexSql];
}

/**
 * Generates idempotent `DROP TRIGGER IF EXISTS` + `CREATE TRIGGER` SQL statements
 * attaching the outbox capture trigger to every specified table.
 */
export function attachPostgresOutboxTriggersSql(
  tablesOrSchema: PostgresTablesInput,
  options: PostgresTriggerSqlOptions = {},
): string[] {
  const schema = validatePgIdentifier(options.schema ?? "public", "schema");
  const triggerPrefix = validatePgIdentifier(
    options.triggerPrefix ?? "andromedus_outbox",
    "triggerPrefix",
  );
  const functionName = validatePgIdentifier(
    options.functionName ?? "andromedus_capture_change",
    "functionName",
  );

  const tables = extractTableNames(tablesOrSchema);
  const qualifiedFunction = qualifyPgName(schema, functionName);
  const statements: string[] = [];

  for (const table of tables) {
    const triggerName = buildSafePgIdent(`${triggerPrefix}_${table}`);
    const qualifiedTable = qualifyPgName(schema, table);
    statements.push(
      `DROP TRIGGER IF EXISTS ${quotePgIdent(triggerName)} ON ${qualifiedTable}`,
    );
    statements.push(
      `CREATE TRIGGER ${quotePgIdent(triggerName)} AFTER INSERT OR UPDATE OR DELETE ON ${qualifiedTable} FOR EACH ROW EXECUTE FUNCTION ${qualifiedFunction}()`,
    );
  }

  return statements;
}

/**
 * Combines schema Postgres DDL (when provided a `SchemaDefinition` or `SchemaSnapshot`),
 * transactional outbox setup SQL, and per-table triggers into a single ordered SQL script.
 */
export function generatePostgresFullSetupSql(
  tablesOrSchema: PostgresTablesInput,
  options: PostgresFullSetupSqlOptions = {},
): string[] {
  const statements: string[] = [];
  const includeSchemaDdl = options.includeSchemaDdl !== false;

  if (includeSchemaDdl) {
    if (isSchemaDefinition(tablesOrSchema)) {
      statements.push(...tablesOrSchema.toSql("postgres"));
    } else if (isSchemaSnapshot(tablesOrSchema)) {
      statements.push(...compileSchemaSql(tablesOrSchema, "postgres"));
    }
  }

  statements.push(...generatePostgresOutboxSql(options));
  statements.push(...attachPostgresOutboxTriggersSql(tablesOrSchema, options));
  return statements;
}

// ---------------------------------------------------------------------------
// Postgres Transactional Outbox Relay
// ---------------------------------------------------------------------------

export interface PostgresOutboxRow {
  seq: number | string | bigint;
  table_name: string;
  op: string;
  row_id: string;
  before_json: unknown;
  after_json: unknown;
  created_at?: string | Date | number;
  published_at?: string | Date | number | null;
}

export interface PostgresOutboxFlushResult {
  processed: number;
  lastSeq: number | null;
  deduplicated: boolean;
  idempotencyKey?: string;
}

export interface PostgresOutboxRelayStats {
  batchesProcessed: number;
  rowsProcessed: number;
  lastSeq: number | null;
  lastError: unknown;
}

export interface PostgresOutboxRelayOptions {
  db: PostgresQueryExecutor;
  target: CdcIngestTarget;
  /** Postgres schema name (default `"public"`). */
  schema?: string;
  /** Outbox table name (default `"_andromedus_outbox"`). */
  outboxTable?: string;
  /** Maximum rows delivered per batch (default `200`). */
  batchSize?: number;
  /** Polling interval in milliseconds when `start()` is active (default `1000`). */
  pollIntervalMs?: number;
  /** Optional age in ms after which already-published outbox rows are pruned. */
  prunePublishedAfterMs?: number;
  /**
   * Minimum time between prune passes (default `0`: every flush). Pruning scans
   * published rows, so long-running relays should set this to minutes.
   */
  pruneEveryMs?: number;
  /** Source identifier forwarded to `target.ingest` (default `"postgres_outbox"`). */
  source?: string;
  /**
   * When `true`, wraps each claim-and-deliver cycle in `BEGIN` / `SELECT ... FOR UPDATE SKIP LOCKED`
   * / `COMMIT` (for stateful pooled connections). Defaults to `false`, using a stateless-safe
   * `SELECT` + `UPDATE ... WHERE seq = ANY($1) AND published_at IS NULL` flow suitable for
   * HTTP / Hyperdrive / serverless executors.
   */
  useTransaction?: boolean;
  onBatch?: (stats: PostgresOutboxFlushResult) => void;
  onError?: (err: unknown) => void;
}

function parseJsonObject(value: unknown): Record<string, unknown> | null {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value === "string") {
    try {
      const parsed: unknown = JSON.parse(value);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
      return null;
    } catch {
      return null;
    }
  }
  if (typeof value === "object" && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return null;
}

function normalizeCdcOp(raw: string): CdcRowChangeOp {
  const lower = raw.toLowerCase();
  if (lower === "insert" || lower === "update" || lower === "delete") {
    return lower;
  }
  throw new AndromedusError("invalid", `Invalid outbox row operation "${raw}".`);
}

function parseOutboxSeq(value: number | string | bigint): number {
  const n = typeof value === "bigint" ? Number(value) : Number(value);
  if (!Number.isFinite(n)) {
    throw new AndromedusError("invalid", `Invalid outbox sequence value "${String(value)}".`);
  }
  return n;
}

export class PostgresOutboxRelay {
  private readonly db: PostgresQueryExecutor;
  private readonly target: CdcIngestTarget;
  private readonly qualifiedOutbox: string;
  private readonly batchSize: number;
  private readonly pollIntervalMs: number;
  private readonly prunePublishedAfterMs: number | undefined;
  private readonly pruneEveryMs: number;
  private lastPruneAt = 0;
  private readonly source: string;
  private readonly useTransaction: boolean;
  private readonly onBatch?: (stats: PostgresOutboxFlushResult) => void;
  private readonly onError?: (err: unknown) => void;

  private running = false;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private inFlight: Promise<PostgresOutboxFlushResult> | null = null;
  private pendingNotify = false;

  private batchesProcessed = 0;
  private rowsProcessed = 0;
  private lastSeq: number | null = null;
  private lastError: unknown = null;

  constructor(options: PostgresOutboxRelayOptions) {
    const schema = validatePgIdentifier(options.schema ?? "public", "schema");
    const outboxTable = validatePgIdentifier(
      options.outboxTable ?? "_andromedus_outbox",
      "outboxTable",
    );
    const batchSize = options.batchSize ?? 200;
    if (!Number.isInteger(batchSize) || batchSize <= 0) {
      throw new AndromedusError("invalid", "`batchSize` must be a positive integer.");
    }
    const pollIntervalMs = options.pollIntervalMs ?? 1000;
    if (!Number.isFinite(pollIntervalMs) || pollIntervalMs <= 0) {
      throw new AndromedusError("invalid", "`pollIntervalMs` must be a positive number.");
    }

    this.db = options.db;
    this.target = options.target;
    this.qualifiedOutbox = qualifyPgName(schema, outboxTable);
    this.batchSize = batchSize;
    this.pollIntervalMs = pollIntervalMs;
    this.prunePublishedAfterMs = options.prunePublishedAfterMs;
    this.pruneEveryMs = Math.max(0, options.pruneEveryMs ?? 0);
    this.source = options.source ?? "postgres_outbox";
    this.useTransaction = options.useTransaction ?? false;
    this.onBatch = options.onBatch;
    this.onError = options.onError;
  }

  get isRunning(): boolean {
    return this.running;
  }

  get stats(): PostgresOutboxRelayStats {
    return {
      batchesProcessed: this.batchesProcessed,
      rowsProcessed: this.rowsProcessed,
      lastSeq: this.lastSeq,
      lastError: this.lastError,
    };
  }

  /**
   * Executes a single non-overlapping claim-and-deliver cycle.
   * Rows are marked `published_at = NOW()` ONLY after `target.ingest()` succeeds.
   */
  flushOnce(): Promise<PostgresOutboxFlushResult> {
    if (this.inFlight) {
      return this.inFlight;
    }

    const run = this.executeFlush().finally(() => {
      if (this.inFlight === run) {
        this.inFlight = null;
      }
      if (this.pendingNotify) {
        this.pendingNotify = false;
        this.triggerBackgroundFlush();
      }
    });

    this.inFlight = run;
    return run;
  }

  /**
   * Triggers an immediate non-overlapping flush (ideal callback for Postgres `LISTEN`).
   * If a flush is already running, schedules one follow-up flush as soon as it finishes.
   */
  notify(): void {
    if (this.inFlight) {
      this.pendingNotify = true;
      return;
    }
    this.triggerBackgroundFlush();
  }

  /**
   * Starts the resilient background polling loop. Safe to call multiple times.
   */
  start(): void {
    if (this.running) return;
    this.running = true;
    this.runPollingCycle();
  }

  /**
   * Stops the background polling loop and clears any pending timer.
   */
  stop(): void {
    this.running = false;
    this.pendingNotify = false;
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }

  private triggerBackgroundFlush(): void {
    void this.flushOnce().catch((err) => {
      this.lastError = err;
      this.onError?.(err);
    });
  }

  private runPollingCycle(): void {
    if (!this.running) return;
    if (this.timer !== null) {
      clearTimeout(this.timer);
      this.timer = null;
    }

    void this.flushOnce()
      .catch((err) => {
        this.lastError = err;
        this.onError?.(err);
      })
      .finally(() => {
        if (!this.running) return;
        this.timer = setTimeout(() => {
          this.timer = null;
          this.runPollingCycle();
        }, this.pollIntervalMs);
      });
  }

  private async executeFlush(): Promise<PostgresOutboxFlushResult> {
    const selectCols =
      `"seq", "table_name", "op", "row_id", "before_json", "after_json", "created_at"`;
    const selectSql = this.useTransaction
      ? `SELECT ${selectCols} FROM ${this.qualifiedOutbox} WHERE "published_at" IS NULL ORDER BY "seq" ASC LIMIT $1 FOR UPDATE SKIP LOCKED`
      : `SELECT ${selectCols} FROM ${this.qualifiedOutbox} WHERE "published_at" IS NULL ORDER BY "seq" ASC LIMIT $1`;

    if (this.useTransaction) {
      await runPgQuery(this.db, "BEGIN");
    }

    let rows: PostgresOutboxRow[];
    try {
      rows = await runPgQuery<PostgresOutboxRow & Record<string, unknown>>(
        this.db,
        selectSql,
        [this.batchSize],
      );

      if (rows.length === 0) {
        if (this.useTransaction) {
          await runPgQuery(this.db, "COMMIT");
        }
        await this.maybePrune();
        return {
          processed: 0,
          lastSeq: this.lastSeq,
          deduplicated: false,
        };
      }

      const seqs: number[] = [];
      const changes: CdcRowChange[] = [];

      for (const row of rows) {
        const seq = parseOutboxSeq(row.seq);
        const op = normalizeCdcOp(row.op);
        const before = parseJsonObject(row.before_json);
        const after = parseJsonObject(row.after_json);
        const id =
          typeof row.row_id === "string" && row.row_id.length > 0
            ? row.row_id
            : extractRowId(after, before);

        seqs.push(seq);
        changes.push({
          table: row.table_name,
          op,
          id,
          before,
          after,
          commitSeq: seq,
          ts: parseTimestampMs(row.created_at),
        });
      }

      const minSeq = seqs[0]!;
      const maxSeq = seqs[seqs.length - 1]!;
      // Sequences are allocated before commit, so a batch can skip a row whose
      // transaction commits later. Name non-contiguous sets by their members so a
      // retry that picks the late row up is never mistaken for the earlier batch.
      const contiguous = maxSeq - minSeq + 1 === seqs.length;
      const idempotencyKey = contiguous
        ? `pg_outbox:${minSeq}-${maxSeq}`
        : `pg_outbox:${minSeq}-${maxSeq}:${hashString64Hex(seqs.join(","))}`;

      // Deliver BEFORE marking rows published (at-least-once + edge idempotency = effectively-once).
      const ingestResult = await this.target.ingest({
        changes,
        source: this.source,
        cursor: String(maxSeq),
        idempotencyKey,
      });

      await runPgQuery(
        this.db,
        `UPDATE ${this.qualifiedOutbox} SET "published_at" = NOW() WHERE "seq" = ANY($1) AND "published_at" IS NULL`,
        [seqs],
      );

      if (this.useTransaction) {
        await runPgQuery(this.db, "COMMIT");
      }

      await this.maybePrune();

      this.batchesProcessed += 1;
      this.rowsProcessed += changes.length;
      this.lastSeq = maxSeq;
      this.lastError = null;

      const summary: PostgresOutboxFlushResult = {
        processed: changes.length,
        lastSeq: maxSeq,
        deduplicated: Boolean(ingestResult.deduplicated),
        idempotencyKey,
      };
      this.onBatch?.(summary);
      return summary;
    } catch (err) {
      if (this.useTransaction) {
        try {
          await runPgQuery(this.db, "ROLLBACK");
        } catch {
          // Preserve the original failure.
        }
      }
      this.lastError = err;
      throw err;
    }
  }

  private async maybePrune(): Promise<void> {
    if (this.prunePublishedAfterMs === undefined || this.prunePublishedAfterMs <= 0) {
      return;
    }
    const now = Date.now();
    if (this.pruneEveryMs > 0 && now - this.lastPruneAt < this.pruneEveryMs) {
      return;
    }
    this.lastPruneAt = now;
    await runPgQuery(
      this.db,
      `DELETE FROM ${this.qualifiedOutbox} WHERE "published_at" IS NOT NULL AND "published_at" < NOW() - ($1 * INTERVAL '1 millisecond')`,
      [this.prunePublishedAfterMs],
    );
  }
}

export function createPostgresOutboxRelay(
  options: PostgresOutboxRelayOptions,
): PostgresOutboxRelay {
  return new PostgresOutboxRelay(options);
}

// ---------------------------------------------------------------------------
// Postgres Live: committed row changes -> authorized app topics
// ---------------------------------------------------------------------------

export { ROW_CHANGE_EVENT, applyRowChange, isRowChangeEvent } from "./row-change.js";
export type { ApplyRowChangeOptions, RowChangeEvent, RowChangeOp } from "./row-change.js";

/** Runtime limits: `/publish/batch` accepts 100 items and `/cdc/ingest` 500 changes per request. */
const MAX_PUBLISH_ITEMS_PER_REQUEST = 100;
const MAX_INGEST_CHANGES_PER_REQUEST = 500;
const MAX_IDEMPOTENCY_KEY_LENGTH = 200;

/**
 * Maps a committed change to the topics that should receive it. Return `null`,
 * `undefined`, `false` or `[]` to skip publishing (the change is still ingested).
 * Updates carry both `before` and `after`, so a row that moved can notify both lists.
 */
export type PostgresTopicRoute = (
  change: CdcRowChange,
) => string | readonly string[] | null | undefined | false;

export interface PostgresTableRoute {
  topics: PostgresTopicRoute;
  /**
   * Projects the row sent to subscribers. Outbox triggers capture every column,
   * so remove private ones here. Return `null` to send no row data.
   */
  row?: (row: Record<string, unknown>, change: CdcRowChange) => Record<string, unknown> | null;
}

export type PostgresLiveRoutes = Readonly<Record<string, PostgresTopicRoute | PostgresTableRoute>>;

/** The subset of `AndromedusServer` that `createPostgresLive` uses. */
export interface PostgresLiveServer {
  cdc?: CdcIngestTarget;
  publishBatch(
    items: ReadonlyArray<{ topic: string; event: string; payload?: unknown }>,
  ): Promise<unknown>;
}

export interface PostgresLiveOptions {
  /** `createLiveServer(...)` from `andromedus/server`. */
  live: PostgresLiveServer;
  /** Table name -> topics. Tables without a route are only ingested. */
  routes?: PostgresLiveRoutes;
  /** Event name for topic messages (default `"row.change"`). */
  event?: string;
  /**
   * Also forward changes to `live.cdc.ingest` so hosted reactive subscriptions and
   * `cdc status` see them (default `true`).
   */
  ingest?: boolean;
  /** Include the previous row image in topic payloads (default `false`). */
  includeBefore?: boolean;
  /** Postgres executor for `relay()`; any driver accepted by `PostgresQueryExecutor`. */
  db?: PostgresQueryExecutor;
  /** Defaults for `relay()`. */
  relay?: Omit<PostgresOutboxRelayOptions, "db" | "target">;
  /** Source label for explicit pushes (default `"postgres_push"`). */
  source?: string;
}

/** A change committed by your code. `row` is shorthand for `after`. */
export interface PostgresLiveChangeInput {
  table: string;
  op: CdcRowChangeOp;
  id?: string | number | bigint;
  row?: Record<string, unknown> | null;
  after?: Record<string, unknown> | null;
  before?: Record<string, unknown> | null;
  commitSeq?: number;
  ts?: number;
}

export interface PostgresLivePublishOptions {
  /** Deduplicates hosted ingestion when the same push is retried. */
  idempotencyKey?: string;
}

export interface PostgresLivePublishResult {
  changes: number;
  ingested: number;
  deduplicated: boolean;
  /** Topic messages sent. */
  published: number;
}

export interface PostgresLive {
  /** Ingest + topic fan-out. Pass to `PostgresOutboxRelay` or `PostgresWalCdcProcessor`. */
  target: CdcIngestTarget;
  /**
   * Publish changes your code just committed. Call after `COMMIT`, never inside the
   * transaction. Best effort: a crash between commit and publish loses the push, so
   * run the outbox relay when every change must arrive.
   */
  publish(
    changes: PostgresLiveChangeInput | readonly PostgresLiveChangeInput[],
    options?: PostgresLivePublishOptions,
  ): Promise<PostgresLivePublishResult>;
  /** An outbox relay delivering through `target`. Requires `db`. */
  relay(options?: Omit<PostgresOutboxRelayOptions, "db" | "target">): PostgresOutboxRelay;
}

function chunk<T>(items: readonly T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

function boundedKey(key: string): string {
  return key.length <= MAX_IDEMPOTENCY_KEY_LENGTH ? key : `h:${hashString64Hex(key)}`;
}

function normalizeLiveChange(input: PostgresLiveChangeInput, index: number): CdcRowChange {
  if (!input || typeof input !== "object") {
    throw new AndromedusError("invalid", `Change at index ${index} must be an object.`);
  }
  const table = validatePgIdentifier(input.table, "table");
  const op = normalizeCdcOp(String(input.op));
  const after =
    op === "delete" ? null : (input.after ?? input.row ?? null);
  const before = input.before ?? (op === "delete" ? (input.row ?? null) : null);
  const id =
    input.id !== undefined && input.id !== null && String(input.id).length > 0
      ? String(input.id)
      : extractRowId(after, before);
  if (!id) {
    throw new AndromedusError(
      "invalid",
      `Change at index ${index} for "${table}" needs an id (pass \`id\` or include an "id" column).`,
    );
  }
  if (op !== "delete" && !after) {
    throw new AndromedusError("invalid", `Change at index ${index} for "${table}" needs the committed row.`);
  }
  return {
    table,
    op,
    id,
    before,
    after,
    ...(input.commitSeq !== undefined ? { commitSeq: input.commitSeq } : {}),
    ts: typeof input.ts === "number" && Number.isFinite(input.ts) ? input.ts : Date.now(),
  };
}

/**
 * Connects Postgres changes to Andromedus from any host. Your backend keeps
 * running SQL through its own pool; Andromedus delivers committed changes to
 * the topics your routes choose, and enforces topic access per client token.
 *
 * ```ts
 * const pg = createPostgresLive({
 *   live, db: pool,
 *   routes: {
 *     todos: {
 *       topics: (c) => [c.before?.list_id, c.after?.list_id].filter(Boolean).map((id) => `todos:list:${id}`),
 *       row: ({ private_notes, ...row }) => row,
 *     },
 *   },
 * });
 * await pg.publish({ table: "todos", op: "insert", row }); // after COMMIT
 * pg.relay().start(); // durable: also catches writes from other SQL clients
 * ```
 */
export function createPostgresLive(options: PostgresLiveOptions): PostgresLive {
  const live = options?.live;
  if (!live || typeof live.publishBatch !== "function") {
    throw new AndromedusError("invalid", "createPostgresLive requires `live` (createLiveServer(...)).");
  }
  const ingestEnabled = options.ingest !== false;
  if (ingestEnabled && (!live.cdc || typeof live.cdc.ingest !== "function")) {
    throw new AndromedusError(
      "invalid",
      "`live.cdc.ingest` is unavailable. Pass `ingest: false` to publish topics only.",
    );
  }
  const event = (options.event ?? ROW_CHANGE_EVENT).trim();
  if (!event) throw new AndromedusError("invalid", "`event` must be a non-empty string.");
  const includeBefore = options.includeBefore === true;
  const routes = new Map<string, PostgresTableRoute>();
  for (const [table, route] of Object.entries(options.routes ?? {})) {
    validatePgIdentifier(table, "route table");
    if (typeof route === "function") routes.set(table, { topics: route });
    else if (route && typeof route.topics === "function") routes.set(table, route);
    else throw new AndromedusError("invalid", `Route for "${table}" must be a function or { topics }.`);
  }

  const project = (
    route: PostgresTableRoute,
    row: Record<string, unknown> | null,
    change: CdcRowChange,
  ): Record<string, unknown> | null => (row && route.row ? route.row(row, change) : row);

  // Private columns never leave the app: the route's `row` projection applies to
  // hosted ingestion as well as topic payloads. Topics are chosen from the full row.
  const projectChange = (change: CdcRowChange): CdcRowChange => {
    const route = routes.get(change.table);
    if (!route?.row) return change;
    return { ...change, before: project(route, change.before, change), after: project(route, change.after, change) };
  };

  const fanOut = async (
    originals: readonly CdcRowChange[],
    projected: readonly CdcRowChange[],
  ): Promise<number> => {
    const items: Array<{ topic: string; event: string; payload: RowChangeEvent }> = [];
    for (let i = 0; i < originals.length; i++) {
      const original = originals[i]!;
      const route = routes.get(original.table);
      if (!route) continue;
      const raw = route.topics(original);
      if (!raw) continue;
      const change = projected[i]!;
      const topics = [...new Set(typeof raw === "string" ? [raw] : raw)].filter(
        (t): t is string => typeof t === "string" && t.trim().length > 0,
      );
      if (topics.length === 0) continue;
      const payload: RowChangeEvent = {
        table: change.table,
        op: change.op,
        id: change.id,
        row: change.after,
        ...(includeBefore ? { before: change.before } : {}),
        ...(change.commitSeq !== undefined ? { commitSeq: change.commitSeq } : {}),
        ts: change.ts,
      };
      for (const topic of topics) items.push({ topic, event, payload });
    }
    for (const batch of chunk(items, MAX_PUBLISH_ITEMS_PER_REQUEST)) {
      await live.publishBatch(batch);
    }
    return items.length;
  };

  const deliver = async (input: CdcIngestInput): Promise<CdcIngestResult & { published: number }> => {
    const changes = input.changes;
    const projectedChanges = changes.map(projectChange);
    let accepted = 0;
    let deduplicated = changes.length > 0;
    let last: CdcIngestResult | undefined;
    if (ingestEnabled && changes.length > 0) {
      const batches = chunk(projectedChanges, MAX_INGEST_CHANGES_PER_REQUEST);
      for (let i = 0; i < batches.length; i++) {
        const key =
          input.idempotencyKey === undefined
            ? undefined
            : boundedKey(batches.length === 1 ? input.idempotencyKey : `${input.idempotencyKey}#${i}`);
        last = await live.cdc!.ingest({
          changes: batches[i]!,
          ...(input.source !== undefined ? { source: input.source } : {}),
          ...(input.cursor !== undefined ? { cursor: input.cursor } : {}),
          ...(key !== undefined ? { idempotencyKey: key } : {}),
        });
        accepted += last.accepted ?? 0;
        deduplicated = deduplicated && Boolean(last.deduplicated);
      }
    } else {
      accepted = changes.length;
      deduplicated = false;
    }
    // Ingestion may have succeeded on an earlier attempt whose fan-out failed,
    // so topics are published even when ingestion reports a duplicate.
    const published = await fanOut(changes, projectedChanges);
    return { ...(last ?? {}), accepted, deduplicated: Boolean(deduplicated), published };
  };

  const target: CdcIngestTarget = { ingest: (input) => deliver(input) };

  return {
    target,
    async publish(input, publishOptions = {}) {
      const list = Array.isArray(input) ? input : [input as PostgresLiveChangeInput];
      const changes = list.map((c, i) => normalizeLiveChange(c, i));
      if (changes.length === 0) {
        return { changes: 0, ingested: 0, deduplicated: false, published: 0 };
      }
      const result = await deliver({
        changes,
        source: options.source ?? "postgres_push",
        ...(publishOptions.idempotencyKey !== undefined
          ? { idempotencyKey: publishOptions.idempotencyKey }
          : {}),
      });
      return {
        changes: changes.length,
        ingested: ingestEnabled ? result.accepted : 0,
        deduplicated: Boolean(result.deduplicated),
        published: result.published,
      };
    },
    relay(relayOptions = {}) {
      if (!options.db) {
        throw new AndromedusError("invalid", "relay() requires `db` in createPostgresLive options.");
      }
      return new PostgresOutboxRelay({ ...options.relay, ...relayOptions, db: options.db, target });
    },
  };
}

// ---------------------------------------------------------------------------
// Postgres Logical Replication (WAL CDC) — Publication SQL & LSN helpers
// ---------------------------------------------------------------------------

export interface PostgresPublicationSqlOptions {
  /** Logical replication publication name (default `"andromedus_pub"`). */
  publicationName?: string;
  /** Postgres schema name (default `"public"`). */
  schema?: string;
  /**
   * When `true` (default), emits `ALTER TABLE ... REPLICA IDENTITY FULL` for every table
   * so WAL UPDATE/DELETE frames include full `before` images for reactive predicate matching.
   */
  replicaIdentityFull?: boolean;
}

/**
 * Generates SQL statements to configure Postgres logical replication for Andromedus WAL CDC:
 * `ALTER TABLE ... REPLICA IDENTITY FULL` (optional, default true) + `CREATE PUBLICATION ... FOR TABLE ...`.
 */
export function generatePostgresPublicationSql(
  tablesOrSchema: PostgresTablesInput,
  options: PostgresPublicationSqlOptions = {},
): string[] {
  const schema = validatePgIdentifier(options.schema ?? "public", "schema");
  const publicationName = validatePgIdentifier(
    options.publicationName ?? "andromedus_pub",
    "publicationName",
  );
  const replicaIdentityFull = options.replicaIdentityFull !== false;
  const tables = extractTableNames(tablesOrSchema);

  if (tables.length === 0) {
    throw new AndromedusError(
      "invalid",
      "generatePostgresPublicationSql() requires at least one table.",
    );
  }

  const statements: string[] = [];
  const qualifiedTables = tables.map((table) => qualifyPgName(schema, table));

  if (replicaIdentityFull) {
    for (const qualifiedTable of qualifiedTables) {
      statements.push(`ALTER TABLE ${qualifiedTable} REPLICA IDENTITY FULL`);
    }
  }

  statements.push(
    `CREATE PUBLICATION ${quotePgIdent(publicationName)} FOR TABLE ${qualifiedTables.join(", ")}`,
  );

  return statements;
}

const MAX_UINT64 = 0xffffffffffffffffn;
const LSN_RE = /^([0-9a-fA-F]{1,8})\/([0-9a-fA-F]{1,8})$/;

/**
 * Formats a 64-bit Postgres LSN bigint into standard `X/Y` uppercase hex notation (e.g. `"0/16B3748"`).
 */
export function formatLsn(lsn: bigint): string {
  if (lsn < 0n || lsn > MAX_UINT64) {
    throw new AndromedusError(
      "invalid",
      `LSN out of uint64 range: ${lsn.toString()}.`,
    );
  }
  const upper = (lsn >> 32n) & 0xffffffffn;
  const lower = lsn & 0xffffffffn;
  return `${upper.toString(16).toUpperCase()}/${lower.toString(16).toUpperCase()}`;
}

/**
 * Parses a Postgres LSN string (e.g. `"0/16B3748"`) into a 64-bit unsigned bigint.
 */
export function parseLsn(lsn: string): bigint {
  if (typeof lsn !== "string") {
    throw new AndromedusError("invalid", "LSN must be a string.");
  }
  const match = LSN_RE.exec(lsn.trim());
  if (!match) {
    throw new AndromedusError(
      "invalid",
      `Invalid Postgres LSN "${lsn}": expected "<hex>/<hex>".`,
    );
  }
  const upper = BigInt(`0x${match[1]!}`);
  const lower = BigInt(`0x${match[2]!}`);
  return (upper << 32n) | lower;
}

// ---------------------------------------------------------------------------
// Pure TypeScript `pgoutput` v1 Binary Protocol Decoder
// ---------------------------------------------------------------------------

/** Postgres epoch (2000-01-01T00:00:00Z) in Unix milliseconds. */
const PG_EPOCH_UNIX_MS = 946_684_800_000;
const utf8Decoder = new TextDecoder("utf-8");

function pgTimestampMicrosToUnixMs(micros: bigint): number {
  return Number(micros / 1000n) + PG_EPOCH_UNIX_MS;
}

export interface PgOutputColumn {
  /** Bitmask flags (`flags & 1` indicates column is part of replica identity key). */
  flags: number;
  name: string;
  typeOid: number;
  typeMod: number;
}

export interface PgOutputRelation {
  relId: number;
  namespace: string;
  name: string;
  replicaIdentity: number;
  columns: PgOutputColumn[];
}

export type PgOutputMessage =
  | {
      type: "begin";
      finalLsn: bigint;
      commitTimeMicros: bigint;
      xid: number;
    }
  | {
      type: "commit";
      flags: number;
      commitLsn: bigint;
      endLsn: bigint;
      commitTimeMicros: bigint;
    }
  | {
      type: "relation";
      relation: PgOutputRelation;
    }
  | {
      type: "insert";
      relId: number;
      relation: PgOutputRelation;
      row: Record<string, unknown>;
    }
  | {
      type: "update";
      relId: number;
      relation: PgOutputRelation;
      oldTupleKind?: "K" | "O";
      oldRow: Record<string, unknown> | null;
      newRow: Record<string, unknown>;
    }
  | {
      type: "delete";
      relId: number;
      relation: PgOutputRelation;
      oldTupleKind: "K" | "O";
      oldRow: Record<string, unknown>;
    }
  | {
      type: "truncate";
      options: number;
      cascade: boolean;
      restartIdentity: boolean;
      relIds: number[];
      relations: PgOutputRelation[];
    }
  | {
      type: "origin";
      lsn: bigint;
      name: string;
    }
  | {
      type: "type";
      typeOid: number;
      namespace: string;
      name: string;
    }
  | {
      type: "message";
      flags: number;
      lsn: bigint;
      prefix: string;
      content: Uint8Array;
    };

class PgBinaryReader {
  private readonly bytes: Uint8Array;
  private readonly view: DataView;
  private offset = 0;

  constructor(bytes: Uint8Array) {
    this.bytes = bytes;
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  private ensure(n: number): void {
    if (n < 0 || this.offset + n > this.bytes.byteLength) {
      throw new AndromedusError(
        "invalid",
        `Truncated pgoutput packet: needed ${n} byte(s) at offset ${this.offset}, length ${this.bytes.byteLength}.`,
      );
    }
  }

  readUint8(): number {
    this.ensure(1);
    const val = this.view.getUint8(this.offset);
    this.offset += 1;
    return val;
  }

  readUint16(): number {
    this.ensure(2);
    const val = this.view.getUint16(this.offset, false);
    this.offset += 2;
    return val;
  }

  readUint32(): number {
    this.ensure(4);
    const val = this.view.getUint32(this.offset, false);
    this.offset += 4;
    return val;
  }

  readInt32(): number {
    this.ensure(4);
    const val = this.view.getInt32(this.offset, false);
    this.offset += 4;
    return val;
  }

  readBigUint64(): bigint {
    this.ensure(8);
    const val = this.view.getBigUint64(this.offset, false);
    this.offset += 8;
    return val;
  }

  readBigInt64(): bigint {
    this.ensure(8);
    const val = this.view.getBigInt64(this.offset, false);
    this.offset += 8;
    return val;
  }

  readBytes(length: number): Uint8Array {
    this.ensure(length);
    const slice = this.bytes.subarray(this.offset, this.offset + length);
    this.offset += length;
    return slice;
  }

  readCString(): string {
    const start = this.offset;
    let end = start;
    while (end < this.bytes.byteLength && this.bytes[end] !== 0) {
      end += 1;
    }
    if (end >= this.bytes.byteLength) {
      throw new AndromedusError(
        "invalid",
        `Unterminated C string in pgoutput packet starting at offset ${start}.`,
      );
    }
    const text = utf8Decoder.decode(this.bytes.subarray(start, end));
    this.offset = end + 1;
    return text;
  }
}

const PG_OID_BOOL = 16;
const PG_OID_INT8 = 20;
const PG_OID_INT2 = 21;
const PG_OID_INT4 = 23;
const PG_OID_JSON = 114;
const PG_OID_FLOAT4 = 700;
const PG_OID_FLOAT8 = 701;
const PG_OID_NUMERIC = 1700;
const PG_OID_JSONB = 3802;

function decodePgTextValue(text: string, typeOid: number): unknown {
  switch (typeOid) {
    case PG_OID_BOOL:
      if (text === "t" || text === "true" || text === "1") return true;
      if (text === "f" || text === "false" || text === "0") return false;
      return text;
    case PG_OID_INT2:
    case PG_OID_INT4:
    case PG_OID_INT8:
    case PG_OID_FLOAT4:
    case PG_OID_FLOAT8:
    case PG_OID_NUMERIC: {
      const n = Number(text);
      return Number.isNaN(n) ? text : n;
    }
    case PG_OID_JSON:
    case PG_OID_JSONB:
      try {
        return JSON.parse(text);
      } catch {
        return text;
      }
    default:
      return text;
  }
}

function decodePgTupleData(
  reader: PgBinaryReader,
  relation: PgOutputRelation,
  mergeUnchangedFrom?: Record<string, unknown> | null,
): Record<string, unknown> {
  const numCols = reader.readUint16();
  const row: Record<string, unknown> = {};

  for (let i = 0; i < numCols; i++) {
    const col = relation.columns[i];
    const colName = col ? col.name : `col_${i}`;
    const typeOid = col ? col.typeOid : 25;
    const kind = reader.readUint8();

    if (kind === 0x6e /* 'n' */) {
      row[colName] = null;
    } else if (kind === 0x75 /* 'u' */) {
      // Unchanged TOASTed value: inherit from old tuple when present, else leave undefined.
      if (mergeUnchangedFrom && Object.prototype.hasOwnProperty.call(mergeUnchangedFrom, colName)) {
        row[colName] = mergeUnchangedFrom[colName];
      }
    } else if (kind === 0x74 /* 't' */) {
      const len = reader.readInt32();
      if (len < 0) {
        throw new AndromedusError("invalid", `Invalid negative tuple column length: ${len}.`);
      }
      const raw = reader.readBytes(len);
      const text = utf8Decoder.decode(raw);
      row[colName] = decodePgTextValue(text, typeOid);
    } else if (kind === 0x62 /* 'b' */) {
      const len = reader.readInt32();
      if (len < 0) {
        throw new AndromedusError("invalid", `Invalid negative binary column length: ${len}.`);
      }
      row[colName] = new Uint8Array(reader.readBytes(len));
    } else {
      throw new AndromedusError(
        "invalid",
        `Unknown pgoutput tuple column kind byte: 0x${kind.toString(16)}.`,
      );
    }
  }

  return row;
}

/**
 * Decodes a single Postgres logical replication `pgoutput` v1 binary protocol message.
 * Populates `relations` when receiving `'R'` (Relation) messages and uses it to decode
 * `'I'` (Insert), `'U'` (Update), `'D'` (Delete), and `'T'` (Truncate) tuples.
 */
export function decodePgOutputMessage(
  bytes: Uint8Array,
  relations: Map<number, PgOutputRelation>,
): PgOutputMessage {
  if (!(bytes instanceof Uint8Array) || bytes.byteLength === 0) {
    throw new AndromedusError("invalid", "pgoutput message must be a non-empty Uint8Array.");
  }

  const reader = new PgBinaryReader(bytes);
  const tag = reader.readUint8();

  switch (tag) {
    case 0x42 /* 'B' Begin */: {
      const finalLsn = reader.readBigUint64();
      const commitTimeMicros = reader.readBigInt64();
      const xid = reader.readUint32();
      return {
        type: "begin",
        finalLsn,
        commitTimeMicros,
        xid,
      };
    }

    case 0x43 /* 'C' Commit */: {
      const flags = reader.readUint8();
      const commitLsn = reader.readBigUint64();
      const endLsn = reader.readBigUint64();
      const commitTimeMicros = reader.readBigInt64();
      return {
        type: "commit",
        flags,
        commitLsn,
        endLsn,
        commitTimeMicros,
      };
    }

    case 0x52 /* 'R' Relation */: {
      const relId = reader.readUint32();
      const namespace = reader.readCString();
      const name = reader.readCString();
      const replicaIdentity = reader.readUint8();
      const numCols = reader.readUint16();
      const columns: PgOutputColumn[] = [];

      for (let i = 0; i < numCols; i++) {
        const flags = reader.readUint8();
        const colName = reader.readCString();
        const typeOid = reader.readUint32();
        const typeMod = reader.readInt32();
        columns.push({ flags, name: colName, typeOid, typeMod });
      }

      const relation: PgOutputRelation = {
        relId,
        namespace,
        name,
        replicaIdentity,
        columns,
      };
      relations.set(relId, relation);
      return {
        type: "relation",
        relation,
      };
    }

    case 0x49 /* 'I' Insert */: {
      const relId = reader.readUint32();
      const relation = relations.get(relId);
      if (!relation) {
        throw new AndromedusError(
          "invalid",
          `Unknown pgoutput relation id ${relId} in Insert message.`,
        );
      }
      const tupleTag = reader.readUint8();
      if (tupleTag !== 0x4e /* 'N' */) {
        throw new AndromedusError(
          "invalid",
          `Expected 'N' tuple tag in pgoutput Insert message, got 0x${tupleTag.toString(16)}.`,
        );
      }
      const row = decodePgTupleData(reader, relation);
      return {
        type: "insert",
        relId,
        relation,
        row,
      };
    }

    case 0x55 /* 'U' Update */: {
      const relId = reader.readUint32();
      const relation = relations.get(relId);
      if (!relation) {
        throw new AndromedusError(
          "invalid",
          `Unknown pgoutput relation id ${relId} in Update message.`,
        );
      }
      const firstTag = reader.readUint8();
      let oldTupleKind: "K" | "O" | undefined;
      let oldRow: Record<string, unknown> | null = null;

      if (firstTag === 0x4b /* 'K' */ || firstTag === 0x4f /* 'O' */) {
        oldTupleKind = firstTag === 0x4b ? "K" : "O";
        oldRow = decodePgTupleData(reader, relation);
        const newTag = reader.readUint8();
        if (newTag !== 0x4e /* 'N' */) {
          throw new AndromedusError(
            "invalid",
            `Expected 'N' tuple tag after old tuple in pgoutput Update message, got 0x${newTag.toString(16)}.`,
          );
        }
      } else if (firstTag !== 0x4e /* 'N' */) {
        throw new AndromedusError(
          "invalid",
          `Expected 'K', 'O', or 'N' in pgoutput Update message, got 0x${firstTag.toString(16)}.`,
        );
      }

      const newRow = decodePgTupleData(reader, relation, oldRow);
      return {
        type: "update",
        relId,
        relation,
        ...(oldTupleKind !== undefined ? { oldTupleKind } : {}),
        oldRow,
        newRow,
      };
    }

    case 0x44 /* 'D' Delete */: {
      const relId = reader.readUint32();
      const relation = relations.get(relId);
      if (!relation) {
        throw new AndromedusError(
          "invalid",
          `Unknown pgoutput relation id ${relId} in Delete message.`,
        );
      }
      const oldTag = reader.readUint8();
      if (oldTag !== 0x4b /* 'K' */ && oldTag !== 0x4f /* 'O' */) {
        throw new AndromedusError(
          "invalid",
          `Expected 'K' or 'O' tuple tag in pgoutput Delete message, got 0x${oldTag.toString(16)}.`,
        );
      }
      const oldTupleKind: "K" | "O" = oldTag === 0x4b ? "K" : "O";
      const oldRow = decodePgTupleData(reader, relation);
      return {
        type: "delete",
        relId,
        relation,
        oldTupleKind,
        oldRow,
      };
    }

    case 0x54 /* 'T' Truncate */: {
      const numRels = reader.readUint32();
      const options = reader.readUint8();
      const relIds: number[] = [];
      const rels: PgOutputRelation[] = [];
      for (let i = 0; i < numRels; i++) {
        const relId = reader.readUint32();
        relIds.push(relId);
        const rel = relations.get(relId);
        if (rel) rels.push(rel);
      }
      return {
        type: "truncate",
        options,
        cascade: (options & 1) !== 0,
        restartIdentity: (options & 2) !== 0,
        relIds,
        relations: rels,
      };
    }

    case 0x4f /* 'O' Origin */: {
      const lsn = reader.readBigUint64();
      const name = reader.readCString();
      return {
        type: "origin",
        lsn,
        name,
      };
    }

    case 0x59 /* 'Y' Type */: {
      const typeOid = reader.readUint32();
      const namespace = reader.readCString();
      const name = reader.readCString();
      return {
        type: "type",
        typeOid,
        namespace,
        name,
      };
    }

    case 0x4d /* 'M' Logical Decoding Message */: {
      const flags = reader.readUint8();
      const lsn = reader.readBigUint64();
      const prefix = reader.readCString();
      const contentLen = reader.readInt32();
      if (contentLen < 0) {
        throw new AndromedusError(
          "invalid",
          `Invalid negative logical message length: ${contentLen}.`,
        );
      }
      const content = new Uint8Array(reader.readBytes(contentLen));
      return {
        type: "message",
        flags,
        lsn,
        prefix,
        content,
      };
    }

    default:
      throw new AndromedusError(
        "invalid",
        `Unsupported pgoutput message type byte: 0x${tag.toString(16)} ('${String.fromCharCode(tag)}').`,
      );
  }
}

// ---------------------------------------------------------------------------
// `wal2json` v1 & v2 Decoder
// ---------------------------------------------------------------------------

function zipWal2JsonV1(
  names: unknown,
  values: unknown,
): Record<string, unknown> | null {
  if (!Array.isArray(names) || !Array.isArray(values)) {
    return null;
  }
  const obj: Record<string, unknown> = {};
  const len = Math.min(names.length, values.length);
  for (let i = 0; i < len; i++) {
    const key = names[i];
    if (typeof key === "string") {
      obj[key] = values[i];
    }
  }
  return obj;
}

function columnsWal2JsonV2(columns: unknown): Record<string, unknown> | null {
  if (!Array.isArray(columns)) {
    return null;
  }
  const obj: Record<string, unknown> = {};
  for (const entry of columns) {
    if (entry && typeof entry === "object" && !Array.isArray(entry)) {
      const col = entry as Record<string, unknown>;
      if (typeof col.name === "string") {
        obj[col.name] = col.value;
      }
    }
  }
  return obj;
}

function parseWal2JsonInput(payload: string | Record<string, unknown>): Record<string, unknown> {
  if (typeof payload === "string") {
    try {
      const parsed: unknown = JSON.parse(payload);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
      throw new AndromedusError("invalid", "wal2json payload must decode to a JSON object.");
    } catch (err) {
      if (err instanceof AndromedusError) throw err;
      throw new AndromedusError("invalid", "Failed to parse wal2json JSON payload.", {
        cause: err,
      });
    }
  }
  if (payload && typeof payload === "object" && !Array.isArray(payload)) {
    return payload;
  }
  throw new AndromedusError("invalid", "wal2json payload must be a JSON string or object.");
}

/**
 * Decodes both `wal2json` v1 (`{ change: [...] }`) and `wal2json` v2
 * (`{ action: "I"|"U"|"D", schema, table, columns, identity }`) payloads into `CdcRowChange[]`.
 */
export function decodeWal2JsonMessage(
  payload: string | Record<string, unknown>,
  idColumn?: string,
): CdcRowChange[] {
  const data = parseWal2JsonInput(payload);
  const topTs = parseTimestampMs(data.timestamp);

  // wal2json v1 format: { change: [...] }
  if (Array.isArray(data.change)) {
    const changes: CdcRowChange[] = [];
    for (const rawItem of data.change) {
      if (!rawItem || typeof rawItem !== "object" || Array.isArray(rawItem)) {
        continue;
      }
      const item = rawItem as Record<string, unknown>;
      const kind = typeof item.kind === "string" ? item.kind.toLowerCase() : "";
      if (kind !== "insert" && kind !== "update" && kind !== "delete") {
        continue;
      }
      const table = typeof item.table === "string" ? item.table : "";
      if (!table) continue;

      const oldkeys =
        item.oldkeys && typeof item.oldkeys === "object" && !Array.isArray(item.oldkeys)
          ? (item.oldkeys as Record<string, unknown>)
          : null;

      let before: Record<string, unknown> | null = null;
      let after: Record<string, unknown> | null = null;

      if (kind === "insert") {
        after = zipWal2JsonV1(item.columnnames, item.columnvalues) ?? {};
      } else if (kind === "update") {
        before = oldkeys ? zipWal2JsonV1(oldkeys.keynames, oldkeys.keyvalues) : null;
        after = zipWal2JsonV1(item.columnnames, item.columnvalues) ?? {};
      } else {
        before = oldkeys ? zipWal2JsonV1(oldkeys.keynames, oldkeys.keyvalues) : null;
      }

      const id = extractRowId(after, before, idColumn);
      changes.push({
        table,
        op: kind,
        id,
        before,
        after,
        ts: parseTimestampMs(item.timestamp, topTs),
      });
    }
    return changes;
  }

  // wal2json v2 format: { action: "I"|"U"|"D"|"B"|"C"|"T"|"M", schema, table, columns, identity }
  if (typeof data.action === "string") {
    const action = data.action.toUpperCase();
    let op: CdcRowChangeOp;
    if (action === "I") {
      op = "insert";
    } else if (action === "U") {
      op = "update";
    } else if (action === "D") {
      op = "delete";
    } else {
      return [];
    }

    const table = typeof data.table === "string" ? data.table : "";
    if (!table) {
      throw new AndromedusError(
        "invalid",
        `wal2json v2 "${action}" event is missing a valid "table" name.`,
      );
    }

    let before: Record<string, unknown> | null = null;
    let after: Record<string, unknown> | null = null;

    if (op === "insert") {
      after = columnsWal2JsonV2(data.columns) ?? {};
    } else if (op === "update") {
      before = columnsWal2JsonV2(data.identity);
      after = columnsWal2JsonV2(data.columns) ?? {};
    } else {
      before = columnsWal2JsonV2(data.identity);
    }

    const id = extractRowId(after, before, idColumn);
    return [
      {
        table,
        op,
        id,
        before,
        after,
        ts: topTs,
      },
    ];
  }

  throw new AndromedusError(
    "invalid",
    "Unrecognized wal2json payload: expected v1 `{ change: [...] }` or v2 `{ action: ... }`.",
  );
}

// ---------------------------------------------------------------------------
// Stateful Transaction-Aware Postgres WAL CDC Processor
// ---------------------------------------------------------------------------

export interface PostgresWalTransactionResult {
  committed: boolean;
  flushed: boolean;
  changesCount: number;
  lsn?: string;
  idempotencyKey?: string;
  deduplicated?: boolean;
}

export interface PostgresWalCdcStats {
  transactionsProcessed: number;
  changesProcessed: number;
  lastLsn: string | null;
  confirmedLsn: bigint | null;
  bufferedChanges: number;
  inTransaction: boolean;
}

export interface PostgresWalCdcProcessorOptions {
  target: CdcIngestTarget;
  /** Optional primary ID column checked before `_id` and `id`. */
  idColumn?: string;
  /** Source identifier forwarded to `target.ingest` (default `"postgres_wal"`). */
  source?: string;
  /** Optional allowlist of table names to forward. */
  tables?: readonly string[];
  /** Optional allowlist of Postgres schema names to forward (e.g. `["public"]`). */
  schemas?: readonly string[];
  onTransaction?: (result: PostgresWalTransactionResult) => void;
  onError?: (err: unknown) => void;
}

function relationKeyColumns(relation: PgOutputRelation): string[] {
  return relation.columns.filter((c) => (c.flags & 1) !== 0).map((c) => c.name);
}

export class PostgresWalCdcProcessor {
  readonly relations = new Map<number, PgOutputRelation>();

  private readonly target: CdcIngestTarget;
  private readonly idColumn?: string;
  private readonly source: string;
  private readonly allowedTables: Set<string> | null;
  private readonly allowedSchemas: Set<string> | null;
  private readonly onTransaction?: (result: PostgresWalTransactionResult) => void;
  private readonly onError?: (err: unknown) => void;

  private txBuffer: CdcRowChange[] = [];
  private inTransaction = false;
  private txCommitTs: number | null = null;

  private _confirmedLsn: bigint | null = null;
  private lastLsn: string | null = null;
  private transactionsProcessed = 0;
  private changesProcessed = 0;

  constructor(options: PostgresWalCdcProcessorOptions) {
    this.target = options.target;
    this.idColumn = options.idColumn;
    this.source = options.source ?? "postgres_wal";
    this.allowedTables = options.tables ? new Set(options.tables) : null;
    this.allowedSchemas = options.schemas ? new Set(options.schemas) : null;
    this.onTransaction = options.onTransaction;
    this.onError = options.onError;
  }

  get confirmedLsn(): bigint | null {
    return this._confirmedLsn;
  }

  get stats(): PostgresWalCdcStats {
    return {
      transactionsProcessed: this.transactionsProcessed,
      changesProcessed: this.changesProcessed,
      lastLsn: this.lastLsn,
      confirmedLsn: this._confirmedLsn,
      bufferedChanges: this.txBuffer.length,
      inTransaction: this.inTransaction,
    };
  }

  private matchesFilters(table: string, schema?: string): boolean {
    if (this.allowedTables && !this.allowedTables.has(table)) {
      return false;
    }
    if (this.allowedSchemas && schema !== undefined && !this.allowedSchemas.has(schema)) {
      return false;
    }
    return true;
  }

  /**
   * Processes a single binary `pgoutput` v1 message.
   * Buffers all DML messages between `Begin` and `Commit` and flushes the entire
   * transaction atomically to `target.ingest()` only when `Commit` arrives.
   */
  async processPgOutput(bytes: Uint8Array): Promise<PostgresWalTransactionResult> {
    try {
      const msg = decodePgOutputMessage(bytes, this.relations);

      switch (msg.type) {
        case "relation":
        case "truncate":
        case "origin":
        case "type":
        case "message":
          return { committed: false, flushed: false, changesCount: 0 };

        case "begin": {
          this.txBuffer = [];
          this.inTransaction = true;
          this.txCommitTs = pgTimestampMicrosToUnixMs(msg.commitTimeMicros);
          return { committed: false, flushed: false, changesCount: 0 };
        }

        case "insert": {
          if (this.matchesFilters(msg.relation.name, msg.relation.namespace)) {
            const keyCols = relationKeyColumns(msg.relation);
            const id = extractRowId(msg.row, null, this.idColumn, keyCols);
            this.txBuffer.push({
              table: msg.relation.name,
              op: "insert",
              id,
              before: null,
              after: msg.row,
              ts: this.txCommitTs ?? Date.now(),
            });
          }
          return { committed: false, flushed: false, changesCount: 0 };
        }

        case "update": {
          if (this.matchesFilters(msg.relation.name, msg.relation.namespace)) {
            const keyCols = relationKeyColumns(msg.relation);
            const id = extractRowId(msg.newRow, msg.oldRow, this.idColumn, keyCols);
            this.txBuffer.push({
              table: msg.relation.name,
              op: "update",
              id,
              before: msg.oldRow,
              after: msg.newRow,
              ts: this.txCommitTs ?? Date.now(),
            });
          }
          return { committed: false, flushed: false, changesCount: 0 };
        }

        case "delete": {
          if (this.matchesFilters(msg.relation.name, msg.relation.namespace)) {
            const keyCols = relationKeyColumns(msg.relation);
            const id = extractRowId(null, msg.oldRow, this.idColumn, keyCols);
            this.txBuffer.push({
              table: msg.relation.name,
              op: "delete",
              id,
              before: msg.oldRow,
              after: null,
              ts: this.txCommitTs ?? Date.now(),
            });
          }
          return { committed: false, flushed: false, changesCount: 0 };
        }

        case "commit": {
          const changes = this.txBuffer;
          const commitTs = pgTimestampMicrosToUnixMs(msg.commitTimeMicros);
          for (const change of changes) {
            change.ts = commitTs;
          }
          const lsnBigInt = msg.endLsn;
          const lsnStr = formatLsn(lsnBigInt);
          const idempotencyKey = `pg_wal:${lsnStr}`;

          this.txBuffer = [];
          this.inTransaction = false;
          this.txCommitTs = null;

          return await this.commitChanges(changes, lsnBigInt, lsnStr, idempotencyKey);
        }
      }
    } catch (err) {
      this.onError?.(err);
      throw err;
    }
  }

  /**
   * Processes a `wal2json` v1 transaction object or v2 event message.
   * For v2 streams using `B` (Begin) / `C` (Commit) framing, buffers DML changes until `C`.
   * For v1 payloads (which represent a full committed transaction) or unframed v2 DML events,
   * flushes atomically right away.
   */
  async processWal2Json(
    payload: string | Record<string, unknown>,
    lsn?: bigint | string,
  ): Promise<PostgresWalTransactionResult> {
    try {
      const data = parseWal2JsonInput(payload);
      const resolvedLsn = this.resolveLsnInput(lsn, data);

      // Handle wal2json v2 transaction framing (B ... I/U/D ... C)
      if (typeof data.action === "string") {
        const action = data.action.toUpperCase();
        if (action === "B") {
          this.txBuffer = [];
          this.inTransaction = true;
          this.txCommitTs = parseTimestampMs(data.timestamp);
          return { committed: false, flushed: false, changesCount: 0 };
        }
        if (action === "C") {
          const changes = this.txBuffer;
          this.txBuffer = [];
          this.inTransaction = false;
          this.txCommitTs = null;
          return await this.commitChanges(
            changes,
            resolvedLsn.lsnBigInt,
            resolvedLsn.lsnStr,
            resolvedLsn.lsnStr ? `pg_wal:${resolvedLsn.lsnStr}` : undefined,
          );
        }
        if (action === "I" || action === "U" || action === "D") {
          const schema = typeof data.schema === "string" ? data.schema : undefined;
          const decoded = decodeWal2JsonMessage(data, this.idColumn).filter((c) =>
            this.matchesFilters(c.table, schema),
          );
          if (this.inTransaction) {
            this.txBuffer.push(...decoded);
            return { committed: false, flushed: false, changesCount: 0 };
          }
          return await this.commitChanges(
            decoded,
            resolvedLsn.lsnBigInt,
            resolvedLsn.lsnStr,
            resolvedLsn.lsnStr ? `pg_wal:${resolvedLsn.lsnStr}` : undefined,
          );
        }
        return { committed: false, flushed: false, changesCount: 0 };
      }

      // wal2json v1 transaction payload
      const rawItems = Array.isArray(data.change) ? data.change : [];
      const decoded = decodeWal2JsonMessage(data, this.idColumn);
      const filtered: CdcRowChange[] = [];
      let rawIdx = 0;
      for (const change of decoded) {
        let schema: string | undefined;
        while (rawIdx < rawItems.length) {
          const raw = rawItems[rawIdx] as Record<string, unknown> | undefined;
          rawIdx += 1;
          if (raw && typeof raw.table === "string" && raw.table === change.table) {
            schema = typeof raw.schema === "string" ? raw.schema : undefined;
            break;
          }
        }
        if (this.matchesFilters(change.table, schema)) {
          filtered.push(change);
        }
      }

      return await this.commitChanges(
        filtered,
        resolvedLsn.lsnBigInt,
        resolvedLsn.lsnStr,
        resolvedLsn.lsnStr ? `pg_wal:${resolvedLsn.lsnStr}` : undefined,
      );
    } catch (err) {
      this.onError?.(err);
      throw err;
    }
  }

  private resolveLsnInput(
    explicitLsn: bigint | string | undefined,
    data: Record<string, unknown>,
  ): { lsnBigInt: bigint | null; lsnStr: string | undefined } {
    const candidate =
      explicitLsn !== undefined
        ? explicitLsn
        : typeof data.nextlsn === "string"
          ? data.nextlsn
          : typeof data.lsn === "string"
            ? data.lsn
            : undefined;

    if (candidate === undefined) {
      return { lsnBigInt: null, lsnStr: undefined };
    }
    if (typeof candidate === "bigint") {
      return { lsnBigInt: candidate, lsnStr: formatLsn(candidate) };
    }
    const parsed = parseLsn(candidate);
    return { lsnBigInt: parsed, lsnStr: formatLsn(parsed) };
  }

  private async commitChanges(
    changes: readonly CdcRowChange[],
    lsnBigInt: bigint | null,
    lsnStr: string | undefined,
    idempotencyKey: string | undefined,
  ): Promise<PostgresWalTransactionResult> {
    if (changes.length === 0) {
      if (lsnBigInt !== null) {
        this._confirmedLsn = lsnBigInt;
      }
      if (lsnStr !== undefined) {
        this.lastLsn = lsnStr;
      }
      this.transactionsProcessed += 1;
      const emptyResult: PostgresWalTransactionResult = {
        committed: true,
        flushed: false,
        changesCount: 0,
        ...(lsnStr !== undefined ? { lsn: lsnStr } : {}),
      };
      this.onTransaction?.(emptyResult);
      return emptyResult;
    }

    const ingestRes = await this.target.ingest({
      changes,
      source: this.source,
      ...(lsnStr !== undefined ? { cursor: lsnStr } : {}),
      ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    });

    if (lsnBigInt !== null) {
      this._confirmedLsn = lsnBigInt;
    }
    if (lsnStr !== undefined) {
      this.lastLsn = lsnStr;
    }
    this.transactionsProcessed += 1;
    this.changesProcessed += changes.length;

    const result: PostgresWalTransactionResult = {
      committed: true,
      flushed: true,
      changesCount: changes.length,
      ...(lsnStr !== undefined ? { lsn: lsnStr } : {}),
      ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
      deduplicated: Boolean(ingestRes.deduplicated),
    };
    this.onTransaction?.(result);
    return result;
  }
}

export function createPostgresWalCdcProcessor(
  options: PostgresWalCdcProcessorOptions,
): PostgresWalCdcProcessor {
  return new PostgresWalCdcProcessor(options);
}

export * from "./postgres-invalidations.js";
export * from "./invalidation-relay.js";

export { createPostgresBrowser, BrowserRequestDenied, type BrowserTable, type BrowserAccess } from "./postgres-browser.js";
