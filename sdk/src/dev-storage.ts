// Local persistence layer for `andromedus dev`.
// Uses SQLite when available (`bun:sqlite` under Bun, `node:sqlite` `DatabaseSync` on Node 22.5+),
// with automatic fallback to a persisted JSON file (`.andromedus/dev-state.json`) on Node 18-21.

import { AsyncLocalStorage } from "node:async_hooks";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import type { AggregateResult, AggregateSpec, FilterExpression, FilterValueExpr, IndexRangeOp } from "./functions.js";
import type { RowChange } from "./reactivity.js";
import {
  computeVectorSimilarity,
  diffSchemas,
  validateSchemaCompatibility,
  validateTableName,
  type ColumnSnapshot,
  type SchemaChange,
  type SchemaSnapshot,
  type TableSnapshot,
} from "./schema.js";
import {
  AndromedusError,
  DurangoLiveError,
  type JobStatus,
  type MultipartPartResult,
  type MultipartUploadInit,
  type QueueStats,
  type SchemaCompatibilityLevel,
  type SchemaCompatibilityReport,
  type SchemaHistoryEntry,
  type SnapshotMetadata,
  type SnapshotRestoreResult,
  type StorageAccess,
  type StorageFileMetadata,
  type VectorMetric,
  type VectorSearchHit,
  type WorkflowStatus,
  type WorkflowStepKind,
  type WorkflowStepStatus,
} from "./types.js";

export type DevStorageBackend = "bun:sqlite" | "node:sqlite" | "json";

export interface StoredEventRow {
  seq: number;
  hub: string;
  topic: string;
  kind: "delta" | "invalidate";
  event: string;
  payload: string;
  createdAt: number;
}

export interface StoredKvRow {
  hub: string;
  key: string;
  value: string;
  version: number;
  expiresAt: number | null;
  updatedAt: number;
}

export interface StoredLogRow {
  id: number;
  hub: string;
  key: string;
  item: string;
  ts: number;
}

export interface StoredJobRow {
  hub: string;
  id: string;
  name: string;
  payload: string;
  runAt: number;
  status: JobStatus;
  attempts: number;
  maxAttempts: number;
  backoffMs: number;
  intervalMs: number | null;
  cron: string | null;
  webhookUrl: string | null;
  webhookHeaders: string | null;
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
}

export interface StoredQueueMessageRow {
  hub: string;
  id: string;
  queue: string;
  body: string;
  status: "pending" | "processing";
  attempts: number;
  maxRetries: number;
  availableAt: number;
  lockedUntil: number | null;
  idempotencyKey: string | null;
  webhookUrl: string | null;
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
}

export interface StoredDlqRow {
  hub: string;
  id: string;
  queue: string;
  body: string;
  attempts: number;
  lastError: string | null;
  webhookUrl: string | null;
  originalCreatedAt: number;
  deadLetteredAt: number;
}

export interface StoredWorkflowRow {
  hub: string;
  id: string;
  name: string;
  status: WorkflowStatus;
  params: string;
  output: string | null;
  error: string | null;
  wakeAt: number | null;
  waitingEventType: string | null;
  waitingStepName: string | null;
  waitingTimeoutAt: number | null;
  createdAt: number;
  updatedAt: number;
  completedAt: number | null;
}

export interface StoredWorkflowStepRow {
  hub: string;
  instanceId: string;
  stepName: string;
  kind: WorkflowStepKind;
  status: WorkflowStepStatus;
  attempts: number;
  output: string | null;
  error: string | null;
  startedAt: number;
  completedAt: number | null;
  durationMs: number | null;
}

export interface StoredWorkflowEventRow {
  id: number;
  hub: string;
  instanceId: string;
  eventType: string;
  payload: string;
  createdAt: number;
  consumedAt: number | null;
}

export interface AppApplySchemaOptions {
  expectedVersion?: number;
  allowBreaking?: boolean;
}

export interface AppApplySchemaResult {
  version: number;
  compatibility: SchemaCompatibilityReport;
  appliedStatements: string[];
  warnings: string[];
  destructiveChanges: SchemaChange[];
  tables: string[];
}

export interface AppSearchOptions {
  indexName: string;
  searchField?: string;
  query: string;
  filter?: Record<string, unknown>;
  limit?: number;
}

export interface AppSearchResult {
  items: Record<string, unknown>[];
  engine: "fts5" | "token";
}

export interface AppVectorSearchOptions {
  indexName: string;
  vector: readonly number[];
  limit?: number;
  filter?: Record<string, unknown>;
  metric?: VectorMetric;
  minScore?: number;
}

export interface AppRestoreSnapshotResult extends SnapshotRestoreResult {
  restoredChanges: RowChange[];
}

export interface StoragePutFileInput {
  id?: string;
  bytes: Uint8Array;
  contentType: string;
  access?: StorageAccess;
  metadata?: Record<string, unknown>;
  ownerId?: string | null;
  maxStorageBytes?: number;
}

export interface StorageCreateMultipartInput {
  contentType: string;
  access?: StorageAccess;
  metadata?: Record<string, unknown>;
  ownerId?: string | null;
  expiresAt: number;
}

export interface AppSchemaInfo {
  version: number;
  snapshot: SchemaSnapshot | null;
  updatedAt: number | null;
  tables: Array<{ name: string; rowCount: number }>;
}

export interface AppManifestRecord {
  version: string;
  updatedAt: number;
  manifest: Record<string, unknown>;
}

export interface AppManifestInfo {
  version: string | null;
  updatedAt: number | null;
  manifest: Record<string, unknown> | null;
}

export interface AppQueryPlan {
  /** Internal take/first/page consumers only need a lookahead row. */
  omitTotalCount?: boolean;
  index?: { name: string; clauses: readonly IndexRangeOp[] };
  filter?: FilterExpression;
  where?: Record<string, unknown>;
  order?: { direction: "asc" | "desc"; field?: string };
  limit?: number;
  cursor?: string | null;
}

export interface AppQueryResult {
  items: Record<string, unknown>[];
  nextCursor: string | null;
  isDone: boolean;
  totalCount?: number;
}

export interface AppSqlQueryResult {
  rows: Record<string, unknown>[];
  tables: string[];
}

export interface AppSqlMutateResult {
  changes: number;
  rows: Record<string, unknown>[];
  mutatedTables: string[];
}

export interface DevExportSnapshot {
  exportedAt: string;
  storageBackend: DevStorageBackend;
  schema: SchemaSnapshot | null;
  tables: Record<string, Record<string, unknown>[]>;
  kv: StoredKvRow[];
}

export interface AppRecordChangesOptions {
  source?: string;
  cursor?: string | null;
  idempotencyKey?: string | null;
}

export interface AppRecordChangesResult {
  accepted: number;
  deduplicated: boolean;
  commitSeq: number;
}

export interface StoredCdcCursor {
  source: string;
  cursor: string | null;
  lastIdempotencyKey: string | null;
  lastSeq: number;
  updatedAt: number;
}

export interface AppChangeLogStatus {
  latestSeq: number;
  cursors: StoredCdcCursor[];
}

const MAX_CHANGE_LOG_ROWS = 5_000;
const MAX_CDC_DEDUP_ROWS = 10_000;

export interface DevStorage {
  readonly backend: DevStorageBackend;
  readonly path: string;

  // Events ring buffer
  appendEvent(
    hub: string,
    topic: string,
    kind: "delta" | "invalidate",
    event: string,
    payloadJson: string,
    ts: number,
    maxRing: number,
  ): number;
  latestSeq(hub: string, topic: string): number;
  earliestSeq(hub: string, topic: string): number | null;
  getEventsSince(hub: string, topic: string, since: number): StoredEventRow[];

  // KV state
  kvGet(hub: string, key: string, now: number): StoredKvRow | null;
  kvSet(
    hub: string,
    key: string,
    valueJson: string,
    expiresAt: number | null,
    now: number,
    expectedVersion?: number,
  ): StoredKvRow;
  kvDelete(hub: string, key: string, now: number): boolean;
  kvList(hub: string, prefix: string, limit: number, now: number): StoredKvRow[];
  kvCount(hub: string, now: number): number;

  // State logs
  logAppend(hub: string, key: string, itemJson: string, ts: number, maxItems: number): StoredLogRow;
  logGet(hub: string, key: string, limit: number): StoredLogRow[];

  // Scheduled jobs
  computeLoad(project: string): string[];
  computeWrite(project: string, id: string, record: string | null): void;

  jobUpsert(job: StoredJobRow): StoredJobRow;
  jobGet(hub: string, id: string): StoredJobRow | null;
  jobList(hub: string, filter?: { status?: JobStatus; name?: string; limit?: number }): StoredJobRow[];
  jobCancel(hub: string, id: string, now: number): boolean;
  jobCountPending(hub: string): number;
  jobResetStaleRunning(staleBeforeMs: number, now: number): void;
  jobListDue(now: number, limit: number): StoredJobRow[];
  jobUpdate(
    hub: string,
    id: string,
    patch: Partial<Pick<StoredJobRow, "status" | "attempts" | "runAt" | "lastError" | "updatedAt">>,
  ): void;
  jobPruneFinished(hub: string, retainCount: number): void;

  // Queues & DLQ
  queueFindByIdempotencyKey(hub: string, queue: string, idempotencyKey: string): string | null;
  queueInsert(msg: StoredQueueMessageRow): void;
  queueStats(hub: string, queue: string, now: number): QueueStats;
  queueCountPending(hub: string): number;
  queueCountDlq(hub: string): number;
  queueListDlq(hub: string, queue: string, limit: number): StoredDlqRow[];
  queueReplayDlq(hub: string, queue: string, id: string, now: number, defaultMaxRetries: number): boolean;
  queueReplayAllDlq(hub: string, queue: string, limit: number, now: number, defaultMaxRetries: number): number;
  queuePurgeDlq(hub: string, queue: string): number;
  queueReleaseExpiredLocks(now: number): void;
  queueListDueWithWebhook(now: number, limit: number): StoredQueueMessageRow[];
  queueClaimMessage(hub: string, id: string, attempts: number, lockedUntil: number, now: number): boolean;
  queueAckMessage(hub: string, id: string): void;
  queueRetryMessage(hub: string, id: string, availableAt: number, lastError: string | null, now: number): void;
  queueMoveToDlq(row: StoredQueueMessageRow, attempts: number, lastError: string | null, now: number): void;

  // Workflows
  workflowCreate(row: StoredWorkflowRow): void;
  workflowGet(hub: string, id: string): StoredWorkflowRow | null;
  workflowGetSteps(hub: string, id: string): StoredWorkflowStepRow[];
  workflowGetStep(hub: string, instanceId: string, stepName: string): StoredWorkflowStepRow | null;
  workflowUpsertStep(row: StoredWorkflowStepRow): void;
  workflowInsertEvent(hub: string, instanceId: string, eventType: string, payloadJson: string, now: number): number;
  workflowHasUnconsumedEvent(hub: string, instanceId: string, eventType: string): boolean;
  workflowUpdate(
    hub: string,
    id: string,
    patch: Partial<
      Pick<
        StoredWorkflowRow,
        | "status"
        | "output"
        | "error"
        | "wakeAt"
        | "waitingEventType"
        | "waitingStepName"
        | "waitingTimeoutAt"
        | "updatedAt"
        | "completedAt"
      >
    >,
  ): void;
  workflowCountActive(hub: string): number;

  // App tables, schema, manifest, transactions & export (Phase 2)
  appApplySchema(snapshot: SchemaSnapshot, opts?: AppApplySchemaOptions): AppApplySchemaResult;
  appGetSchema(): AppSchemaInfo;
  appGetSchemaHistory(limit?: number): SchemaHistoryEntry[];
  appCreateSnapshot(label?: string): SnapshotMetadata;
  appListSnapshots(limit?: number): SnapshotMetadata[];
  appRestoreSnapshot(snapshotId: string): AppRestoreSnapshotResult;
  appSearch(table: string, opts: AppSearchOptions): AppSearchResult;
  appVectorSearch(table: string, opts: AppVectorSearchOptions): Array<VectorSearchHit<Record<string, unknown>>>;
  appSetManifest(manifest: Record<string, unknown>, version?: string): AppManifestRecord;
  appGetManifest(): AppManifestInfo;
  appInsert(table: string, doc: Record<string, unknown>): Record<string, unknown>;
  appGet(table: string, id: string): Record<string, unknown> | null;
  appPatch(table: string, id: string, patch: Record<string, unknown>): Record<string, unknown>;
  appPatchWithBefore(
    table: string,
    id: string,
    patch: Record<string, unknown>,
  ): { before: Record<string, unknown>; after: Record<string, unknown> };
  appReplace(table: string, id: string, doc: Record<string, unknown>): Record<string, unknown>;
  appReplaceWithBefore(
    table: string,
    id: string,
    doc: Record<string, unknown>,
  ): { before: Record<string, unknown>; after: Record<string, unknown> };
  appDelete(table: string, id: string): boolean;
  appDeleteWithBefore(table: string, id: string): Record<string, unknown> | null;
  appQuery(table: string, plan?: AppQueryPlan): AppQueryResult;
  appAggregate(
    table: string,
    spec: AggregateSpec<Record<string, unknown>>,
    plan?: AppQueryPlan,
  ): AggregateResult;
  appSqlQuery(sql: string, params?: readonly unknown[]): AppSqlQueryResult;
  appSqlMutate(sql: string, params?: readonly unknown[]): AppSqlMutateResult;
  appRunRead<T>(fn: () => Promise<T>): Promise<T>;
  appRunInTransaction<T>(fn: () => Promise<T> | T, afterCommit?: () => void): Promise<T>;
  appRecordChanges(changes: readonly RowChange[], opts?: AppRecordChangesOptions): AppRecordChangesResult;
  appGetChangeLogStatus(): AppChangeLogStatus;
  appListChangesSince(sinceSeq: number, limit?: number): RowChange[];
  exportSnapshot(): DevExportSnapshot;

  // Built-in File Storage (Phase 4)
  storageTotalBytes(): number;
  storagePutFile(input: StoragePutFileInput): StorageFileMetadata;
  storageGetFile(id: string): { bytes: Uint8Array; metadata: StorageFileMetadata } | null;
  storageGetMetadata(id: string): StorageFileMetadata | null;
  storageListFiles(opts?: { limit?: number; prefix?: string }): StorageFileMetadata[];
  storageDeleteFile(id: string): boolean;
  storageCreateMultipart(input: StorageCreateMultipartInput): MultipartUploadInit;
  storageUploadPart(uploadId: string, partNumber: number, bytes: Uint8Array, maxStorageBytes?: number): MultipartPartResult;
  storageCompleteMultipart(
    uploadId: string,
    parts: ReadonlyArray<{ partNumber: number; etag: string }>,
    maxStorageBytes?: number,
  ): StorageFileMetadata;
  storageAbortMultipart(uploadId: string): boolean;

  close(): void;
}

// ---------------------------------------------------------------------------
// Minimal unified SQLite driver interface (`bun:sqlite` + `node:sqlite`)
// ---------------------------------------------------------------------------

interface SqlStatementLike {
  all(...params: unknown[]): unknown[];
  run(...params: unknown[]): unknown;
}

interface SqlDatabaseLike {
  exec(sql: string): unknown;
  prepare(sql: string): SqlStatementLike;
  close(): void;
}

function normalizeSqlParams(params: readonly unknown[]): unknown[] {
  return params.map((p) => (p === undefined ? null : p));
}

// ---------------------------------------------------------------------------
// Shared app-table helpers (serialization, query evaluation, SQL guards)
// ---------------------------------------------------------------------------

function quoteSqlIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

function serializeColumnValue(value: unknown, col: ColumnSnapshot | undefined): unknown {
  if (value === undefined || value === null) return null;
  if (!col) {
    if (typeof value === "boolean") return value ? 1 : 0;
    if (typeof value === "object") return JSON.stringify(value);
    return value;
  }
  switch (col.sqlType) {
    case "BOOLEAN":
      return value ? 1 : 0;
    case "JSON":
      return JSON.stringify(value);
    case "INTEGER":
      return typeof value === "number" ? Math.trunc(value) : Number(value);
    case "REAL":
      return Number(value);
    case "TEXT":
      return typeof value === "string" ? value : String(value);
  }
}

function deserializeSqlRow(
  row: Record<string, unknown>,
  tableSnap: TableSnapshot | undefined,
): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  if (row._id !== undefined) out._id = String(row._id);
  if (row._creationTime !== undefined) out._creationTime = Number(row._creationTime);

  const knownCols = new Map<string, ColumnSnapshot>();
  if (tableSnap) {
    for (const col of tableSnap.columns) {
      knownCols.set(col.name, col);
    }
  }

  for (const [key, raw] of Object.entries(row)) {
    if (key === "_id" || key === "_creationTime") continue;
    const col = knownCols.get(key);
    if (!col) {
      if (raw !== null && raw !== undefined) {
        out[key] = raw;
      }
      continue;
    }

    if (raw === null || raw === undefined) {
      if (col.nullable) {
        out[key] = null;
      } else if (!col.optional) {
        out[key] = null;
      }
      // If optional && !nullable, omit key so it is `undefined` in JS.
      continue;
    }

    switch (col.sqlType) {
      case "BOOLEAN":
        out[key] = raw === 1 || raw === true || raw === "1" || raw === "true";
        break;
      case "JSON":
        if (typeof raw === "string") {
          try {
            out[key] = JSON.parse(raw);
          } catch {
            out[key] = raw;
          }
        } else {
          out[key] = raw;
        }
        break;
      case "INTEGER":
      case "REAL":
        out[key] = Number(raw);
        break;
      case "TEXT":
        out[key] = String(raw);
        break;
    }
  }

  return out;
}

function deepEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a === null || b === null || a === undefined || b === undefined) return false;
  if (typeof a !== typeof b) return false;
  if (typeof a !== "object") return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      if (!deepEqual(a[i], b[i])) return false;
    }
    return true;
  }
  const aKeys = Object.keys(a as Record<string, unknown>);
  const bKeys = Object.keys(b as Record<string, unknown>);
  if (aKeys.length !== bKeys.length) return false;
  for (const k of aKeys) {
    if (!Object.prototype.hasOwnProperty.call(b, k)) return false;
    if (!deepEqual((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k])) return false;
  }
  return true;
}

export function compareSortValues(a: unknown, b: unknown): number {
  const aNil = a === null || a === undefined;
  const bNil = b === null || b === undefined;
  if (aNil && bNil) return 0;
  if (aNil) return -1;
  if (bNil) return 1;
  if (typeof a === "number" && typeof b === "number") {
    if (Number.isNaN(a) && Number.isNaN(b)) return 0;
    if (Number.isNaN(a)) return -1;
    if (Number.isNaN(b)) return 1;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (typeof a === "boolean" && typeof b === "boolean") {
    return a === b ? 0 : a ? 1 : -1;
  }
  if (typeof a === "string" && typeof b === "string") {
    return a < b ? -1 : a > b ? 1 : 0;
  }
  const aStr = typeof a === "string" ? a : (JSON.stringify(a) ?? String(a));
  const bStr = typeof b === "string" ? b : (JSON.stringify(b) ?? String(b));
  return aStr < bStr ? -1 : aStr > bStr ? 1 : 0;
}

export function getFieldPath(doc: Record<string, unknown>, path: string): unknown {
  if (!path.includes(".") || Object.prototype.hasOwnProperty.call(doc, path)) {
    return doc[path];
  }
  const parts = path.split(".");
  let cur: unknown = doc;
  for (const part of parts) {
    if (cur === null || cur === undefined || typeof cur !== "object") {
      return undefined;
    }
    cur = (cur as Record<string, unknown>)[part];
  }
  return cur;
}

function evalFilterValue(doc: Record<string, unknown>, expr: FilterValueExpr): unknown {
  if (expr.type === "field") return getFieldPath(doc, expr.path);
  return expr.value;
}

function matchesComparison(op: "gt" | "gte" | "lt" | "lte", left: unknown, right: unknown): boolean {
  if (left === null || left === undefined || right === null || right === undefined) {
    return false;
  }
  const cmp = compareSortValues(left, right);
  switch (op) {
    case "gt":
      return cmp > 0;
    case "gte":
      return cmp >= 0;
    case "lt":
      return cmp < 0;
    case "lte":
      return cmp <= 0;
  }
}

export function matchesFilterExpr(doc: Record<string, unknown>, expr: FilterExpression): boolean {
  switch (expr.type) {
    case "eq":
      return deepEqual(evalFilterValue(doc, expr.left), evalFilterValue(doc, expr.right));
    case "neq":
      return !deepEqual(evalFilterValue(doc, expr.left), evalFilterValue(doc, expr.right));
    case "gt":
      return matchesComparison("gt", evalFilterValue(doc, expr.left), evalFilterValue(doc, expr.right));
    case "gte":
      return matchesComparison("gte", evalFilterValue(doc, expr.left), evalFilterValue(doc, expr.right));
    case "lt":
      return matchesComparison("lt", evalFilterValue(doc, expr.left), evalFilterValue(doc, expr.right));
    case "lte":
      return matchesComparison("lte", evalFilterValue(doc, expr.left), evalFilterValue(doc, expr.right));
    case "in": {
      const lhs = evalFilterValue(doc, expr.left);
      return expr.values.some((v) => deepEqual(lhs, v));
    }
    case "contains": {
      const lhs = evalFilterValue(doc, expr.left);
      if (typeof lhs === "string") return lhs.includes(expr.value);
      if (Array.isArray(lhs)) return lhs.some((v) => deepEqual(v, expr.value));
      return false;
    }
    case "startsWith": {
      const lhs = evalFilterValue(doc, expr.left);
      return typeof lhs === "string" && lhs.startsWith(expr.value);
    }
    case "isNull": {
      const val = evalFilterValue(doc, expr.expr);
      return val === null || val === undefined;
    }
    case "isNotNull": {
      const val = evalFilterValue(doc, expr.expr);
      return val !== null && val !== undefined;
    }
    case "and":
      return expr.clauses.every((c) => matchesFilterExpr(doc, c));
    case "or":
      return expr.clauses.some((c) => matchesFilterExpr(doc, c));
    case "not":
      return !matchesFilterExpr(doc, expr.expr);
  }
}

function matchesIndexClauses(doc: Record<string, unknown>, clauses: readonly IndexRangeOp[]): boolean {
  for (const clause of clauses) {
    const val = getFieldPath(doc, clause.field);
    if (clause.op === "eq") {
      if (!deepEqual(val, clause.value)) return false;
    } else if (!matchesComparison(clause.op, val, clause.value)) {
      return false;
    }
  }
  return true;
}

export function matchesWhere(doc: Record<string, unknown>, where: Record<string, unknown>): boolean {
  for (const [k, expected] of Object.entries(where)) {
    const actual = getFieldPath(doc, k);
    if (!deepEqual(actual, expected)) return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Phase 4 helpers: Full-text tokenization & ranking, filter validation, BlobStore
// ---------------------------------------------------------------------------

const MAX_RETAINED_SNAPSHOTS = 25;
const DEFAULT_MAX_PART_BYTES = 50 * 1024 * 1024;
const SAFE_BLOB_ID_RE = /^[A-Za-z0-9_.-]{1,160}$/;

function normalizeStorageAccess(access?: StorageAccess): StorageAccess {
  if (access === "public" || access === "signed" || access === "private") {
    return access;
  }
  return "private";
}

function sha256Hex(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

function tokenizeSearchText(input: string): string[] {
  return input
    .toLowerCase()
    .split(/[^a-z0-9_]+/)
    .filter((tok) => tok.length > 0);
}

function rankFullTextRows<T extends Record<string, unknown>>(
  rows: readonly T[],
  searchField: string,
  query: string,
  limit = 20,
): Array<T & { _score: number }> {
  const queryTokens = Array.from(new Set(tokenizeSearchText(query)));
  if (queryTokens.length === 0 || rows.length === 0) return [];
  const normalizedQuery = query.trim().toLowerCase();
  const cappedLimit = Math.max(1, Math.floor(limit));

  const docFreq = new Map<string, number>();
  const tokenizedDocs: Array<{
    row: T;
    rawLower: string;
    tokens: string[];
    tokenCounts: Map<string, number>;
  }> = [];

  for (const row of rows) {
    const rawVal = getFieldPath(row, searchField);
    const rawLower =
      typeof rawVal === "string"
        ? rawVal.toLowerCase()
        : rawVal == null
          ? ""
          : String(rawVal).toLowerCase();
    const tokens = tokenizeSearchText(rawLower);
    const tokenCounts = new Map<string, number>();
    for (const tok of tokens) {
      tokenCounts.set(tok, (tokenCounts.get(tok) ?? 0) + 1);
    }
    for (const qt of queryTokens) {
      let matched = tokenCounts.has(qt);
      if (!matched) {
        for (const dt of tokenCounts.keys()) {
          if (dt.startsWith(qt)) {
            matched = true;
            break;
          }
        }
      }
      if (matched) {
        docFreq.set(qt, (docFreq.get(qt) ?? 0) + 1);
      }
    }
    tokenizedDocs.push({ row, rawLower, tokens, tokenCounts });
  }

  const totalDocs = rows.length;
  const scored: Array<T & { _score: number }> = [];

  for (const doc of tokenizedDocs) {
    let score = 0;
    let matchedTerms = 0;
    for (const qt of queryTokens) {
      const df = docFreq.get(qt) ?? 0;
      if (df === 0) continue;
      const idf = Math.log((totalDocs + 1) / (df + 0.5)) + 1;
      const exactTf = doc.tokenCounts.get(qt) ?? 0;
      if (exactTf > 0) {
        matchedTerms += 1;
        score += (1 + Math.log(exactTf)) * idf;
      } else {
        let prefixHits = 0;
        for (const [dt, cnt] of doc.tokenCounts.entries()) {
          if (dt.startsWith(qt)) prefixHits += cnt;
        }
        if (prefixHits > 0) {
          matchedTerms += 1;
          score += 0.75 * (1 + Math.log(prefixHits)) * idf;
        }
      }
    }
    if (matchedTerms === 0) continue;
    if (normalizedQuery.length > 0 && doc.rawLower.includes(normalizedQuery)) {
      score += 1.5;
    }
    if (matchedTerms === queryTokens.length) {
      score += 0.5;
    }
    scored.push({ ...doc.row, _score: Number(score.toFixed(6)) });
  }

  scored.sort((a, b) => {
    if (b._score !== a._score) return b._score - a._score;
    const ctA = typeof a._creationTime === "number" ? a._creationTime : 0;
    const ctB = typeof b._creationTime === "number" ? b._creationTime : 0;
    if (ctB !== ctA) return ctB - ctA;
    return String(a._id ?? "").localeCompare(String(b._id ?? ""));
  });

  return scored.slice(0, cappedLimit);
}

function validateIndexFilter(
  table: string,
  tableSnap: TableSnapshot | undefined,
  filter: Record<string, unknown> | undefined,
  allowedFilterFields: readonly string[] | undefined,
): Record<string, unknown> {
  if (!filter) return {};
  if (typeof filter !== "object" || Array.isArray(filter)) {
    throw new AndromedusError("invalid", "Search filter must be a plain JSON object.");
  }
  const validCols = new Map<string, string>([
    ["_id", "_id"],
    ["_creationtime", "_creationTime"],
  ]);
  if (tableSnap) {
    for (const col of tableSnap.columns) {
      validCols.set(col.name.toLowerCase(), col.name);
    }
  }
  const allowedSet =
    allowedFilterFields && allowedFilterFields.length > 0
      ? new Set(allowedFilterFields.map((f) => f.toLowerCase()))
      : null;

  const normalized: Record<string, unknown> = {};
  for (const [rawKey, rawVal] of Object.entries(filter)) {
    if (rawVal === undefined) continue;
    const lower = rawKey.toLowerCase();
    const canonical = validCols.get(lower);
    if (tableSnap && !canonical) {
      throw new AndromedusError(
        "invalid",
        `Filter references unknown column ${JSON.stringify(rawKey)} on table ${JSON.stringify(table)}.`,
      );
    }
    if (allowedSet && !allowedSet.has(lower)) {
      throw new AndromedusError(
        "invalid",
        `Filter field ${JSON.stringify(rawKey)} is not declared in index filterFields on table ${JSON.stringify(table)}.`,
      );
    }
    normalized[canonical ?? rawKey] = rawVal;
  }
  return normalized;
}

function scoreVectorCandidates(
  candidates: readonly Record<string, unknown>[],
  vectorField: string,
  dimensions: number,
  queryVector: readonly number[],
  metric: VectorMetric,
  limit: number,
  minScore?: number,
): Array<VectorSearchHit<Record<string, unknown>>> {
  const hits: Array<VectorSearchHit<Record<string, unknown>>> = [];
  for (const doc of candidates) {
    let rawVec: unknown = getFieldPath(doc, vectorField);
    if (typeof rawVec === "string") {
      try {
        rawVec = JSON.parse(rawVec);
      } catch {
        continue;
      }
    }
    if (!Array.isArray(rawVec) || rawVec.length !== dimensions) {
      continue;
    }
    let valid = true;
    for (let i = 0; i < rawVec.length; i++) {
      if (typeof rawVec[i] !== "number" || !Number.isFinite(rawVec[i])) {
        valid = false;
        break;
      }
    }
    if (!valid) continue;
    const score = computeVectorSimilarity(queryVector, rawVec as number[], metric);
    if (minScore !== undefined && score < minScore) continue;
    hits.push({
      _id: String(doc._id ?? ""),
      _score: score,
      doc,
    });
  }
  hits.sort((a, b) => {
    if (b._score !== a._score) return b._score - a._score;
    return a._id.localeCompare(b._id);
  });
  return hits.slice(0, limit);
}

class LocalBlobStore {
  private readonly blobsDir: string | null;
  private readonly memFiles = new Map<string, Uint8Array>();
  private readonly memParts = new Map<string, Uint8Array>();

  constructor(storagePath: string) {
    this.blobsDir = storagePath === ":memory:" ? null : join(dirname(storagePath), "blobs");
  }

  private assertSafeId(id: string, label: string): string {
    const clean = id.trim();
    if (!SAFE_BLOB_ID_RE.test(clean) || clean === "." || clean === "..") {
      throw new AndromedusError("invalid", `Invalid ${label} ${JSON.stringify(id)}.`);
    }
    return clean;
  }

  putFile(id: string, bytes: Uint8Array): void {
    const clean = this.assertSafeId(id, "storageId");
    const copy = new Uint8Array(bytes.byteLength);
    copy.set(bytes);
    if (this.blobsDir === null) {
      this.memFiles.set(clean, copy);
      return;
    }
    mkdirSync(this.blobsDir, { recursive: true });
    writeFileSync(join(this.blobsDir, clean), copy);
  }

  getFile(id: string): Uint8Array | null {
    const clean = this.assertSafeId(id, "storageId");
    if (this.blobsDir === null) {
      const found = this.memFiles.get(clean);
      if (!found) return null;
      const copy = new Uint8Array(found.byteLength);
      copy.set(found);
      return copy;
    }
    const filePath = join(this.blobsDir, clean);
    if (!existsSync(filePath)) return null;
    const buf = readFileSync(filePath);
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  deleteFile(id: string): void {
    const clean = this.assertSafeId(id, "storageId");
    if (this.blobsDir === null) {
      this.memFiles.delete(clean);
      return;
    }
    try {
      rmSync(join(this.blobsDir, clean), { force: true });
    } catch {
      // Ignore missing blob
    }
  }

  putPart(uploadId: string, partNumber: number, bytes: Uint8Array): void {
    const cleanUpload = this.assertSafeId(uploadId, "uploadId");
    const copy = new Uint8Array(bytes.byteLength);
    copy.set(bytes);
    if (this.blobsDir === null) {
      this.memParts.set(`${cleanUpload}:${partNumber}`, copy);
      return;
    }
    const partDir = join(this.blobsDir, ".parts", cleanUpload);
    mkdirSync(partDir, { recursive: true });
    writeFileSync(join(partDir, String(partNumber)), copy);
  }

  getPart(uploadId: string, partNumber: number): Uint8Array | null {
    const cleanUpload = this.assertSafeId(uploadId, "uploadId");
    if (this.blobsDir === null) {
      const found = this.memParts.get(`${cleanUpload}:${partNumber}`);
      if (!found) return null;
      const copy = new Uint8Array(found.byteLength);
      copy.set(found);
      return copy;
    }
    const partPath = join(this.blobsDir, ".parts", cleanUpload, String(partNumber));
    if (!existsSync(partPath)) return null;
    const buf = readFileSync(partPath);
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  deleteUploadParts(uploadId: string): void {
    const cleanUpload = this.assertSafeId(uploadId, "uploadId");
    if (this.blobsDir === null) {
      const prefix = `${cleanUpload}:`;
      for (const key of [...this.memParts.keys()]) {
        if (key.startsWith(prefix)) this.memParts.delete(key);
      }
      return;
    }
    try {
      rmSync(join(this.blobsDir, ".parts", cleanUpload), { recursive: true, force: true });
    } catch {
      // Ignore missing part dir
    }
  }
}

type DecodedQueryCursor =
  | { kind: "none" }
  | { kind: "offset"; offset: number }
  | {
      kind: "keyset";
      dir: "asc" | "desc";
      fields: string[];
      values: unknown[];
      id: string;
    };

function encodeKeysetQueryCursor(
  dir: "asc" | "desc",
  fields: readonly string[],
  row: Record<string, unknown>,
): string {
  const values = fields.map((field) => {
    const v = getFieldPath(row, field);
    return v === undefined ? null : v;
  });
  const id = typeof row._id === "string" ? row._id : String(row._id ?? "");
  return Buffer.from(
    JSON.stringify({ v: 2, dir, fields, values, id }),
    "utf8",
  ).toString("base64url");
}

function decodeQueryCursor(cursor: string | null | undefined): DecodedQueryCursor {
  if (!cursor) return { kind: "none" };
  try {
    const parsed = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8")) as {
      v?: unknown;
      dir?: unknown;
      fields?: unknown;
      values?: unknown;
      id?: unknown;
      offset?: unknown;
    };
    if (
      parsed?.v === 2 &&
      (parsed.dir === "asc" || parsed.dir === "desc") &&
      Array.isArray(parsed.fields) &&
      parsed.fields.every((f) => typeof f === "string") &&
      Array.isArray(parsed.values) &&
      parsed.values.length === parsed.fields.length &&
      typeof parsed.id === "string"
    ) {
      return {
        kind: "keyset",
        dir: parsed.dir,
        fields: parsed.fields,
        values: parsed.values,
        id: parsed.id,
      };
    }
    if (typeof parsed?.offset === "number" && Number.isInteger(parsed.offset) && parsed.offset >= 0) {
      return { kind: "offset", offset: parsed.offset };
    }
  } catch {
    // Fall through to error
  }
  throw new AndromedusError("invalid", `Invalid pagination cursor: ${JSON.stringify(cursor)}.`);
}

function validateQueryIndex(
  table: string,
  tableSnap: TableSnapshot | undefined,
  indexName: string,
): readonly string[] | null {
  if (indexName === "by_id") return ["_id"];
  if (indexName === "by_creation_time") return ["_creationTime"];
  if (!tableSnap) return null;
  const spec = tableSnap.indexes.find((idx) => idx.name === indexName);
  if (!spec) {
    throw new AndromedusError(
      "invalid",
      `Index "${indexName}" does not exist on table "${table}".`,
    );
  }
  return spec.fields;
}

function buildPrimarySortFields(
  explicitField: string | undefined,
  indexFields: readonly string[] | null,
): { primaryFields: string[]; tieBreakByIdAsc: boolean } {
  if (explicitField) {
    return {
      primaryFields: [explicitField],
      tieBreakByIdAsc: explicitField !== "_id",
    };
  }
  if (indexFields && indexFields.length > 0) {
    if (indexFields.length === 1 && indexFields[0] === "_id") {
      return { primaryFields: ["_id"], tieBreakByIdAsc: false };
    }
    const deduped: string[] = [];
    for (const field of indexFields) {
      if (!deduped.includes(field)) deduped.push(field);
    }
    if (!deduped.includes("_creationTime")) {
      deduped.push("_creationTime");
    }
    return {
      primaryFields: deduped,
      tieBreakByIdAsc: !deduped.includes("_id"),
    };
  }
  return {
    primaryFields: ["_creationTime"],
    tieBreakByIdAsc: true,
  };
}

function applyOrderAndPagination(
  docs: Record<string, unknown>[],
  plan: AppQueryPlan | undefined,
  indexFields: readonly string[] | null,
): AppQueryResult {
  const direction = plan?.order?.direction ?? "asc";
  const mult = direction === "desc" ? -1 : 1;
  const { primaryFields, tieBreakByIdAsc } = buildPrimarySortFields(
    plan?.order?.field,
    indexFields,
  );

  // Align strictly with client-side reactivity (`compareRowsByOrder`):
  // primary sort fields follow `direction`, while the deterministic `_id`
  // secondary tie-breaker is always ascending.
  const sorted = [...docs].sort((a, b) => {
    for (const field of primaryFields) {
      const cmp = compareSortValues(getFieldPath(a, field), getFieldPath(b, field));
      if (cmp !== 0) return cmp * mult;
    }
    if (tieBreakByIdAsc) {
      const idCmp = compareSortValues(a._id, b._id);
      if (idCmp !== 0) return idCmp;
    }
    return 0;
  });

  const totalCount = sorted.length;
  const decodedCursor = decodeQueryCursor(plan?.cursor);

  let remaining: Record<string, unknown>[];
  if (decodedCursor.kind === "none") {
    remaining = sorted;
  } else if (decodedCursor.kind === "offset") {
    remaining = sorted.slice(decodedCursor.offset);
  } else {
    if (
      decodedCursor.dir !== direction ||
      decodedCursor.fields.length !== primaryFields.length ||
      !decodedCursor.fields.every((field, idx) => field === primaryFields[idx])
    ) {
      throw new AndromedusError(
        "invalid",
        "Pagination cursor does not match the query's sort order.",
      );
    }
    remaining = sorted.filter((doc) => {
      for (let i = 0; i < primaryFields.length; i += 1) {
        const cmp = compareSortValues(
          getFieldPath(doc, primaryFields[i]!),
          decodedCursor.values[i],
        );
        if (cmp !== 0) return cmp * mult > 0;
      }
      if (tieBreakByIdAsc) {
        const idCmp = compareSortValues(doc._id, decodedCursor.id);
        if (idCmp !== 0) return idCmp > 0;
      }
      return false;
    });
  }

  if (plan?.limit !== undefined) {
    const limit = Math.floor(plan.limit);
    if (!Number.isFinite(limit) || limit < 0) {
      throw new AndromedusError("invalid", "Query limit must be a non-negative integer.");
    }
    if (limit === 0) {
      return {
        items: [],
        nextCursor: null,
        isDone: true,
        totalCount,
      };
    }
    const items = remaining.slice(0, limit);
    const hasMore = remaining.length > items.length;
    const isDone = !hasMore;
    const lastItem = items[items.length - 1];
    return {
      items,
      nextCursor:
        isDone || !lastItem
          ? null
          : encodeKeysetQueryCursor(direction, primaryFields, lastItem),
      isDone,
      totalCount,
    };
  }

  return {
    items: remaining,
    nextCursor: null,
    isDone: true,
    totalCount,
  };
}

type AppSqlTokenType = "word" | "ident" | "string" | "number" | "punct" | "semicolon";

interface AppSqlToken {
  type: AppSqlTokenType;
  value: string;
  start: number;
}

function tokenizeAppSql(sql: string): AppSqlToken[] {
  const tokens: AppSqlToken[] = [];
  let i = 0;
  const len = sql.length;

  while (i < len) {
    const ch = sql[i]!;
    const next = i + 1 < len ? sql[i + 1] : "";

    // Whitespace
    if (ch === " " || ch === "\t" || ch === "\n" || ch === "\r" || ch === "\f") {
      i += 1;
      continue;
    }

    // Line comment: -- ... \n
    if (ch === "-" && next === "-") {
      i += 2;
      while (i < len && sql[i] !== "\n") i += 1;
      continue;
    }

    // Block comment: /* ... */
    if (ch === "/" && next === "*") {
      i += 2;
      let closed = false;
      while (i + 1 < len) {
        if (sql[i] === "*" && sql[i + 1] === "/") {
          i += 2;
          closed = true;
          break;
        }
        i += 1;
      }
      if (!closed) {
        throw new AndromedusError("invalid", "Unterminated SQL block comment.");
      }
      continue;
    }

    // Single-quoted string literal ('...' with '' escapes)
    if (ch === "'") {
      const start = i;
      i += 1;
      let value = "";
      let closed = false;
      while (i < len) {
        if (sql[i] === "'") {
          if (sql[i + 1] === "'") {
            value += "'";
            i += 2;
            continue;
          }
          i += 1;
          closed = true;
          break;
        }
        value += sql[i];
        i += 1;
      }
      if (!closed) {
        throw new AndromedusError("invalid", "Unterminated SQL string literal.");
      }
      tokens.push({ type: "string", value, start });
      continue;
    }

    // Double-quoted ("..." with "" escapes) or backtick-quoted (`...` with `` escapes) identifier
    if (ch === '"' || ch === "`") {
      const start = i;
      const quote = ch;
      i += 1;
      let value = "";
      let closed = false;
      while (i < len) {
        if (sql[i] === quote) {
          if (sql[i + 1] === quote) {
            value += quote;
            i += 2;
            continue;
          }
          i += 1;
          closed = true;
          break;
        }
        value += sql[i];
        i += 1;
      }
      if (!closed) {
        throw new AndromedusError("invalid", "Unterminated quoted SQL identifier.");
      }
      tokens.push({ type: "ident", value, start });
      continue;
    }

    // Bracket-quoted identifier: [...]
    if (ch === "[") {
      const start = i;
      i += 1;
      let value = "";
      let closed = false;
      while (i < len) {
        if (sql[i] === "]") {
          i += 1;
          closed = true;
          break;
        }
        value += sql[i];
        i += 1;
      }
      if (!closed) {
        throw new AndromedusError("invalid", "Unterminated bracketed SQL identifier.");
      }
      tokens.push({ type: "ident", value, start });
      continue;
    }

    // Semicolon
    if (ch === ";") {
      tokens.push({ type: "semicolon", value: ";", start: i });
      i += 1;
      continue;
    }

    // Numeric literal
    if (ch >= "0" && ch <= "9") {
      const start = i;
      i += 1;
      while (i < len && /[0-9._eE+-]/.test(sql[i]!)) {
        if ((sql[i] === "+" || sql[i] === "-") && sql[i - 1] !== "e" && sql[i - 1] !== "E") {
          break;
        }
        i += 1;
      }
      tokens.push({ type: "number", value: sql.slice(start, i), start });
      continue;
    }

    // Unquoted word / keyword / identifier
    if ((ch >= "a" && ch <= "z") || (ch >= "A" && ch <= "Z") || ch === "_") {
      const start = i;
      i += 1;
      while (i < len && /[a-zA-Z0-9_$]/.test(sql[i]!)) i += 1;
      tokens.push({ type: "word", value: sql.slice(start, i), start });
      continue;
    }

    // Punctuation / operator
    tokens.push({ type: "punct", value: ch, start: i });
    i += 1;
  }

  return tokens;
}

const ADMIN_SQL_KEYWORDS = new Set([
  "PRAGMA",
  "ATTACH",
  "DETACH",
  "VACUUM",
  "REINDEX",
  "LOAD_EXTENSION",
  "ANALYZE",
  "EXPLAIN",
]);

const DDL_OR_TX_KEYWORDS = new Set([
  "CREATE",
  "DROP",
  "ALTER",
  "TRUNCATE",
  "TRIGGER",
  "BEGIN",
  "COMMIT",
  "ROLLBACK",
  "SAVEPOINT",
  "RELEASE",
]);

const FORBIDDEN_SQL_FUNCTIONS = new Set([
  "randomblob",
  "zeroblob",
  "load_extension",
  "fts3_tokenizer",
  "printf",
  "format",
]);

const INTERNAL_PREFIXES_ANYWHERE = [
  "dev_",
  "sqlite_",
  "_live_",
  "live_queue_",
  "live_workflow_",
  "pragma_",
] as const;

const FROM_EXPR_FUNCTIONS = new Set(["TRIM", "EXTRACT", "SUBSTRING"]);
const CONFLICT_MODIFIERS = new Set(["ABORT", "FAIL", "IGNORE", "REPLACE", "ROLLBACK"]);
const CLAUSE_STOP_WORDS = new Set([
  "WHERE",
  "JOIN",
  "INNER",
  "LEFT",
  "RIGHT",
  "FULL",
  "CROSS",
  "NATURAL",
  "ON",
  "USING",
  "GROUP",
  "ORDER",
  "HAVING",
  "LIMIT",
  "OFFSET",
  "UNION",
  "INTERSECT",
  "EXCEPT",
  "SET",
  "VALUES",
  "RETURNING",
  "WINDOW",
  "INDEXED",
  "NOT",
]);

function isSqlNameToken(tok: AppSqlToken | undefined): tok is AppSqlToken {
  return Boolean(tok && (tok.type === "word" || tok.type === "ident"));
}

function upperSqlWord(tok: AppSqlToken | undefined): string {
  return tok && tok.type === "word" ? tok.value.toUpperCase() : "";
}

function isInternalOrShadowTableName(name: string, knownTables: Set<string>): boolean {
  const lower = name.toLowerCase();
  if (lower.startsWith("_")) return true;
  for (const prefix of INTERNAL_PREFIXES_ANYWHERE) {
    if (lower.startsWith(prefix)) return true;
  }
  if (!knownTables.has(name)) {
    // Reject local FTS5 virtual tables (`fts_<table>_<index>`) and FTS shadow tables (`*_fts_*`, `*_fts`)
    if (lower.startsWith("fts_")) return true;
    if (/_fts(?:_(?:data|idx|content|docsize|config))?$/i.test(lower) || /_fts_/i.test(lower)) {
      return true;
    }
  }
  return false;
}

interface SqlCteDef {
  name: string;
  bodyStart: number;
  bodyEnd: number;
}

function collectSqlCteNames(tokens: AppSqlToken[]): {
  cteNames: Set<string>;
  cteDefs: SqlCteDef[];
  isRecursive: boolean;
  mainKeywordIndex: number;
} {
  const cteNames = new Set<string>();
  const cteDefs: SqlCteDef[] = [];
  if (upperSqlWord(tokens[0]) !== "WITH") {
    return { cteNames, cteDefs, isRecursive: false, mainKeywordIndex: 0 };
  }

  let i = 1;
  let isRecursive = false;
  if (upperSqlWord(tokens[i]) === "RECURSIVE") {
    isRecursive = true;
    i += 1;
  }

  while (i < tokens.length) {
    const nameTok = tokens[i];
    if (!isSqlNameToken(nameTok)) break;
    const cteLower = nameTok.value.toLowerCase();
    cteNames.add(cteLower);
    i += 1;

    if (tokens[i]?.type === "punct" && tokens[i]!.value === "(") {
      let depth = 1;
      i += 1;
      while (i < tokens.length && depth > 0) {
        if (tokens[i]?.type === "punct" && tokens[i]!.value === "(") depth += 1;
        else if (tokens[i]?.type === "punct" && tokens[i]!.value === ")") depth -= 1;
        i += 1;
      }
    }

    if (upperSqlWord(tokens[i]) !== "AS") break;
    i += 1;

    if (upperSqlWord(tokens[i]) === "NOT") i += 1;
    if (upperSqlWord(tokens[i]) === "MATERIALIZED") i += 1;

    let bodyStart = i;
    let bodyEnd = i;
    if (tokens[i]?.type === "punct" && tokens[i]!.value === "(") {
      bodyStart = i + 1;
      let depth = 1;
      i += 1;
      while (i < tokens.length && depth > 0) {
        if (tokens[i]?.type === "punct" && tokens[i]!.value === "(") depth += 1;
        else if (tokens[i]?.type === "punct" && tokens[i]!.value === ")") depth -= 1;
        i += 1;
      }
      bodyEnd = i - 1;
    }
    cteDefs.push({ name: cteLower, bodyStart, bodyEnd });

    if (tokens[i]?.type === "punct" && tokens[i]!.value === ",") {
      i += 1;
      continue;
    }
    break;
  }

  return { cteNames, cteDefs, isRecursive, mainKeywordIndex: i };
}

function analyzeAppSqlTables(tokens: AppSqlToken[]): {
  referenced: string[];
  readTables: string[];
  mutated: string[];
  forbiddenSchemaRefs: string[];
  forbiddenFunctionRefs: string[];
} {
  const { cteNames, cteDefs, isRecursive } = collectSqlCteNames(tokens);
  const referenced: string[] = [];
  const referencedSeen = new Set<string>();
  const readTables: string[] = [];
  const readTablesSeen = new Set<string>();
  const mutated: string[] = [];
  const mutatedSeen = new Set<string>();
  const forbiddenSchemaRefs: string[] = [];
  const forbiddenFunctionRefs: string[] = [];

  const isVisibleCteAt = (lower: string, tokIdx: number): boolean => {
    if (!cteNames.has(lower)) return false;
    // Check if tokIdx lies inside a CTE definition body: a non-recursive CTE cannot shadow
    // a real table of the same name inside its own definition, nor can later CTEs shadow earlier ones.
    for (let k = 0; k < cteDefs.length; k++) {
      const def = cteDefs[k]!;
      if (tokIdx >= def.bodyStart && tokIdx <= def.bodyEnd) {
        if (def.name === lower) return isRecursive;
        // Only CTEs declared strictly earlier (or recursive) are visible here
        for (let p = 0; p < k; p++) {
          if (cteDefs[p]!.name === lower) return true;
        }
        return false;
      }
    }
    return true;
  };

  const addRef = (name: string, isWrite: boolean, isSchemaQualified = false, tokIdx = Number.MAX_SAFE_INTEGER) => {
    const lower = name.toLowerCase();
    if (!isWrite && !isSchemaQualified && isVisibleCteAt(lower, tokIdx)) return;
    if (!referencedSeen.has(lower)) {
      referencedSeen.add(lower);
      referenced.push(name);
    }
    if (isWrite) {
      if (!mutatedSeen.has(lower)) {
        mutatedSeen.add(lower);
        mutated.push(name);
      }
    } else if (!readTablesSeen.has(lower)) {
      readTablesSeen.add(lower);
      readTables.push(name);
    }
  };

  const findMatchingCloseParen = (openIdx: number, limit: number): number => {
    let depth = 1;
    let cursor = openIdx + 1;
    while (cursor < limit && depth > 0) {
      const t = tokens[cursor]!;
      if (t.type === "punct" && t.value === "(") depth += 1;
      else if (t.type === "punct" && t.value === ")") {
        depth -= 1;
        if (depth === 0) return cursor;
      }
      cursor += 1;
    }
    return limit;
  };

  const skipOptionalAliasAndIndexHint = (idx: number, limit: number): number => {
    let cursor = idx;
    if (cursor < limit) {
      if (upperSqlWord(tokens[cursor]) === "AS" && cursor + 1 < limit && isSqlNameToken(tokens[cursor + 1])) {
        cursor += 2;
      } else {
        const next = tokens[cursor];
        if (next && next.type === "ident") {
          cursor += 1;
        } else if (next && next.type === "word" && !CLAUSE_STOP_WORDS.has(next.value.toUpperCase())) {
          cursor += 1;
        }
      }
    }
    // Skip optional SQLite `INDEXED BY <index-name>` or `NOT INDEXED`
    if (
      cursor + 2 < limit &&
      upperSqlWord(tokens[cursor]) === "INDEXED" &&
      upperSqlWord(tokens[cursor + 1]) === "BY" &&
      isSqlNameToken(tokens[cursor + 2])
    ) {
      cursor += 3;
    } else if (
      cursor + 1 < limit &&
      upperSqlWord(tokens[cursor]) === "NOT" &&
      upperSqlWord(tokens[cursor + 1]) === "INDEXED"
    ) {
      cursor += 2;
    }
    return cursor;
  };

  const readTableTarget = (idx: number, limit: number, isWrite: boolean): number => {
    if (idx >= limit) return idx;
    const tok = tokens[idx];
    if (!tok) return idx;

    // Parenthesized subquery OR parenthesized table/join list: `FROM (SELECT ...)` or `FROM (todos)` / `FROM (todos, other)`
    if (!isWrite && tok.type === "punct" && tok.value === "(") {
      const closeIdx = findMatchingCloseParen(idx, limit);
      const innerStart = idx + 1;
      const firstInner = upperSqlWord(tokens[innerStart]);
      if (firstInner === "SELECT" || firstInner === "WITH" || firstInner === "VALUES") {
        scanRange(innerStart, closeIdx);
      } else {
        // Parenthesized table-or-subquery / join-clause (e.g. `FROM (todos)`, `FROM ((todos))`, `FROM (a, b)`, `FROM (a JOIN b ON ...)`)
        parseFromSourceList(innerStart, closeIdx, false);
        scanRange(innerStart, closeIdx);
      }
      return closeIdx < limit ? closeIdx + 1 : limit;
    }

    if (!isSqlNameToken(tok)) return idx;

    // Table-valued function in FROM/JOIN (e.g. json_each(...) or pragma_table_info(...))
    if (!isWrite && idx + 1 < limit && tokens[idx + 1]?.type === "punct" && tokens[idx + 1]!.value === "(") {
      const fnLower = tok.value.toLowerCase();
      if (fnLower.startsWith("pragma_") || fnLower.startsWith("sqlite_") || FORBIDDEN_SQL_FUNCTIONS.has(fnLower)) {
        forbiddenFunctionRefs.push(tok.value);
      }
      const closeIdx = findMatchingCloseParen(idx + 1, limit);
      scanRange(idx + 2, closeIdx);
      return closeIdx < limit ? closeIdx + 1 : limit;
    }

    // Schema-qualified: schema.table
    if (
      idx + 2 < limit &&
      tokens[idx + 1]?.type === "punct" &&
      tokens[idx + 1]!.value === "." &&
      isSqlNameToken(tokens[idx + 2])
    ) {
      const schemaName = tok.value;
      const tableName = tokens[idx + 2]!.value;
      if (schemaName.toLowerCase() !== "main") {
        forbiddenSchemaRefs.push(`${schemaName}.${tableName}`);
      }
      addRef(tableName, isWrite, true, idx);
      return idx + 3;
    }

    addRef(tok.value, isWrite, false, idx);
    return idx + 1;
  };

  const parseFromSourceList = (startIdx: number, endIdx: number, isDeleteFrom: boolean): number => {
    let cursor = startIdx;
    while (cursor < endIdx) {
      const nextCursor = readTableTarget(cursor, endIdx, isDeleteFrom);
      if (nextCursor === cursor) break;
      cursor = skipOptionalAliasAndIndexHint(nextCursor, endIdx);
      if (cursor < endIdx && tokens[cursor]?.type === "punct" && tokens[cursor]!.value === ",") {
        cursor += 1;
        continue;
      }
      break;
    }
    return cursor;
  };

  const scanRange = (startIdx: number, endIdx: number): void => {
    const parenIsFromExprFunc: boolean[] = [];

    for (let i = startIdx; i < endIdx; i++) {
      const tok = tokens[i]!;

      if (tok.type === "punct" && tok.value === "(") {
        const prevW = i > startIdx ? upperSqlWord(tokens[i - 1]) : "";
        parenIsFromExprFunc.push(FROM_EXPR_FUNCTIONS.has(prevW));
        continue;
      }
      if (tok.type === "punct" && tok.value === ")") {
        parenIsFromExprFunc.pop();
        continue;
      }

      if (tok.type !== "word") continue;
      const upper = tok.value.toUpperCase();

      if (upper === "FROM") {
        if (parenIsFromExprFunc.length > 0 && parenIsFromExprFunc[parenIsFromExprFunc.length - 1]) {
          continue;
        }
        const isDeleteFrom = i > startIdx && upperSqlWord(tokens[i - 1]) === "DELETE";
        const nextIdx = parseFromSourceList(i + 1, endIdx, isDeleteFrom);
        i = Math.max(i, nextIdx - 1);
        continue;
      }

      if (upper === "JOIN") {
        const nextCursor = readTableTarget(i + 1, endIdx, false);
        if (nextCursor > i + 1) {
          const afterAlias = skipOptionalAliasAndIndexHint(nextCursor, endIdx);
          i = afterAlias - 1;
        }
        continue;
      }

      if (upper === "INTO") {
        const prev1 = i > startIdx ? upperSqlWord(tokens[i - 1]) : "";
        const prev3 = i - 3 >= startIdx ? upperSqlWord(tokens[i - 3]) : "";
        const isInsertInto =
          prev1 === "INSERT" ||
          prev1 === "REPLACE" ||
          (CONFLICT_MODIFIERS.has(prev1) && i - 2 >= startIdx && upperSqlWord(tokens[i - 2]) === "OR" && prev3 === "INSERT");
        if (isInsertInto) {
          const nextCursor = readTableTarget(i + 1, endIdx, true);
          if (nextCursor > i + 1) {
            i = nextCursor - 1;
          }
        }
        continue;
      }

      if (upper === "UPDATE") {
        const prev = i > startIdx ? upperSqlWord(tokens[i - 1]) : "";
        if (prev === "DO" || prev === "ON" || prev === "FOR") {
          continue;
        }
        let cursor = i + 1;
        if (
          cursor + 1 < endIdx &&
          upperSqlWord(tokens[cursor]) === "OR" &&
          CONFLICT_MODIFIERS.has(upperSqlWord(tokens[cursor + 1]))
        ) {
          cursor += 2;
        }
        const nextCursor = readTableTarget(cursor, endIdx, true);
        if (nextCursor > cursor) {
          i = nextCursor - 1;
        }
        continue;
      }
    }
  };

  scanRange(0, tokens.length);
  return { referenced, readTables, mutated, forbiddenSchemaRefs, forbiddenFunctionRefs };
}

export function isReadOnlyAppSql(sql: string): boolean {
  if (typeof sql !== "string" || !sql.trim()) return false;
  let rawTokens: AppSqlToken[];
  try {
    rawTokens = tokenizeAppSql(sql);
  } catch {
    return false;
  }
  if (rawTokens.length === 0) return false;
  const last = rawTokens[rawTokens.length - 1]!;
  const tokens = last.type === "semicolon" ? rawTokens.slice(0, -1) : rawTokens;
  if (tokens.length === 0) return false;
  const first = upperSqlWord(tokens[0]);
  if (first !== "SELECT" && first !== "WITH") return false;
  if (first === "WITH") {
    const { mainKeywordIndex } = collectSqlCteNames(tokens);
    if (upperSqlWord(tokens[mainKeywordIndex]) !== "SELECT") return false;
  }
  for (let i = 0; i < tokens.length; i++) {
    const w = upperSqlWord(tokens[i]);
    if (
      w === "INSERT" ||
      w === "UPDATE" ||
      w === "DELETE" ||
      w === "UPSERT" ||
      (w === "REPLACE" && upperSqlWord(tokens[i + 1]) === "INTO")
    ) {
      return false;
    }
  }
  return true;
}

function validateAndAnalyzeAppSql(
  rawSql: string,
  mode: "query" | "mutate",
  knownTables: Set<string>,
): { sql: string; tables: string[]; hasReturning: boolean } {
  if (typeof rawSql !== "string" || rawSql.trim().length === 0) {
    throw new AndromedusError("invalid", "SQL statement must be a non-empty string.");
  }

  const trimmed = rawSql.trim();
  const rawTokens = tokenizeAppSql(trimmed);
  if (rawTokens.length === 0) {
    throw new AndromedusError("invalid", "SQL statement must be a non-empty string.");
  }

  // Reject any semicolon except a single trailing one
  for (let i = 0; i < rawTokens.length; i++) {
    if (rawTokens[i]!.type === "semicolon" && i !== rawTokens.length - 1) {
      throw new AndromedusError("forbidden", "Multiple SQL statements are not allowed.", { status: 403 });
    }
  }

  const lastToken = rawTokens[rawTokens.length - 1]!;
  const hasTrailingSemicolon = lastToken.type === "semicolon";
  const tokens = hasTrailingSemicolon ? rawTokens.slice(0, -1) : rawTokens;
  if (tokens.length === 0) {
    throw new AndromedusError("invalid", "SQL statement must be a non-empty string.");
  }

  const cleanSql = hasTrailingSemicolon ? trimmed.slice(0, lastToken.start).trim() : trimmed;

  // Token-level checks: admin/DDL/TX keywords, forbidden functions, internal prefixes
  let hasReturning = false;
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;
    if (tok.type === "word") {
      const upper = tok.value.toUpperCase();
      if (ADMIN_SQL_KEYWORDS.has(upper)) {
        throw new AndromedusError(
          "forbidden",
          "Administrative SQL statements (PRAGMA/ATTACH/VACUUM) are not allowed.",
          { status: 403 },
        );
      }
      if (DDL_OR_TX_KEYWORDS.has(upper)) {
        throw new AndromedusError(
          "forbidden",
          "DDL and explicit transaction statements are not allowed in app SQL.",
          { status: 403 },
        );
      }
      if (upper === "RETURNING") {
        hasReturning = true;
      }
    }
    if (tok.type === "word" || tok.type === "ident") {
      const lower = tok.value.toLowerCase();
      const nextTok = tokens[i + 1];
      if (nextTok?.type === "punct" && nextTok.value === "(") {
        if (FORBIDDEN_SQL_FUNCTIONS.has(lower) || lower.startsWith("pragma_") || lower.startsWith("sqlite_")) {
          throw new AndromedusError(
            "forbidden",
            `SQL function ${JSON.stringify(tok.value)} is not allowed in app SQL.`,
            { status: 403 },
          );
        }
      }
      for (const prefix of INTERNAL_PREFIXES_ANYWHERE) {
        if (lower.startsWith(prefix)) {
          throw new AndromedusError(
            "forbidden",
            `Access to internal system object ${JSON.stringify(tok.value)} is not allowed.`,
            { status: 403 },
          );
        }
      }
    }
  }

  const firstWord = upperSqlWord(tokens[0]);
  const { mainKeywordIndex } = collectSqlCteNames(tokens);
  const mainKeyword = upperSqlWord(tokens[mainKeywordIndex]);

  if (mode === "query") {
    if (firstWord !== "SELECT" && firstWord !== "WITH") {
      throw new AndromedusError("forbidden", "Read-only SQL queries must start with SELECT or WITH.", {
        status: 403,
      });
    }
    if (firstWord === "WITH" && mainKeyword !== "SELECT") {
      throw new AndromedusError("forbidden", "Read-only WITH queries must execute a SELECT statement.", {
        status: 403,
      });
    }
    for (let i = 0; i < tokens.length; i++) {
      const upper = upperSqlWord(tokens[i]);
      if (
        upper === "INSERT" ||
        upper === "UPDATE" ||
        upper === "DELETE" ||
        upper === "UPSERT" ||
        (upper === "REPLACE" && upperSqlWord(tokens[i + 1]) === "INTO")
      ) {
        throw new AndromedusError("forbidden", "Write statements are not allowed in read-only SQL queries.", {
          status: 403,
        });
      }
    }
  } else {
    const allowedWrite = new Set(["INSERT", "UPDATE", "DELETE", "REPLACE", "WITH"]);
    if (!allowedWrite.has(firstWord)) {
      throw new AndromedusError(
        "forbidden",
        "SQL mutations must start with INSERT, UPDATE, DELETE, REPLACE, or WITH.",
        { status: 403 },
      );
    }
    if (firstWord === "WITH" && !allowedWrite.has(mainKeyword)) {
      throw new AndromedusError(
        "forbidden",
        "SQL WITH mutations must execute INSERT, UPDATE, DELETE, or REPLACE.",
        { status: 403 },
      );
    }
  }

  const analysis = analyzeAppSqlTables(tokens);

  if (analysis.forbiddenSchemaRefs.length > 0) {
    throw new AndromedusError(
      "forbidden",
      `Access to non-main schema reference ${JSON.stringify(analysis.forbiddenSchemaRefs[0])} is not allowed.`,
      { status: 403 },
    );
  }
  if (analysis.forbiddenFunctionRefs.length > 0) {
    throw new AndromedusError(
      "forbidden",
      `Access to internal SQLite function ${JSON.stringify(analysis.forbiddenFunctionRefs[0])} is not allowed.`,
      { status: 403 },
    );
  }

  for (const name of analysis.referenced) {
    if (isInternalOrShadowTableName(name, knownTables)) {
      throw new AndromedusError(
        "forbidden",
        `Access to internal or shadow table "${name}" is not allowed.`,
        { status: 403 },
      );
    }
  }

  if (mode === "mutate" && (mainKeyword === "INSERT" || mainKeyword === "REPLACE")) {
    const readSet = new Set(analysis.readTables.map((t) => t.toLowerCase()));
    for (const written of analysis.mutated) {
      if (readSet.has(written.toLowerCase())) {
        throw new AndromedusError(
          "forbidden",
          `Self-referential INSERT/REPLACE ... SELECT on table "${written}" is not allowed.`,
          { status: 403 },
        );
      }
    }
  }

  const targetList = mode === "query" ? analysis.readTables : analysis.mutated;
  const foundTables = new Set<string>();
  for (const name of targetList) {
    if (knownTables.size === 0 || knownTables.has(name)) {
      foundTables.add(name);
    }
  }

  return {
    sql: cleanSql,
    tables: [...foundTables].sort(),
    hasReturning,
  };
}

const ALLOWED_AGGREGATE_KEYS = new Set(["count", "sum", "avg", "min", "max"]);

function validateAggregateSpec(
  spec: AggregateSpec<Record<string, unknown>>,
  table: string,
  tableSnap: TableSnapshot | undefined,
): {
  colMap: Map<string, ColumnSnapshot>;
  ops: {
    count?: true;
    sum?: string;
    avg?: string;
    min?: string;
    max?: string;
  };
} {
  if (!spec || typeof spec !== "object" || Array.isArray(spec)) {
    throw new AndromedusError("invalid", "Expected an aggregate spec.");
  }
  for (const k of Object.keys(spec)) {
    if (!ALLOWED_AGGREGATE_KEYS.has(k)) {
      throw new AndromedusError("invalid", `Invalid aggregate operation: ${k}`);
    }
  }

  const colMap = new Map<string, ColumnSnapshot>();
  if (tableSnap) {
    for (const col of tableSnap.columns) {
      colMap.set(col.name, col);
    }
  }

  const resolveColumnType = (field: string, op: string): "INTEGER" | "REAL" | "TEXT" | "BOOLEAN" | "JSON" | null => {
    if (field === "_id") return "TEXT";
    if (field === "_creationTime") return "REAL";
    const col = colMap.get(field);
    if (col) return col.sqlType;
    if (tableSnap) {
      throw new AndromedusError("invalid", `${op}() references unknown column "${field}" on table "${table}".`);
    }
    return null;
  };

  const ops: { count?: true; sum?: string; avg?: string; min?: string; max?: string } = {};
  let hasOp = false;

  if (spec.count !== undefined) {
    if (spec.count !== true) throw new AndromedusError("invalid", "Invalid count aggregate.");
    ops.count = true;
    hasOp = true;
  }
  if (spec.sum !== undefined) {
    if (typeof spec.sum !== "string" || !spec.sum) throw new AndromedusError("invalid", "Invalid sum field.");
    const sqlType = resolveColumnType(spec.sum, "sum");
    if (sqlType !== null && sqlType !== "INTEGER" && sqlType !== "REAL") {
      throw new AndromedusError("invalid", "sum() requires a numeric column.");
    }
    ops.sum = spec.sum;
    hasOp = true;
  }
  if (spec.avg !== undefined) {
    if (typeof spec.avg !== "string" || !spec.avg) throw new AndromedusError("invalid", "Invalid avg field.");
    const sqlType = resolveColumnType(spec.avg, "avg");
    if (sqlType !== null && sqlType !== "INTEGER" && sqlType !== "REAL") {
      throw new AndromedusError("invalid", "avg() requires a numeric column.");
    }
    ops.avg = spec.avg;
    hasOp = true;
  }
  if (spec.min !== undefined) {
    if (typeof spec.min !== "string" || !spec.min) throw new AndromedusError("invalid", "Invalid min field.");
    const sqlType = resolveColumnType(spec.min, "min");
    if (sqlType !== null && sqlType !== "INTEGER" && sqlType !== "REAL" && sqlType !== "TEXT") {
      throw new AndromedusError("invalid", "min() requires a numeric or text column.");
    }
    ops.min = spec.min;
    hasOp = true;
  }
  if (spec.max !== undefined) {
    if (typeof spec.max !== "string" || !spec.max) throw new AndromedusError("invalid", "Invalid max field.");
    const sqlType = resolveColumnType(spec.max, "max");
    if (sqlType !== null && sqlType !== "INTEGER" && sqlType !== "REAL" && sqlType !== "TEXT") {
      throw new AndromedusError("invalid", "max() requires a numeric or text column.");
    }
    ops.max = spec.max;
    hasOp = true;
  }

  if (!hasOp) {
    throw new AndromedusError("invalid", "Aggregate requires at least one operation.");
  }

  return { colMap, ops };
}

export function computeJsAggregate(
  rows: readonly Record<string, unknown>[],
  spec: AggregateSpec<Record<string, unknown>>,
  table = "",
  tableSnap?: TableSnapshot,
): AggregateResult {
  const { ops } = validateAggregateSpec(spec, table, tableSnap);
  const out: AggregateResult = {};

  if (ops.count) {
    out.count = rows.length;
  }
  if (ops.sum !== undefined) {
    let total = 0;
    let cnt = 0;
    for (const row of rows) {
      const val = getFieldPath(row, ops.sum);
      if (typeof val === "number" && Number.isFinite(val)) {
        total += val;
        cnt += 1;
      }
    }
    out.sum = cnt > 0 ? total : null;
  }
  if (ops.avg !== undefined) {
    let total = 0;
    let cnt = 0;
    for (const row of rows) {
      const val = getFieldPath(row, ops.avg);
      if (typeof val === "number" && Number.isFinite(val)) {
        total += val;
        cnt += 1;
      }
    }
    out.avg = cnt > 0 ? total / cnt : null;
  }
  if (ops.min !== undefined) {
    let best: number | string | null = null;
    for (const row of rows) {
      const val = getFieldPath(row, ops.min);
      if (typeof val === "number" || typeof val === "string") {
        if (best === null || val < best) best = val;
      }
    }
    out.min = best;
  }
  if (ops.max !== undefined) {
    let best: number | string | null = null;
    for (const row of rows) {
      const val = getFieldPath(row, ops.max);
      if (typeof val === "number" || typeof val === "string") {
        if (best === null || val > best) best = val;
      }
    }
    out.max = best;
  }

  return out;
}

function tryCompileFilterToSql(
  expr: FilterExpression,
  colMap: Map<string, ColumnSnapshot>,
  params: unknown[],
): string | null {
  const isPushableCol = (field: string): boolean => {
    if (field === "_id" || field === "_creationTime") return true;
    const col = colMap.get(field);
    return Boolean(col && col.sqlType !== "JSON");
  };

  if (expr.type === "and") {
    if (expr.clauses.length === 0) return "1";
    const compiled: string[] = [];
    for (const c of expr.clauses) {
      const sub = tryCompileFilterToSql(c, colMap, params);
      if (sub === null) return null;
      compiled.push(`(${sub})`);
    }
    return compiled.join(" AND ");
  }

  if (expr.type === "isNull" && expr.expr.type === "field" && isPushableCol(expr.expr.path)) {
    return `${quoteSqlIdent(expr.expr.path)} IS NULL`;
  }

  if (expr.type === "isNotNull" && expr.expr.type === "field" && isPushableCol(expr.expr.path)) {
    return `${quoteSqlIdent(expr.expr.path)} IS NOT NULL`;
  }

  if (
    (expr.type === "eq" || expr.type === "gt" || expr.type === "gte" || expr.type === "lt" || expr.type === "lte") &&
    expr.left.type === "field" &&
    expr.right.type === "literal" &&
    isPushableCol(expr.left.path)
  ) {
    const field = expr.left.path;
    const val = expr.right.value;
    if (expr.type === "eq") {
      if (val === null || val === undefined) {
        return `${quoteSqlIdent(field)} IS NULL`;
      }
      params.push(serializeColumnValue(val, colMap.get(field)));
      return `${quoteSqlIdent(field)} = ?`;
    }
    if (val === null || val === undefined) {
      return "0";
    }
    const op = expr.type === "gt" ? ">" : expr.type === "gte" ? ">=" : expr.type === "lt" ? "<" : "<=";
    params.push(serializeColumnValue(val, colMap.get(field)));
    return `${quoteSqlIdent(field)} ${op} ?`;
  }

  return null;
}

function mapSqliteConstraintError(err: unknown, table: string): never {
  const msg = err instanceof Error ? err.message : String(err);
  if (/UNIQUE constraint failed/i.test(msg)) {
    throw new AndromedusError("conflict", `Unique constraint violation on table "${table}": ${msg}`, {
      status: 409,
    });
  }
  if (/NOT NULL constraint failed/i.test(msg)) {
    throw new AndromedusError("invalid", `Missing required column on table "${table}": ${msg}`, {
      status: 400,
    });
  }
  if (/no such table/i.test(msg)) {
    throw new AndromedusError("not_found", `Table "${table}" does not exist.`, {
      status: 404,
    });
  }
  throw err instanceof AndromedusError
    ? err
    : new AndromedusError("invalid", msg, { status: 400 });
}

class SqliteDevStorage implements DevStorage {
  readonly backend: "bun:sqlite" | "node:sqlite";
  readonly path: string;
  private readonly db: SqlDatabaseLike;
  private readonly blobs: LocalBlobStore;
  private closed = false;
  private cachedSchema: { version: number; snapshot: SchemaSnapshot | null; updatedAt: number | null } | null = null;
  private readonly txLocal = new AsyncLocalStorage<boolean>();
  private txQueue: Promise<void> = Promise.resolve();
  private txSavepointSeq = 0;

  constructor(db: SqlDatabaseLike, backend: "bun:sqlite" | "node:sqlite", path: string) {
    this.db = db;
    this.backend = backend;
    this.path = path;
    this.blobs = new LocalBlobStore(path);
    this.initSchema();
  }

  private all<T>(sql: string, ...params: unknown[]): T[] {
    return this.db.prepare(sql).all(...normalizeSqlParams(params)) as T[];
  }

  private run(sql: string, ...params: unknown[]): unknown {
    return this.db.prepare(sql).run(...normalizeSqlParams(params));
  }

  private initSchema(): void {
    if (this.path !== ":memory:") {
      try {
        this.db.exec("PRAGMA journal_mode = WAL;");
        this.db.exec("PRAGMA synchronous = NORMAL;");
      } catch {
        // Ignore if pragma unsupported
      }
    }

    this.db.exec(`
      CREATE TABLE IF NOT EXISTS dev_topic_seq (
        hub TEXT NOT NULL,
        topic TEXT NOT NULL,
        seq INTEGER NOT NULL,
        PRIMARY KEY (hub, topic)
      );

      CREATE TABLE IF NOT EXISTS dev_events (
        hub TEXT NOT NULL,
        topic TEXT NOT NULL,
        seq INTEGER NOT NULL,
        kind TEXT NOT NULL,
        event TEXT NOT NULL,
        payload TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (hub, topic, seq)
      );

      CREATE TABLE IF NOT EXISTS dev_kv (
        hub TEXT NOT NULL,
        key TEXT NOT NULL,
        value TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 1,
        expires_at INTEGER,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (hub, key)
      );

      CREATE TABLE IF NOT EXISTS dev_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        hub TEXT NOT NULL,
        key TEXT NOT NULL,
        item TEXT NOT NULL,
        ts INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS dev_logs_hub_key_id ON dev_logs(hub, key, id);

      CREATE TABLE IF NOT EXISTS dev_compute_jobs (
        project TEXT NOT NULL,
        id TEXT NOT NULL,
        record TEXT NOT NULL,
        PRIMARY KEY (project, id)
      );

      CREATE TABLE IF NOT EXISTS dev_jobs (
        hub TEXT NOT NULL,
        id TEXT NOT NULL,
        name TEXT NOT NULL,
        payload TEXT NOT NULL,
        run_at INTEGER NOT NULL,
        status TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL DEFAULT 3,
        backoff_ms INTEGER NOT NULL DEFAULT 1000,
        interval_ms INTEGER,
        cron_expr TEXT,
        webhook_url TEXT,
        webhook_headers TEXT,
        last_error TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (hub, id)
      );
      CREATE INDEX IF NOT EXISTS dev_jobs_status_run_at ON dev_jobs(status, run_at);

      CREATE TABLE IF NOT EXISTS dev_queue_messages (
        hub TEXT NOT NULL,
        id TEXT NOT NULL,
        queue TEXT NOT NULL,
        body TEXT NOT NULL,
        status TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 3,
        available_at INTEGER NOT NULL,
        locked_until INTEGER,
        idempotency_key TEXT,
        webhook_url TEXT,
        last_error TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (hub, id)
      );
      CREATE UNIQUE INDEX IF NOT EXISTS dev_queue_messages_idem
        ON dev_queue_messages(hub, queue, idempotency_key)
        WHERE idempotency_key IS NOT NULL;
      CREATE INDEX IF NOT EXISTS dev_queue_messages_status_avail
        ON dev_queue_messages(status, available_at);

      CREATE TABLE IF NOT EXISTS dev_queue_dlq (
        hub TEXT NOT NULL,
        id TEXT NOT NULL,
        queue TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        last_error TEXT,
        webhook_url TEXT,
        original_created_at INTEGER NOT NULL,
        dead_lettered_at INTEGER NOT NULL,
        PRIMARY KEY (hub, id)
      );
      CREATE INDEX IF NOT EXISTS dev_queue_dlq_hub_queue
        ON dev_queue_dlq(hub, queue, dead_lettered_at);

      CREATE TABLE IF NOT EXISTS dev_workflow_instances (
        hub TEXT NOT NULL,
        id TEXT NOT NULL,
        name TEXT NOT NULL,
        status TEXT NOT NULL,
        params TEXT NOT NULL,
        output TEXT,
        error TEXT,
        wake_at INTEGER,
        waiting_event_type TEXT,
        waiting_step_name TEXT,
        waiting_timeout_at INTEGER,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        completed_at INTEGER,
        PRIMARY KEY (hub, id)
      );

      CREATE TABLE IF NOT EXISTS dev_workflow_steps (
        hub TEXT NOT NULL,
        instance_id TEXT NOT NULL,
        step_name TEXT NOT NULL,
        kind TEXT NOT NULL,
        status TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        output TEXT,
        error TEXT,
        started_at INTEGER NOT NULL,
        completed_at INTEGER,
        duration_ms INTEGER,
        PRIMARY KEY (hub, instance_id, step_name)
      );

      CREATE TABLE IF NOT EXISTS dev_workflow_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        hub TEXT NOT NULL,
        instance_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        payload TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        consumed_at INTEGER
      );
      CREATE INDEX IF NOT EXISTS dev_workflow_events_lookup
        ON dev_workflow_events(hub, instance_id, event_type, consumed_at, id);

      CREATE TABLE IF NOT EXISTS dev_app_schema (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        version INTEGER NOT NULL,
        snapshot TEXT NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS dev_app_manifest (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        version TEXT NOT NULL,
        manifest TEXT NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS dev_change_log (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        table_name TEXT NOT NULL,
        op TEXT NOT NULL,
        row_id TEXT NOT NULL,
        before_json TEXT,
        after_json TEXT,
        source TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS dev_change_log_table_seq
        ON dev_change_log(table_name, seq);

      CREATE TABLE IF NOT EXISTS dev_cdc_cursors (
        source TEXT PRIMARY KEY,
        cursor TEXT,
        last_idempotency_key TEXT,
        last_seq INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS dev_cdc_dedup (
        idempotency_key TEXT PRIMARY KEY,
        commit_seq INTEGER NOT NULL,
        created_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS dev_schema_history (
        version INTEGER PRIMARY KEY,
        applied_at INTEGER NOT NULL,
        level TEXT NOT NULL,
        statements_json TEXT NOT NULL,
        warnings_json TEXT NOT NULL,
        snapshot_json TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS dev_snapshots (
        id TEXT PRIMARY KEY,
        label TEXT,
        schema_version INTEGER NOT NULL,
        table_count INTEGER NOT NULL,
        row_count INTEGER NOT NULL,
        size_bytes INTEGER NOT NULL,
        payload_json TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS dev_snapshots_created_at
        ON dev_snapshots(created_at);

      CREATE TABLE IF NOT EXISTS dev_storage_files (
        id TEXT PRIMARY KEY,
        content_type TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        access TEXT NOT NULL,
        metadata_json TEXT,
        owner_id TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS dev_storage_files_created_at
        ON dev_storage_files(created_at);

      CREATE TABLE IF NOT EXISTS dev_storage_multiparts (
        upload_id TEXT PRIMARY KEY,
        content_type TEXT NOT NULL,
        access TEXT NOT NULL,
        metadata_json TEXT,
        owner_id TEXT,
        expires_at INTEGER NOT NULL,
        created_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS dev_storage_multipart_parts (
        upload_id TEXT NOT NULL,
        part_number INTEGER NOT NULL,
        etag TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        PRIMARY KEY (upload_id, part_number)
      );
    `);
  }

  appendEvent(
    hub: string,
    topic: string,
    kind: "delta" | "invalidate",
    event: string,
    payloadJson: string,
    ts: number,
    maxRing: number,
  ): number {
    this.run(
      `INSERT INTO dev_topic_seq (hub, topic, seq) VALUES (?, ?, 1)
       ON CONFLICT(hub, topic) DO UPDATE SET seq = dev_topic_seq.seq + 1`,
      hub,
      topic,
    );
    const seqRow = this.all<{ seq: number }>(
      `SELECT seq FROM dev_topic_seq WHERE hub = ? AND topic = ?`,
      hub,
      topic,
    )[0];
    const seq = Number(seqRow?.seq ?? 1);
    this.run(
      `INSERT INTO dev_events (hub, topic, seq, kind, event, payload, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
      hub,
      topic,
      seq,
      kind,
      event,
      payloadJson,
      ts,
    );
    const ringCap = Math.max(1, Math.floor(maxRing));
    const cutoff = seq - ringCap;
    if (cutoff > 0) {
      this.run(`DELETE FROM dev_events WHERE hub = ? AND topic = ? AND seq <= ?`, hub, topic, cutoff);
    }
    return seq;
  }

  latestSeq(hub: string, topic: string): number {
    const row = this.all<{ seq: number }>(
      `SELECT seq FROM dev_topic_seq WHERE hub = ? AND topic = ?`,
      hub,
      topic,
    )[0];
    return row ? Number(row.seq) : 0;
  }

  earliestSeq(hub: string, topic: string): number | null {
    const row = this.all<{ seq: number | null }>(
      `SELECT MIN(seq) AS seq FROM dev_events WHERE hub = ? AND topic = ?`,
      hub,
      topic,
    )[0];
    return row && typeof row.seq === "number" ? Number(row.seq) : null;
  }

  getEventsSince(hub: string, topic: string, since: number): StoredEventRow[] {
    const rows = this.all<{
      seq: number;
      hub: string;
      topic: string;
      kind: "delta" | "invalidate";
      event: string;
      payload: string;
      created_at: number;
    }>(
      `SELECT seq, hub, topic, kind, event, payload, created_at
       FROM dev_events
       WHERE hub = ? AND topic = ? AND seq > ?
       ORDER BY seq ASC`,
      hub,
      topic,
      Math.floor(since),
    );
    return rows.map((r) => ({
      seq: Number(r.seq),
      hub: r.hub,
      topic: r.topic,
      kind: r.kind,
      event: r.event,
      payload: r.payload,
      createdAt: Number(r.created_at),
    }));
  }

  kvGet(hub: string, key: string, now: number): StoredKvRow | null {
    const row = this.all<{
      hub: string;
      key: string;
      value: string;
      version: number;
      expires_at: number | null;
      updated_at: number;
    }>(`SELECT hub, key, value, version, expires_at, updated_at FROM dev_kv WHERE hub = ? AND key = ?`, hub, key)[0];
    if (!row) return null;
    if (row.expires_at !== null && Number(row.expires_at) <= now) {
      this.run(`DELETE FROM dev_kv WHERE hub = ? AND key = ?`, hub, key);
      return null;
    }
    return {
      hub: row.hub,
      key: row.key,
      value: row.value,
      version: Number(row.version),
      expiresAt: row.expires_at === null ? null : Number(row.expires_at),
      updatedAt: Number(row.updated_at),
    };
  }

  kvSet(
    hub: string,
    key: string,
    valueJson: string,
    expiresAt: number | null,
    now: number,
    expectedVersion?: number,
  ): StoredKvRow {
    const existing = this.kvGet(hub, key, now);
    if (expectedVersion !== undefined) {
      if (expectedVersion === 0 && existing !== null) {
        throw new DurangoLiveError(
          "conflict",
          `State key ${JSON.stringify(key)} already exists (version ${existing.version}).`,
          { status: 409 },
        );
      }
      if (expectedVersion > 0 && (!existing || existing.version !== expectedVersion)) {
        throw new DurangoLiveError(
          "conflict",
          `Version conflict for state key ${JSON.stringify(key)}: expected ${expectedVersion}, got ${existing ? existing.version : 0}.`,
          { status: 409 },
        );
      }
    }
    const nextVersion = existing ? existing.version + 1 : 1;
    this.run(
      `INSERT INTO dev_kv (hub, key, value, version, expires_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT(hub, key) DO UPDATE SET
         value = excluded.value,
         version = excluded.version,
         expires_at = excluded.expires_at,
         updated_at = excluded.updated_at`,
      hub,
      key,
      valueJson,
      nextVersion,
      expiresAt,
      now,
    );
    return {
      hub,
      key,
      value: valueJson,
      version: nextVersion,
      expiresAt,
      updatedAt: now,
    };
  }

  kvDelete(hub: string, key: string, now: number): boolean {
    const existing = this.kvGet(hub, key, now);
    this.run(`DELETE FROM dev_kv WHERE hub = ? AND key = ?`, hub, key);
    return existing !== null;
  }

  kvList(hub: string, prefix: string, limit: number, now: number): StoredKvRow[] {
    const escaped = prefix.replace(/[\\%_]/g, "\\$&");
    const rows = this.all<{
      hub: string;
      key: string;
      value: string;
      version: number;
      expires_at: number | null;
      updated_at: number;
    }>(
      `SELECT hub, key, value, version, expires_at, updated_at
       FROM dev_kv
       WHERE hub = ?
         AND key NOT LIKE '__rl:%'
         AND key LIKE ? ESCAPE '\\'
         AND (expires_at IS NULL OR expires_at > ?)
       ORDER BY key ASC
       LIMIT ?`,
      hub,
      `${escaped}%`,
      now,
      limit,
    );
    return rows.map((r) => ({
      hub: r.hub,
      key: r.key,
      value: r.value,
      version: Number(r.version),
      expiresAt: r.expires_at === null ? null : Number(r.expires_at),
      updatedAt: Number(r.updated_at),
    }));
  }

  kvCount(hub: string, now: number): number {
    const row = this.all<{ c: number }>(
      `SELECT COUNT(*) AS c FROM dev_kv WHERE hub = ? AND key NOT LIKE '__rl:%' AND (expires_at IS NULL OR expires_at > ?)`,
      hub,
      now,
    )[0];
    return Number(row?.c ?? 0);
  }

  logAppend(hub: string, key: string, itemJson: string, ts: number, maxItems: number): StoredLogRow {
    this.run(`INSERT INTO dev_logs (hub, key, item, ts) VALUES (?, ?, ?, ?)`, hub, key, itemJson, ts);
    const idRow = this.all<{ id: number }>(
      `SELECT MAX(id) AS id FROM dev_logs WHERE hub = ? AND key = ?`,
      hub,
      key,
    )[0];
    const id = Number(idRow?.id ?? 0);
    this.run(
      `DELETE FROM dev_logs WHERE hub = ? AND key = ? AND id <= (
        SELECT id FROM dev_logs WHERE hub = ? AND key = ? ORDER BY id DESC LIMIT 1 OFFSET ?
      )`,
      hub,
      key,
      hub,
      key,
      maxItems,
    );
    return { id, hub, key, item: itemJson, ts };
  }

  logGet(hub: string, key: string, limit: number): StoredLogRow[] {
    const rows = this.all<{ id: number; hub: string; key: string; item: string; ts: number }>(
      `SELECT id, hub, key, item, ts FROM dev_logs WHERE hub = ? AND key = ? ORDER BY id DESC LIMIT ?`,
      hub,
      key,
      limit,
    );
    return rows.reverse().map((r) => ({
      id: Number(r.id),
      hub: r.hub,
      key: r.key,
      item: r.item,
      ts: Number(r.ts),
    }));
  }

  private mapJobRow(r: Record<string, unknown>): StoredJobRow {
    return {
      hub: String(r.hub),
      id: String(r.id),
      name: String(r.name),
      payload: String(r.payload),
      runAt: Number(r.run_at),
      status: String(r.status) as JobStatus,
      attempts: Number(r.attempts),
      maxAttempts: Number(r.max_attempts),
      backoffMs: Number(r.backoff_ms),
      intervalMs: r.interval_ms === null || r.interval_ms === undefined ? null : Number(r.interval_ms),
      cron: r.cron_expr === null || r.cron_expr === undefined ? null : String(r.cron_expr),
      webhookUrl: r.webhook_url === null || r.webhook_url === undefined ? null : String(r.webhook_url),
      webhookHeaders: r.webhook_headers === null || r.webhook_headers === undefined ? null : String(r.webhook_headers),
      lastError: r.last_error === null || r.last_error === undefined ? null : String(r.last_error),
      createdAt: Number(r.created_at),
      updatedAt: Number(r.updated_at),
    };
  }

  computeLoad(project: string): string[] {
    return this.all<{ record: string }>("SELECT record FROM dev_compute_jobs WHERE project=?", project).map(row => row.record);
  }

  computeWrite(project: string, id: string, record: string | null): void {
    if (record === null) this.run("DELETE FROM dev_compute_jobs WHERE project=? AND id=?", project, id);
    else this.run("INSERT OR REPLACE INTO dev_compute_jobs(project,id,record) VALUES(?,?,?)", project, id, record);
  }

  jobUpsert(job: StoredJobRow): StoredJobRow {
    this.run(
      `INSERT INTO dev_jobs (
        hub, id, name, payload, run_at, status, attempts, max_attempts, backoff_ms,
        interval_ms, cron_expr, webhook_url, webhook_headers, last_error, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(hub, id) DO UPDATE SET
        name = excluded.name,
        payload = excluded.payload,
        run_at = excluded.run_at,
        status = excluded.status,
        attempts = excluded.attempts,
        max_attempts = excluded.max_attempts,
        backoff_ms = excluded.backoff_ms,
        interval_ms = excluded.interval_ms,
        cron_expr = excluded.cron_expr,
        webhook_url = excluded.webhook_url,
        webhook_headers = excluded.webhook_headers,
        last_error = excluded.last_error,
        updated_at = excluded.updated_at`,
      job.hub,
      job.id,
      job.name,
      job.payload,
      job.runAt,
      job.status,
      job.attempts,
      job.maxAttempts,
      job.backoffMs,
      job.intervalMs,
      job.cron,
      job.webhookUrl,
      job.webhookHeaders,
      job.lastError,
      job.createdAt,
      job.updatedAt,
    );
    return this.jobGet(job.hub, job.id)!;
  }

  jobGet(hub: string, id: string): StoredJobRow | null {
    const row = this.all<Record<string, unknown>>(`SELECT * FROM dev_jobs WHERE hub = ? AND id = ?`, hub, id)[0];
    return row ? this.mapJobRow(row) : null;
  }

  jobList(hub: string, filter?: { status?: JobStatus; name?: string; limit?: number }): StoredJobRow[] {
    const limit = Math.max(1, Math.min(200, Math.floor(filter?.limit ?? 50)));
    const clauses = ["hub = ?"];
    const params: unknown[] = [hub];
    if (filter?.status) {
      clauses.push("status = ?");
      params.push(filter.status);
    }
    if (filter?.name) {
      clauses.push("name = ?");
      params.push(filter.name);
    }
    const rows = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_jobs WHERE ${clauses.join(" AND ")} ORDER BY run_at ASC LIMIT ?`,
      ...params,
      limit,
    );
    return rows.map((r) => this.mapJobRow(r));
  }

  jobCancel(hub: string, id: string, now: number): boolean {
    const existing = this.jobGet(hub, id);
    if (!existing || (existing.status !== "scheduled" && existing.status !== "running")) {
      return false;
    }
    this.run(
      `UPDATE dev_jobs SET status = 'canceled', updated_at = ? WHERE hub = ? AND id = ? AND status IN ('scheduled', 'running')`,
      now,
      hub,
      id,
    );
    return true;
  }

  jobCountPending(hub: string): number {
    const row = this.all<{ c: number }>(
      `SELECT COUNT(*) AS c FROM dev_jobs WHERE hub = ? AND status IN ('scheduled', 'running')`,
      hub,
    )[0];
    return Number(row?.c ?? 0);
  }

  jobResetStaleRunning(staleBeforeMs: number, now: number): void {
    this.run(
      `UPDATE dev_jobs SET status = 'scheduled', updated_at = ? WHERE status = 'running' AND updated_at <= ?`,
      now,
      staleBeforeMs,
    );
  }

  jobListDue(now: number, limit: number): StoredJobRow[] {
    const rows = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_jobs WHERE status = 'scheduled' AND run_at <= ? ORDER BY run_at ASC LIMIT ?`,
      now,
      limit,
    );
    return rows.map((r) => this.mapJobRow(r));
  }

  jobUpdate(
    hub: string,
    id: string,
    patch: Partial<Pick<StoredJobRow, "status" | "attempts" | "runAt" | "lastError" | "updatedAt">>,
  ): void {
    const sets: string[] = [];
    const params: unknown[] = [];
    if (patch.status !== undefined) {
      sets.push("status = ?");
      params.push(patch.status);
    }
    if (patch.attempts !== undefined) {
      sets.push("attempts = ?");
      params.push(patch.attempts);
    }
    if (patch.runAt !== undefined) {
      sets.push("run_at = ?");
      params.push(patch.runAt);
    }
    if (patch.lastError !== undefined) {
      sets.push("last_error = ?");
      params.push(patch.lastError);
    }
    if (patch.updatedAt !== undefined) {
      sets.push("updated_at = ?");
      params.push(patch.updatedAt);
    }
    if (sets.length === 0) return;
    this.run(`UPDATE dev_jobs SET ${sets.join(", ")} WHERE hub = ? AND id = ?`, ...params, hub, id);
  }

  jobPruneFinished(hub: string, retainCount: number): void {
    this.run(
      `DELETE FROM dev_jobs
       WHERE hub = ?
         AND status IN ('completed', 'failed', 'canceled')
         AND id NOT IN (
           SELECT id FROM dev_jobs
           WHERE hub = ? AND status IN ('completed', 'failed', 'canceled')
           ORDER BY updated_at DESC
           LIMIT ?
         )`,
      hub,
      hub,
      retainCount,
    );
  }

  private mapQueueMsgRow(r: Record<string, unknown>): StoredQueueMessageRow {
    return {
      hub: String(r.hub),
      id: String(r.id),
      queue: String(r.queue),
      body: String(r.body),
      status: String(r.status) as "pending" | "processing",
      attempts: Number(r.attempts),
      maxRetries: Number(r.max_retries),
      availableAt: Number(r.available_at),
      lockedUntil: r.locked_until === null || r.locked_until === undefined ? null : Number(r.locked_until),
      idempotencyKey: r.idempotency_key === null || r.idempotency_key === undefined ? null : String(r.idempotency_key),
      webhookUrl: r.webhook_url === null || r.webhook_url === undefined ? null : String(r.webhook_url),
      lastError: r.last_error === null || r.last_error === undefined ? null : String(r.last_error),
      createdAt: Number(r.created_at),
      updatedAt: Number(r.updated_at),
    };
  }

  private mapDlqRow(r: Record<string, unknown>): StoredDlqRow {
    return {
      hub: String(r.hub),
      id: String(r.id),
      queue: String(r.queue),
      body: String(r.body),
      attempts: Number(r.attempts),
      lastError: r.last_error === null || r.last_error === undefined ? null : String(r.last_error),
      webhookUrl: r.webhook_url === null || r.webhook_url === undefined ? null : String(r.webhook_url),
      originalCreatedAt: Number(r.original_created_at),
      deadLetteredAt: Number(r.dead_lettered_at),
    };
  }

  queueFindByIdempotencyKey(hub: string, queue: string, idempotencyKey: string): string | null {
    const row = this.all<{ id: string }>(
      `SELECT id FROM dev_queue_messages WHERE hub = ? AND queue = ? AND idempotency_key = ?`,
      hub,
      queue,
      idempotencyKey,
    )[0];
    return row ? row.id : null;
  }

  queueInsert(msg: StoredQueueMessageRow): void {
    this.run(
      `INSERT INTO dev_queue_messages (
        hub, id, queue, body, status, attempts, max_retries, available_at,
        locked_until, idempotency_key, webhook_url, last_error, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      msg.hub,
      msg.id,
      msg.queue,
      msg.body,
      msg.status,
      msg.attempts,
      msg.maxRetries,
      msg.availableAt,
      msg.lockedUntil,
      msg.idempotencyKey,
      msg.webhookUrl,
      msg.lastError,
      msg.createdAt,
      msg.updatedAt,
    );
  }

  queueStats(hub: string, queue: string, now: number): QueueStats {
    const pending = Number(
      this.all<{ c: number }>(
        `SELECT COUNT(*) AS c FROM dev_queue_messages WHERE hub = ? AND queue = ? AND status = 'pending' AND available_at <= ?`,
        hub,
        queue,
        now,
      )[0]?.c ?? 0,
    );
    const delayed = Number(
      this.all<{ c: number }>(
        `SELECT COUNT(*) AS c FROM dev_queue_messages WHERE hub = ? AND queue = ? AND status = 'pending' AND available_at > ?`,
        hub,
        queue,
        now,
      )[0]?.c ?? 0,
    );
    const processing = Number(
      this.all<{ c: number }>(
        `SELECT COUNT(*) AS c FROM dev_queue_messages WHERE hub = ? AND queue = ? AND status = 'processing'`,
        hub,
        queue,
      )[0]?.c ?? 0,
    );
    const deadLettered = Number(
      this.all<{ c: number }>(
        `SELECT COUNT(*) AS c FROM dev_queue_dlq WHERE hub = ? AND queue = ?`,
        hub,
        queue,
      )[0]?.c ?? 0,
    );
    return { queue, pending, delayed, processing, deadLettered };
  }

  queueCountPending(hub: string): number {
    return Number(
      this.all<{ c: number }>(
        `SELECT COUNT(*) AS c FROM dev_queue_messages WHERE hub = ? AND status IN ('pending', 'processing')`,
        hub,
      )[0]?.c ?? 0,
    );
  }

  queueCountDlq(hub: string): number {
    return Number(
      this.all<{ c: number }>(`SELECT COUNT(*) AS c FROM dev_queue_dlq WHERE hub = ?`, hub)[0]?.c ?? 0,
    );
  }

  queueListDlq(hub: string, queue: string, limit: number): StoredDlqRow[] {
    const rows = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_queue_dlq WHERE hub = ? AND queue = ? ORDER BY dead_lettered_at DESC, rowid DESC LIMIT ?`,
      hub,
      queue,
      limit,
    );
    return rows.map((r) => this.mapDlqRow(r));
  }

  private replayDlqRow(row: StoredDlqRow, now: number, defaultMaxRetries: number): void {
    const exists = this.all<{ id: string }>(
      `SELECT id FROM dev_queue_messages WHERE hub = ? AND id = ?`,
      row.hub,
      row.id,
    )[0];
    const targetId = exists ? randomUUID() : row.id;
    this.queueInsert({
      hub: row.hub,
      id: targetId,
      queue: row.queue,
      body: row.body,
      status: "pending",
      attempts: 0,
      maxRetries: defaultMaxRetries,
      availableAt: now,
      lockedUntil: null,
      idempotencyKey: null,
      webhookUrl: row.webhookUrl,
      lastError: null,
      createdAt: row.originalCreatedAt,
      updatedAt: now,
    });
    this.run(`DELETE FROM dev_queue_dlq WHERE hub = ? AND id = ?`, row.hub, row.id);
  }

  queueReplayDlq(hub: string, queue: string, id: string, now: number, defaultMaxRetries: number): boolean {
    const row = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_queue_dlq WHERE hub = ? AND queue = ? AND id = ?`,
      hub,
      queue,
      id,
    )[0];
    if (!row) return false;
    this.replayDlqRow(this.mapDlqRow(row), now, defaultMaxRetries);
    return true;
  }

  queueReplayAllDlq(hub: string, queue: string, limit: number, now: number, defaultMaxRetries: number): number {
    const rows = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_queue_dlq WHERE hub = ? AND queue = ? ORDER BY dead_lettered_at ASC, rowid ASC LIMIT ?`,
      hub,
      queue,
      limit,
    );
    for (const r of rows) {
      this.replayDlqRow(this.mapDlqRow(r), now, defaultMaxRetries);
    }
    return rows.length;
  }

  queuePurgeDlq(hub: string, queue: string): number {
    const count = Number(
      this.all<{ c: number }>(`SELECT COUNT(*) AS c FROM dev_queue_dlq WHERE hub = ? AND queue = ?`, hub, queue)[0]
        ?.c ?? 0,
    );
    if (count > 0) {
      this.run(`DELETE FROM dev_queue_dlq WHERE hub = ? AND queue = ?`, hub, queue);
    }
    return count;
  }

  queueReleaseExpiredLocks(now: number): void {
    this.run(
      `UPDATE dev_queue_messages
       SET status = 'pending', locked_until = NULL, available_at = ?, updated_at = ?
       WHERE status = 'processing' AND locked_until IS NOT NULL AND locked_until <= ?`,
      now,
      now,
      now,
    );
  }

  queueListDueWithWebhook(now: number, limit: number): StoredQueueMessageRow[] {
    const rows = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_queue_messages
       WHERE status = 'pending' AND available_at <= ? AND webhook_url IS NOT NULL
       ORDER BY available_at ASC, rowid ASC
       LIMIT ?`,
      now,
      limit,
    );
    return rows.map((r) => this.mapQueueMsgRow(r));
  }

  queueClaimMessage(hub: string, id: string, attempts: number, lockedUntil: number, now: number): boolean {
    const existing = this.all<{ status: string }>(
      `SELECT status FROM dev_queue_messages WHERE hub = ? AND id = ?`,
      hub,
      id,
    )[0];
    if (!existing || existing.status !== "pending") return false;
    this.run(
      `UPDATE dev_queue_messages
       SET status = 'processing', attempts = ?, locked_until = ?, updated_at = ?
       WHERE hub = ? AND id = ? AND status = 'pending'`,
      attempts,
      lockedUntil,
      now,
      hub,
      id,
    );
    return true;
  }

  queueAckMessage(hub: string, id: string): void {
    this.run(`DELETE FROM dev_queue_messages WHERE hub = ? AND id = ?`, hub, id);
  }

  queueRetryMessage(hub: string, id: string, availableAt: number, lastError: string | null, now: number): void {
    this.run(
      `UPDATE dev_queue_messages
       SET status = 'pending', available_at = ?, locked_until = NULL, last_error = ?, updated_at = ?
       WHERE hub = ? AND id = ?`,
      availableAt,
      lastError,
      now,
      hub,
      id,
    );
  }

  queueMoveToDlq(row: StoredQueueMessageRow, attempts: number, lastError: string | null, now: number): void {
    this.run(
      `INSERT OR REPLACE INTO dev_queue_dlq
        (hub, id, queue, body, attempts, last_error, webhook_url, original_created_at, dead_lettered_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      row.hub,
      row.id,
      row.queue,
      row.body,
      attempts,
      lastError,
      row.webhookUrl,
      row.createdAt,
      now,
    );
    this.run(`DELETE FROM dev_queue_messages WHERE hub = ? AND id = ?`, row.hub, row.id);
  }

  private mapWorkflowRow(r: Record<string, unknown>): StoredWorkflowRow {
    return {
      hub: String(r.hub),
      id: String(r.id),
      name: String(r.name),
      status: String(r.status) as WorkflowStatus,
      params: String(r.params),
      output: r.output === null || r.output === undefined ? null : String(r.output),
      error: r.error === null || r.error === undefined ? null : String(r.error),
      wakeAt: r.wake_at === null || r.wake_at === undefined ? null : Number(r.wake_at),
      waitingEventType:
        r.waiting_event_type === null || r.waiting_event_type === undefined ? null : String(r.waiting_event_type),
      waitingStepName:
        r.waiting_step_name === null || r.waiting_step_name === undefined ? null : String(r.waiting_step_name),
      waitingTimeoutAt:
        r.waiting_timeout_at === null || r.waiting_timeout_at === undefined ? null : Number(r.waiting_timeout_at),
      createdAt: Number(r.created_at),
      updatedAt: Number(r.updated_at),
      completedAt: r.completed_at === null || r.completed_at === undefined ? null : Number(r.completed_at),
    };
  }

  workflowCreate(row: StoredWorkflowRow): void {
    this.run(
      `INSERT INTO dev_workflow_instances (
        hub, id, name, status, params, output, error, wake_at,
        waiting_event_type, waiting_step_name, waiting_timeout_at,
        created_at, updated_at, completed_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      row.hub,
      row.id,
      row.name,
      row.status,
      row.params,
      row.output,
      row.error,
      row.wakeAt,
      row.waitingEventType,
      row.waitingStepName,
      row.waitingTimeoutAt,
      row.createdAt,
      row.updatedAt,
      row.completedAt,
    );
  }

  workflowGet(hub: string, id: string): StoredWorkflowRow | null {
    const row = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_workflow_instances WHERE hub = ? AND id = ?`,
      hub,
      id,
    )[0];
    return row ? this.mapWorkflowRow(row) : null;
  }

  workflowGetSteps(hub: string, id: string): StoredWorkflowStepRow[] {
    const rows = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_workflow_steps WHERE hub = ? AND instance_id = ? ORDER BY started_at ASC, rowid ASC`,
      hub,
      id,
    );
    return rows.map((r) => ({
      hub: String(r.hub),
      instanceId: String(r.instance_id),
      stepName: String(r.step_name),
      kind: String(r.kind) as WorkflowStepKind,
      status: String(r.status) as WorkflowStepStatus,
      attempts: Number(r.attempts),
      output: r.output === null || r.output === undefined ? null : String(r.output),
      error: r.error === null || r.error === undefined ? null : String(r.error),
      startedAt: Number(r.started_at),
      completedAt: r.completed_at === null || r.completed_at === undefined ? null : Number(r.completed_at),
      durationMs: r.duration_ms === null || r.duration_ms === undefined ? null : Number(r.duration_ms),
    }));
  }

  workflowGetStep(hub: string, instanceId: string, stepName: string): StoredWorkflowStepRow | null {
    const r = this.all<Record<string, unknown>>(
      `SELECT * FROM dev_workflow_steps WHERE hub = ? AND instance_id = ? AND step_name = ? LIMIT 1`,
      hub,
      instanceId,
      stepName,
    )[0];
    if (!r) return null;
    return {
      hub: String(r.hub),
      instanceId: String(r.instance_id),
      stepName: String(r.step_name),
      kind: String(r.kind) as WorkflowStepKind,
      status: String(r.status) as WorkflowStepStatus,
      attempts: Number(r.attempts),
      output: r.output === null || r.output === undefined ? null : String(r.output),
      error: r.error === null || r.error === undefined ? null : String(r.error),
      startedAt: Number(r.started_at),
      completedAt: r.completed_at === null || r.completed_at === undefined ? null : Number(r.completed_at),
      durationMs: r.duration_ms === null || r.duration_ms === undefined ? null : Number(r.duration_ms),
    };
  }

  workflowUpsertStep(row: StoredWorkflowStepRow): void {
    this.run(
      `INSERT INTO dev_workflow_steps (
        hub, instance_id, step_name, kind, status, attempts, output, error,
        started_at, completed_at, duration_ms
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(hub, instance_id, step_name) DO UPDATE SET
        kind = excluded.kind,
        status = excluded.status,
        attempts = excluded.attempts,
        output = excluded.output,
        error = excluded.error,
        started_at = excluded.started_at,
        completed_at = excluded.completed_at,
        duration_ms = excluded.duration_ms`,
      row.hub,
      row.instanceId,
      row.stepName,
      row.kind,
      row.status,
      row.attempts,
      row.output,
      row.error,
      row.startedAt,
      row.completedAt,
      row.durationMs,
    );
  }

  workflowInsertEvent(hub: string, instanceId: string, eventType: string, payloadJson: string, now: number): number {
    this.run(
      `INSERT INTO dev_workflow_events (hub, instance_id, event_type, payload, created_at, consumed_at)
       VALUES (?, ?, ?, ?, ?, NULL)`,
      hub,
      instanceId,
      eventType,
      payloadJson,
      now,
    );
    const row = this.all<{ id: number }>(
      `SELECT MAX(id) AS id FROM dev_workflow_events WHERE hub = ? AND instance_id = ?`,
      hub,
      instanceId,
    )[0];
    return Number(row?.id ?? 0);
  }

  workflowHasUnconsumedEvent(hub: string, instanceId: string, eventType: string): boolean {
    const row = this.all<{ id: number }>(
      `SELECT id FROM dev_workflow_events
       WHERE hub = ? AND instance_id = ? AND event_type = ? AND consumed_at IS NULL
       ORDER BY id ASC LIMIT 1`,
      hub,
      instanceId,
      eventType,
    )[0];
    return Boolean(row);
  }

  workflowUpdate(
    hub: string,
    id: string,
    patch: Partial<
      Pick<
        StoredWorkflowRow,
        | "status"
        | "output"
        | "error"
        | "wakeAt"
        | "waitingEventType"
        | "waitingStepName"
        | "waitingTimeoutAt"
        | "updatedAt"
        | "completedAt"
      >
    >,
  ): void {
    const sets: string[] = [];
    const params: unknown[] = [];
    if (patch.status !== undefined) {
      sets.push("status = ?");
      params.push(patch.status);
    }
    if (patch.output !== undefined) {
      sets.push("output = ?");
      params.push(patch.output);
    }
    if (patch.error !== undefined) {
      sets.push("error = ?");
      params.push(patch.error);
    }
    if (patch.wakeAt !== undefined) {
      sets.push("wake_at = ?");
      params.push(patch.wakeAt);
    }
    if (patch.waitingEventType !== undefined) {
      sets.push("waiting_event_type = ?");
      params.push(patch.waitingEventType);
    }
    if (patch.waitingStepName !== undefined) {
      sets.push("waiting_step_name = ?");
      params.push(patch.waitingStepName);
    }
    if (patch.waitingTimeoutAt !== undefined) {
      sets.push("waiting_timeout_at = ?");
      params.push(patch.waitingTimeoutAt);
    }
    if (patch.updatedAt !== undefined) {
      sets.push("updated_at = ?");
      params.push(patch.updatedAt);
    }
    if (patch.completedAt !== undefined) {
      sets.push("completed_at = ?");
      params.push(patch.completedAt);
    }
    if (sets.length === 0) return;
    this.run(`UPDATE dev_workflow_instances SET ${sets.join(", ")} WHERE hub = ? AND id = ?`, ...params, hub, id);
  }

  workflowCountActive(hub: string): number {
    return Number(
      this.all<{ c: number }>(
        `SELECT COUNT(*) AS c FROM dev_workflow_instances WHERE hub = ? AND status IN ('queued', 'running', 'sleeping', 'waiting', 'paused')`,
        hub,
      )[0]?.c ?? 0,
    );
  }

  // -------------------------------------------------------------------------
  // Phase 2: App tables, schema, manifest, transactions & export
  // -------------------------------------------------------------------------

  private readSchemaRecord(): { version: number; snapshot: SchemaSnapshot | null; updatedAt: number | null } {
    if (this.cachedSchema !== null) {
      return this.cachedSchema;
    }
    const row = this.all<{ version: number; snapshot: string; updated_at: number }>(
      `SELECT version, snapshot, updated_at FROM dev_app_schema WHERE id = 1`,
    )[0];
    if (!row) {
      this.cachedSchema = { version: 0, snapshot: null, updatedAt: null };
      return this.cachedSchema;
    }
    try {
      const parsed = JSON.parse(row.snapshot) as SchemaSnapshot;
      this.cachedSchema = {
        version: Number(row.version),
        snapshot: parsed,
        updatedAt: Number(row.updated_at),
      };
    } catch {
      this.cachedSchema = { version: Number(row.version), snapshot: null, updatedAt: Number(row.updated_at) };
    }
    return this.cachedSchema;
  }

  private getTableSnapshot(table: string): TableSnapshot | undefined {
    const rec = this.readSchemaRecord();
    return rec.snapshot?.tables[table];
  }

  private ensureAppTableExists(table: string): TableSnapshot | undefined {
    validateTableName(table);
    const snap = this.getTableSnapshot(table);
    if (snap) return snap;
    const exists = this.all<{ name: string }>(
      `SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?`,
      table,
    )[0];
    if (!exists) {
      throw new AndromedusError("not_found", `Table "${table}" does not exist.`, { status: 404 });
    }
    return undefined;
  }

  private applyFtsIndexesBestEffort(snapshot: SchemaSnapshot): void {
    for (const table of Object.values(snapshot.tables)) {
      for (const si of table.searchIndexes ?? []) {
        const ftsName = `fts_${table.name}_${si.name}`;
        const quotedFts = quoteSqlIdent(ftsName);
        const quotedTable = quoteSqlIdent(table.name);
        const quotedField = quoteSqlIdent(si.searchField);
        const aiName = quoteSqlIdent(`trg_${ftsName}_ai`);
        const adName = quoteSqlIdent(`trg_${ftsName}_ad`);
        const auName = quoteSqlIdent(`trg_${ftsName}_au`);
        try {
          const existed =
            this.all<{ name: string }>(
              `SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?`,
              ftsName,
            ).length > 0;
          this.db.exec(
            `CREATE VIRTUAL TABLE IF NOT EXISTS ${quotedFts} USING fts5(${quotedField}, "_doc_id" UNINDEXED)`,
          );
          this.db.exec(
            `CREATE TRIGGER IF NOT EXISTS ${aiName} AFTER INSERT ON ${quotedTable} BEGIN INSERT INTO ${quotedFts} (${quotedField}, "_doc_id") VALUES (coalesce(NEW.${quotedField}, ''), NEW."_id"); END`,
          );
          this.db.exec(
            `CREATE TRIGGER IF NOT EXISTS ${adName} AFTER DELETE ON ${quotedTable} BEGIN DELETE FROM ${quotedFts} WHERE "_doc_id" = OLD."_id"; END`,
          );
          this.db.exec(
            `CREATE TRIGGER IF NOT EXISTS ${auName} AFTER UPDATE ON ${quotedTable} BEGIN DELETE FROM ${quotedFts} WHERE "_doc_id" = OLD."_id"; INSERT INTO ${quotedFts} (${quotedField}, "_doc_id") VALUES (coalesce(NEW.${quotedField}, ''), NEW."_id"); END`,
          );
          if (!existed) {
            this.db.exec(
              `INSERT INTO ${quotedFts} (${quotedField}, "_doc_id") SELECT coalesce(${quotedField}, ''), "_id" FROM ${quotedTable}`,
            );
          }
        } catch {
          // Host SQLite build may lack FTS5; appSearch falls back cleanly to token scoring.
        }
      }
    }
  }

  appApplySchema(snapshot: SchemaSnapshot, opts?: AppApplySchemaOptions): AppApplySchemaResult {
    const prev = this.readSchemaRecord();
    if (opts?.expectedVersion !== undefined) {
      if (
        typeof opts.expectedVersion !== "number" ||
        !Number.isInteger(opts.expectedVersion) ||
        opts.expectedVersion < 0
      ) {
        throw new AndromedusError("invalid", "expectedVersion must be a non-negative integer.");
      }
      if (opts.expectedVersion !== prev.version) {
        throw new AndromedusError(
          "conflict",
          `Schema version conflict: expected version ${opts.expectedVersion}, but current version is ${prev.version}.`,
          { status: 409, details: { expectedVersion: opts.expectedVersion, currentVersion: prev.version } },
        );
      }
    }

    const compatibility = validateSchemaCompatibility(prev.snapshot, snapshot);
    if (!compatibility.safe && !opts?.allowBreaking) {
      throw new AndromedusError(
        "conflict",
        "Breaking schema migration blocked (pass allowBreaking: true to override).",
        { status: 409, details: { compatibility } },
      );
    }

    const diff = diffSchemas(prev.snapshot, snapshot, "sqlite", { includeFts: false });

    for (const stmt of diff.statements) {
      this.db.exec(stmt);
    }

    this.applyFtsIndexesBestEffort(snapshot);

    const prevJson = prev.snapshot ? JSON.stringify(prev.snapshot) : null;
    const nextJson = JSON.stringify(snapshot);
    const now = Date.now();
    const nextVersion =
      prev.snapshot === null
        ? 1
        : prevJson === nextJson
          ? prev.version
          : prev.version + 1;

    this.run(
      `INSERT INTO dev_app_schema (id, version, snapshot, updated_at)
       VALUES (1, ?, ?, ?)
       ON CONFLICT(id) DO UPDATE SET
         version = excluded.version,
         snapshot = excluded.snapshot,
         updated_at = excluded.updated_at`,
      nextVersion,
      nextJson,
      now,
    );
    this.cachedSchema = { version: nextVersion, snapshot, updatedAt: now };

    this.run(
      `INSERT OR REPLACE INTO dev_schema_history
        (version, applied_at, level, statements_json, warnings_json, snapshot_json)
       VALUES (?, ?, ?, ?, ?, ?)`,
      nextVersion,
      now,
      compatibility.level,
      JSON.stringify(diff.statements),
      JSON.stringify(diff.warnings),
      nextJson,
    );

    return {
      version: nextVersion,
      compatibility,
      appliedStatements: diff.statements,
      warnings: diff.warnings,
      destructiveChanges: diff.destructiveChanges,
      tables: Object.keys(snapshot.tables).sort(),
    };
  }

  appGetSchemaHistory(limit = 50): SchemaHistoryEntry[] {
    const capped = Math.max(1, Math.min(200, Math.floor(limit)));
    const rows = this.all<{
      version: number;
      applied_at: number;
      level: string;
      statements_json: string;
      warnings_json: string;
      snapshot_json: string;
    }>(
      `SELECT version, applied_at, level, statements_json, warnings_json, snapshot_json
       FROM dev_schema_history
       ORDER BY version DESC
       LIMIT ?`,
      capped,
    );
    return rows.map((row) => ({
      version: Number(row.version),
      appliedAt: Number(row.applied_at),
      level: row.level as SchemaCompatibilityLevel,
      statements: JSON.parse(row.statements_json) as string[],
      warnings: JSON.parse(row.warnings_json) as string[],
      snapshot: JSON.parse(row.snapshot_json) as Record<string, unknown>,
    }));
  }

  appCreateSnapshot(label?: string): SnapshotMetadata {
    let cleanLabel: string | null = null;
    if (label !== undefined && label !== null) {
      if (typeof label !== "string" || label.trim().length > 128) {
        throw new AndromedusError("invalid", "Snapshot label must be a string up to 128 characters.");
      }
      cleanLabel = label.trim() || null;
    }

    const rec = this.readSchemaRecord();
    const schemaVersion = rec.version;
    const schemaSnapshot = rec.snapshot;
    const tablesData: Record<string, Record<string, unknown>[]> = {};
    let tableCount = 0;
    let rowCount = 0;

    if (schemaSnapshot) {
      for (const tableName of Object.keys(schemaSnapshot.tables).sort()) {
        validateTableName(tableName);
        try {
          const rows = this.appQuery(tableName).items;
          tablesData[tableName] = rows;
          tableCount += 1;
          rowCount += rows.length;
        } catch {
          tablesData[tableName] = [];
          tableCount += 1;
        }
      }
    }

    const payloadJson = JSON.stringify({
      schemaVersion,
      snapshot: schemaSnapshot,
      tables: tablesData,
    });
    const sizeBytes = Buffer.byteLength(payloadJson, "utf8");
    const id = `snap_${randomUUID().replace(/-/g, "").slice(0, 16)}`;
    const createdAt = Date.now();

    this.run(
      `INSERT INTO dev_snapshots
        (id, label, schema_version, table_count, row_count, size_bytes, payload_json, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      id,
      cleanLabel,
      schemaVersion,
      tableCount,
      rowCount,
      sizeBytes,
      payloadJson,
      createdAt,
    );

    this.run(
      `DELETE FROM dev_snapshots WHERE id NOT IN (
        SELECT id FROM dev_snapshots ORDER BY created_at DESC, rowid DESC LIMIT ?
      )`,
      MAX_RETAINED_SNAPSHOTS,
    );

    return {
      id,
      label: cleanLabel,
      schemaVersion,
      tableCount,
      rowCount,
      sizeBytes,
      createdAt,
    };
  }

  appListSnapshots(limit = 25): SnapshotMetadata[] {
    const capped = Math.max(1, Math.min(100, Math.floor(limit)));
    const rows = this.all<{
      id: string;
      label: string | null;
      schema_version: number;
      table_count: number;
      row_count: number;
      size_bytes: number;
      created_at: number;
    }>(
      `SELECT id, label, schema_version, table_count, row_count, size_bytes, created_at
       FROM dev_snapshots
       ORDER BY created_at DESC, rowid DESC
       LIMIT ?`,
      capped,
    );
    return rows.map((r) => ({
      id: r.id,
      label: r.label,
      schemaVersion: Number(r.schema_version),
      tableCount: Number(r.table_count),
      rowCount: Number(r.row_count),
      sizeBytes: Number(r.size_bytes),
      createdAt: Number(r.created_at),
    }));
  }

  appRestoreSnapshot(snapshotId: string): AppRestoreSnapshotResult {
    if (typeof snapshotId !== "string" || snapshotId.trim().length === 0) {
      throw new AndromedusError("invalid", "appRestoreSnapshot requires a non-empty snapshotId.");
    }
    const cleanId = snapshotId.trim();
    const snapRow = this.all<{
      id: string;
      schema_version: number;
      payload_json: string;
    }>(`SELECT id, schema_version, payload_json FROM dev_snapshots WHERE id = ?`, cleanId)[0];

    if (!snapRow) {
      throw new AndromedusError("not_found", `Snapshot ${JSON.stringify(cleanId)} not found.`, { status: 404 });
    }

    let parsed: {
      schemaVersion?: number;
      snapshot?: SchemaSnapshot | null;
      tables?: Record<string, Record<string, unknown>[]>;
    };
    try {
      parsed = JSON.parse(snapRow.payload_json) as typeof parsed;
    } catch {
      throw new AndromedusError("invalid", `Snapshot ${JSON.stringify(cleanId)} payload is corrupted.`);
    }

    const restoredTables: string[] = [];
    let restoredRows = 0;
    const restoredChanges: RowChange[] = [];
    const ts = Date.now();
    const inTx = this.txLocal.getStore() === true;
    const sp = inTx ? `sp_${++this.txSavepointSeq}` : null;

    if (inTx) {
      this.db.exec(`SAVEPOINT ${sp}`);
    } else {
      this.db.exec("BEGIN IMMEDIATE");
    }

    try {
      if (parsed.snapshot) {
        this.appApplySchema(parsed.snapshot, { allowBreaking: true });
      }

      const tablesMap = parsed.tables && typeof parsed.tables === "object" ? parsed.tables : {};
      for (const [tableName, rows] of Object.entries(tablesMap)) {
        validateTableName(tableName);
        this.ensureAppTableExists(tableName);
        const beforeRows = this.appQuery(tableName).items;
        const beforeById = new Map<string, Record<string, unknown>>();
        for (const r of beforeRows) {
          if (typeof r._id === "string") beforeById.set(r._id, r);
        }

        this.run(`DELETE FROM ${quoteSqlIdent(tableName)}`);
        restoredTables.push(tableName);

        const afterIds = new Set<string>();
        if (Array.isArray(rows)) {
          for (const row of rows) {
            if (!row || typeof row !== "object" || Array.isArray(row)) continue;
            const inserted = this.appInsert(tableName, row);
            restoredRows += 1;
            const rowId = String(inserted._id);
            afterIds.add(rowId);
            const prev = beforeById.get(rowId) ?? null;
            restoredChanges.push({
              table: tableName,
              op: prev ? "update" : "insert",
              id: rowId,
              before: prev,
              after: inserted,
              ts,
            });
          }
        }
        for (const [oldId, oldRow] of beforeById.entries()) {
          if (!afterIds.has(oldId)) {
            restoredChanges.push({
              table: tableName,
              op: "delete",
              id: oldId,
              before: oldRow,
              after: null,
              ts,
            });
          }
        }
      }

      if (restoredChanges.length > 0) {
        this.appRecordChanges(restoredChanges, { source: "snapshot_restore" });
      }

      if (inTx) {
        this.db.exec(`RELEASE SAVEPOINT ${sp}`);
      } else {
        this.db.exec("COMMIT");
      }
    } catch (err) {
      try {
        if (inTx) {
          this.db.exec(`ROLLBACK TO SAVEPOINT ${sp}`);
          this.db.exec(`RELEASE SAVEPOINT ${sp}`);
        } else {
          this.db.exec("ROLLBACK");
        }
      } catch {
        // Ignore rollback cleanup failure
      }
      this.cachedSchema = null;
      throw err;
    }

    return {
      ok: true,
      snapshotId: cleanId,
      restoredTables: restoredTables.sort(),
      restoredRows,
      schemaVersion: parsed.schemaVersion ?? Number(snapRow.schema_version),
      restoredChanges,
    };
  }

  appSearch(table: string, opts: AppSearchOptions): AppSearchResult {
    const tableSnap = this.ensureAppTableExists(table);
    if (!opts || typeof opts !== "object") {
      throw new AndromedusError("invalid", "appSearch requires options.");
    }
    if (typeof opts.query !== "string") {
      throw new AndromedusError("invalid", "appSearch requires a string query.");
    }
    const limit = Math.max(1, Math.min(200, Math.floor(opts.limit ?? 20)));
    const searchIndex = tableSnap?.searchIndexes?.find(
      (si) => si.name.toLowerCase() === opts.indexName.toLowerCase(),
    );
    if (!searchIndex && !opts.searchField) {
      throw new AndromedusError(
        "not_found",
        `Search index "${opts.indexName}" not found on table "${table}".`,
        { status: 404 },
      );
    }
    const resolvedSearchField = opts.searchField ?? searchIndex!.searchField;
    const normalizedFilter = validateIndexFilter(
      table,
      tableSnap,
      opts.filter,
      searchIndex?.filterFields,
    );

    const tokens = opts.query
      .trim()
      .split(/[^a-zA-Z0-9_]+/)
      .filter((t) => t.length > 0);
    if (tokens.length === 0) {
      return { items: [], engine: "token" };
    }

    const colMap = new Map<string, ColumnSnapshot>();
    if (tableSnap) {
      for (const col of tableSnap.columns) {
        colMap.set(col.name, col);
      }
    }

    // Try FTS5 when the search index matches the declared schema index
    if (searchIndex && resolvedSearchField === searchIndex.searchField) {
      const ftsName = `fts_${table}_${searchIndex.name}`;
      const matchExpr = tokens.map((t) => `"${t.replace(/"/g, '""')}"*`).join(" OR ");
      const filterClauses: string[] = [];
      const filterParams: unknown[] = [];
      for (const [k, v] of Object.entries(normalizedFilter)) {
        if (v === null) {
          filterClauses.push(`t.${quoteSqlIdent(k)} IS NULL`);
        } else {
          filterClauses.push(`t.${quoteSqlIdent(k)} = ?`);
          filterParams.push(serializeColumnValue(v, colMap.get(k)));
        }
      }
      const whereParts = [`${quoteSqlIdent(ftsName)} MATCH ?`, ...filterClauses];
      try {
        const rawRows = this.all<Record<string, unknown>>(
          `SELECT t.*, -bm25(${quoteSqlIdent(ftsName)}) AS "_score"
           FROM ${quoteSqlIdent(ftsName)} f
           INNER JOIN ${quoteSqlIdent(table)} t ON t."_id" = f."_doc_id"
           WHERE ${whereParts.join(" AND ")}
           ORDER BY bm25(${quoteSqlIdent(ftsName)}) ASC, t."_creationTime" DESC
           LIMIT ?`,
          matchExpr,
          ...filterParams,
          limit,
        );
        const items = rawRows.map((r) => deserializeSqlRow(r, tableSnap));
        return { items, engine: "fts5" };
      } catch {
        // Fall through to pure JS token relevance fallback
      }
    }

    const candidates = this.appQuery(table, {
      ...(Object.keys(normalizedFilter).length > 0 ? { where: normalizedFilter } : {}),
    }).items;
    const items = rankFullTextRows(candidates, resolvedSearchField, opts.query, limit);
    return { items, engine: "token" };
  }

  appVectorSearch(
    table: string,
    opts: AppVectorSearchOptions,
  ): Array<VectorSearchHit<Record<string, unknown>>> {
    const tableSnap = this.ensureAppTableExists(table);
    if (!opts || typeof opts !== "object") {
      throw new AndromedusError("invalid", "appVectorSearch requires options.");
    }
    if (!Array.isArray(opts.vector) || opts.vector.length === 0) {
      throw new AndromedusError("invalid", "appVectorSearch requires a non-empty numeric vector.");
    }
    for (let i = 0; i < opts.vector.length; i++) {
      if (typeof opts.vector[i] !== "number" || !Number.isFinite(opts.vector[i])) {
        throw new AndromedusError("invalid", `Vector element at index ${i} must be a finite number.`);
      }
    }
    const metric: VectorMetric = opts.metric ?? "cosine";
    if (metric !== "cosine" && metric !== "dot" && metric !== "euclidean") {
      throw new AndromedusError("invalid", `Invalid vector similarity metric ${JSON.stringify(metric)}.`);
    }
    const limit = Math.max(1, Math.min(200, Math.floor(opts.limit ?? 10)));
    if (opts.minScore !== undefined && (typeof opts.minScore !== "number" || !Number.isFinite(opts.minScore))) {
      throw new AndromedusError("invalid", "minScore must be a finite number.");
    }

    const vectorIndex = tableSnap?.vectorIndexes?.find(
      (vi) => vi.name.toLowerCase() === opts.indexName.toLowerCase(),
    );
    if (!vectorIndex) {
      throw new AndromedusError(
        "not_found",
        `Vector index "${opts.indexName}" not found on table "${table}".`,
        { status: 404 },
      );
    }
    if (opts.vector.length !== vectorIndex.dimensions) {
      throw new AndromedusError(
        "invalid",
        `Query vector length (${opts.vector.length}) does not match vector index "${vectorIndex.name}" dimensions (${vectorIndex.dimensions}).`,
      );
    }

    const normalizedFilter = validateIndexFilter(
      table,
      tableSnap,
      opts.filter,
      vectorIndex.filterFields,
    );
    const candidates = this.appQuery(table, {
      ...(Object.keys(normalizedFilter).length > 0 ? { where: normalizedFilter } : {}),
    }).items;

    return scoreVectorCandidates(
      candidates,
      vectorIndex.vectorField,
      vectorIndex.dimensions,
      opts.vector,
      metric,
      limit,
      opts.minScore,
    );
  }

  appGetSchema(): AppSchemaInfo {
    const rec = this.readSchemaRecord();
    const tableNames = rec.snapshot ? Object.keys(rec.snapshot.tables).sort() : [];
    const tables = tableNames.map((name) => {
      let rowCount = 0;
      try {
        const row = this.all<{ c: number }>(`SELECT COUNT(*) AS c FROM ${quoteSqlIdent(name)}`)[0];
        rowCount = Number(row?.c ?? 0);
      } catch {
        rowCount = 0;
      }
      return { name, rowCount };
    });
    return {
      version: rec.version,
      snapshot: rec.snapshot,
      updatedAt: rec.updatedAt,
      tables,
    };
  }

  appSetManifest(manifest: Record<string, unknown>, version?: string): AppManifestRecord {
    const resolvedVersion =
      typeof version === "string" && version.trim().length > 0
        ? version.trim()
        : typeof manifest.version === "string" && manifest.version.trim().length > 0
          ? manifest.version.trim()
          : String(Date.now());
    const now = Date.now();
    this.run(
      `INSERT INTO dev_app_manifest (id, version, manifest, updated_at)
       VALUES (1, ?, ?, ?)
       ON CONFLICT(id) DO UPDATE SET
         version = excluded.version,
         manifest = excluded.manifest,
         updated_at = excluded.updated_at`,
      resolvedVersion,
      JSON.stringify(manifest),
      now,
    );
    return {
      version: resolvedVersion,
      updatedAt: now,
      manifest,
    };
  }

  appGetManifest(): AppManifestInfo {
    const row = this.all<{ version: string; manifest: string; updated_at: number }>(
      `SELECT version, manifest, updated_at FROM dev_app_manifest WHERE id = 1`,
    )[0];
    if (!row) {
      return { version: null, updatedAt: null, manifest: null };
    }
    try {
      return {
        version: row.version,
        updatedAt: Number(row.updated_at),
        manifest: JSON.parse(row.manifest) as Record<string, unknown>,
      };
    } catch {
      return {
        version: row.version,
        updatedAt: Number(row.updated_at),
        manifest: null,
      };
    }
  }

  appInsert(table: string, doc: Record<string, unknown>): Record<string, unknown> {
    const tableSnap = this.ensureAppTableExists(table);
    const id =
      typeof doc._id === "string" && doc._id.trim().length > 0
        ? doc._id.trim()
        : randomUUID();
    const creationTime =
      typeof doc._creationTime === "number" && Number.isFinite(doc._creationTime)
        ? doc._creationTime
        : Date.now();

    const cols: string[] = ["_id", "_creationTime"];
    const values: unknown[] = [id, creationTime];

    if (tableSnap) {
      for (const col of tableSnap.columns) {
        cols.push(col.name);
        values.push(serializeColumnValue(doc[col.name], col));
      }
    } else {
      for (const [k, v] of Object.entries(doc)) {
        if (k === "_id" || k === "_creationTime") continue;
        cols.push(k);
        values.push(serializeColumnValue(v, undefined));
      }
    }

    const colSql = cols.map(quoteSqlIdent).join(", ");
    const placeholders = cols.map(() => "?").join(", ");

    try {
      this.run(
        `INSERT INTO ${quoteSqlIdent(table)} (${colSql}) VALUES (${placeholders})`,
        ...values,
      );
    } catch (err) {
      mapSqliteConstraintError(err, table);
    }

    return this.appGet(table, id)!;
  }

  appGet(table: string, id: string): Record<string, unknown> | null {
    const tableSnap = this.ensureAppTableExists(table);
    const row = this.all<Record<string, unknown>>(
      `SELECT * FROM ${quoteSqlIdent(table)} WHERE ${quoteSqlIdent("_id")} = ? LIMIT 1`,
      id,
    )[0];
    if (!row) return null;
    return deserializeSqlRow(row, tableSnap);
  }

  appPatchWithBefore(
    table: string,
    id: string,
    patch: Record<string, unknown>,
  ): { before: Record<string, unknown>; after: Record<string, unknown> } {
    const tableSnap = this.ensureAppTableExists(table);
    const existing = this.appGet(table, id);
    if (!existing) {
      throw new AndromedusError(
        "not_found",
        `Document "${id}" not found in table "${table}".`,
        { status: 404 },
      );
    }

    const colMap = new Map<string, ColumnSnapshot>();
    if (tableSnap) {
      for (const col of tableSnap.columns) {
        colMap.set(col.name, col);
      }
    }

    const sets: string[] = [];
    const params: unknown[] = [];

    for (const [key, val] of Object.entries(patch)) {
      if (key === "_id" || key === "_creationTime") continue;
      if (tableSnap && !colMap.has(key)) continue;
      sets.push(`${quoteSqlIdent(key)} = ?`);
      params.push(serializeColumnValue(val, colMap.get(key)));
    }

    if (sets.length > 0) {
      try {
        this.run(
          `UPDATE ${quoteSqlIdent(table)} SET ${sets.join(", ")} WHERE ${quoteSqlIdent("_id")} = ?`,
          ...params,
          id,
        );
      } catch (err) {
        mapSqliteConstraintError(err, table);
      }
    }

    return { before: existing, after: this.appGet(table, id)! };
  }

  appPatch(table: string, id: string, patch: Record<string, unknown>): Record<string, unknown> {
    return this.appPatchWithBefore(table, id, patch).after;
  }

  appReplaceWithBefore(
    table: string,
    id: string,
    doc: Record<string, unknown>,
  ): { before: Record<string, unknown>; after: Record<string, unknown> } {
    const tableSnap = this.ensureAppTableExists(table);
    const existing = this.appGet(table, id);
    if (!existing) {
      throw new AndromedusError(
        "not_found",
        `Document "${id}" not found in table "${table}".`,
        { status: 404 },
      );
    }

    const sets: string[] = [];
    const params: unknown[] = [];

    if (tableSnap) {
      for (const col of tableSnap.columns) {
        sets.push(`${quoteSqlIdent(col.name)} = ?`);
        params.push(serializeColumnValue(doc[col.name], col));
      }
    } else {
      for (const [k, v] of Object.entries(doc)) {
        if (k === "_id" || k === "_creationTime") continue;
        sets.push(`${quoteSqlIdent(k)} = ?`);
        params.push(serializeColumnValue(v, undefined));
      }
    }

    if (sets.length > 0) {
      try {
        this.run(
          `UPDATE ${quoteSqlIdent(table)} SET ${sets.join(", ")} WHERE ${quoteSqlIdent("_id")} = ?`,
          ...params,
          id,
        );
      } catch (err) {
        mapSqliteConstraintError(err, table);
      }
    }

    return { before: existing, after: this.appGet(table, id)! };
  }

  appReplace(table: string, id: string, doc: Record<string, unknown>): Record<string, unknown> {
    return this.appReplaceWithBefore(table, id, doc).after;
  }

  appDeleteWithBefore(table: string, id: string): Record<string, unknown> | null {
    const existing = this.appGet(table, id);
    if (!existing) return null;
    this.run(
      `DELETE FROM ${quoteSqlIdent(table)} WHERE ${quoteSqlIdent("_id")} = ?`,
      id,
    );
    return existing;
  }

  appDelete(table: string, id: string): boolean {
    return this.appDeleteWithBefore(table, id) !== null;
  }

  appQuery(table: string, plan?: AppQueryPlan): AppQueryResult {
    const tableSnap = this.ensureAppTableExists(table);
    const indexFields = plan?.index
      ? validateQueryIndex(table, tableSnap, plan.index.name)
      : null;

    const colMap = new Map<string, ColumnSnapshot>();
    if (tableSnap) {
      for (const col of tableSnap.columns) {
        colMap.set(col.name, col);
      }
    }

    const isKnownColumn = (field: string): boolean =>
      field === "_id" || field === "_creationTime" || colMap.has(field);

    const whereClauses: string[] = [];
    const params: unknown[] = [];
    const residualIndexClauses: IndexRangeOp[] = [];
    const residualWhere: Record<string, unknown> = {};

    if (plan?.index) {
      for (const clause of plan.index.clauses) {
        if (!isKnownColumn(clause.field)) {
          residualIndexClauses.push(clause);
          continue;
        }
        const col = colMap.get(clause.field);
        const sqlOp =
          clause.op === "eq"
            ? "="
            : clause.op === "gt"
              ? ">"
              : clause.op === "gte"
                ? ">="
                : clause.op === "lt"
                  ? "<"
                  : "<=";
        if (clause.op === "eq" && (clause.value === null || clause.value === undefined)) {
          whereClauses.push(`${quoteSqlIdent(clause.field)} IS NULL`);
        } else {
          whereClauses.push(`${quoteSqlIdent(clause.field)} ${sqlOp} ?`);
          params.push(serializeColumnValue(clause.value, col));
        }
      }
    }

    if (plan?.where) {
      for (const [key, val] of Object.entries(plan.where)) {
        if (!isKnownColumn(key) || colMap.get(key)?.sqlType === "JSON") {
          residualWhere[key] = val;
          continue;
        }
        if (val === null || val === undefined) {
          whereClauses.push(`${quoteSqlIdent(key)} IS NULL`);
        } else {
          whereClauses.push(`${quoteSqlIdent(key)} = ?`);
          params.push(serializeColumnValue(val, colMap.get(key)));
        }
      }
    }

    const sqlWhere = whereClauses.length > 0 ? ` WHERE ${whereClauses.join(" AND ")}` : "";
    // Push bounded scans into SQLite whenever its binary ordering matches the
    // JS fallback. Unconstrained TEXT (UTF-16 vs UTF-8), JSON, and residual
    // filters still require the compatibility path below.
    if (plan?.limit !== undefined && !plan.filter &&
        !residualIndexClauses.length && !Object.keys(residualWhere).length) {
      const limit = Math.floor(plan.limit);
      const { primaryFields, tieBreakByIdAsc } = buildPrimarySortFields(plan.order?.field, indexFields);
      const supported = primaryFields.every(field => {
        if (field === "_id" || field === "_creationTime") return true;
        const col = colMap.get(field);
        if (!col || col.sqlType === "JSON") return false;
        return col.sqlType !== "TEXT" ||
          Object.hasOwn(plan.where ?? {}, field) ||
          plan.index?.clauses.some(c => c.field === field && c.op === "eq");
      });
      if (supported && Number.isSafeInteger(limit + 1) && limit >= 0) {
        const dir = plan.order?.direction === "desc" ? "desc" : "asc";
        const cursor = decodeQueryCursor(plan.cursor);
        const order = primaryFields.map(field => ({ field, dir }));
        if (tieBreakByIdAsc) order.push({ field: "_id", dir: "asc" });
        const tableSql = quoteSqlIdent(table);
        const count = !plan.omitTotalCount || limit === 0
          ? this.all<{ n: number }>(`SELECT COUNT(*) AS n FROM ${tableSql}${sqlWhere}`, ...params)[0]?.n
          : undefined;
        if (limit === 0) return { items: [], isDone: true, nextCursor: null, totalCount: count };
        if (cursor.kind === "keyset") {
          if (cursor.dir !== dir || cursor.fields.length !== primaryFields.length ||
              !cursor.fields.every((field, i) => field === primaryFields[i])) {
            throw new AndromedusError("invalid", "Pagination cursor does not match the query's sort order.");
          }
          // Build a lexicographic comparison with SQLite's NULL ordering and
          // an ascending _id tie breaker, even on descending pages.
          let seek = "0";
          const bindings: unknown[] = [];
          for (let i = order.length - 1; i >= 0; i--) {
            const { field, dir } = order[i]!;
            const col = quoteSqlIdent(field);
            const raw = i === primaryFields.length ? cursor.id : cursor.values[i];
            const value = serializeColumnValue(raw, colMap.get(field));
            const after = value === null ? (dir === "desc" ? "0" : `${col} IS NOT NULL`)
              : dir === "asc" ? `${col} > ?` : `(${col} < ? OR ${col} IS NULL)`;
            seek = `(${after} OR (${col} IS ? AND ${seek}))`;
            bindings.unshift(value);
            if (value !== null) bindings.unshift(value);
          }
          whereClauses.push(seek);
          params.push(...bindings);
        }
        const where = whereClauses.length ? ` WHERE ${whereClauses.join(" AND ")}` : "";
        const by = order.map(o => `${quoteSqlIdent(o.field)} ${o.dir}`).join(", ");
        const rows = this.all<Record<string, unknown>>(
          `SELECT * FROM ${tableSql}${where} ORDER BY ${by} LIMIT ? OFFSET ?`,
          ...params, limit + 1, cursor.kind === "offset" ? cursor.offset : 0,
        );
        const items = rows.slice(0, limit).map(row => deserializeSqlRow(row, tableSnap));
        const isDone = rows.length <= limit;
        return { items, isDone, totalCount: count,
          nextCursor: isDone ? null : encodeKeysetQueryCursor(dir, primaryFields, items[items.length - 1]!),
        };
      }
    }
    const rawRows = this.all<Record<string, unknown>>(
      `SELECT * FROM ${quoteSqlIdent(table)}${sqlWhere}`,
      ...params,
    );

    let docs = rawRows.map((r) => deserializeSqlRow(r, tableSnap));

    if (residualIndexClauses.length > 0) {
      docs = docs.filter((d) => matchesIndexClauses(d, residualIndexClauses));
    }
    if (Object.keys(residualWhere).length > 0) {
      docs = docs.filter((d) => matchesWhere(d, residualWhere));
    }
    if (plan?.filter) {
      const expr = plan.filter;
      docs = docs.filter((d) => matchesFilterExpr(d, expr));
    }

    return applyOrderAndPagination(docs, plan, indexFields);
  }

  appAggregate(
    table: string,
    spec: AggregateSpec<Record<string, unknown>>,
    plan?: AppQueryPlan,
  ): AggregateResult {
    const tableSnap = this.ensureAppTableExists(table);
    if (plan?.index) {
      validateQueryIndex(table, tableSnap, plan.index.name);
    }
    const { colMap, ops } = validateAggregateSpec(spec, table, tableSnap);

    const isKnownColumn = (field: string): boolean =>
      field === "_id" || field === "_creationTime" || colMap.has(field);

    const whereClauses: string[] = [];
    const params: unknown[] = [];
    let hasResidualPredicate = false;

    if (plan?.index) {
      for (const clause of plan.index.clauses) {
        if (!isKnownColumn(clause.field)) {
          hasResidualPredicate = true;
          break;
        }
        const col = colMap.get(clause.field);
        const sqlOp =
          clause.op === "eq"
            ? "="
            : clause.op === "gt"
              ? ">"
              : clause.op === "gte"
                ? ">="
                : clause.op === "lt"
                  ? "<"
                  : "<=";
        if (clause.op === "eq" && (clause.value === null || clause.value === undefined)) {
          whereClauses.push(`${quoteSqlIdent(clause.field)} IS NULL`);
        } else {
          whereClauses.push(`${quoteSqlIdent(clause.field)} ${sqlOp} ?`);
          params.push(serializeColumnValue(clause.value, col));
        }
      }
    }

    if (!hasResidualPredicate && plan?.where) {
      for (const [key, val] of Object.entries(plan.where)) {
        if (!isKnownColumn(key) || colMap.get(key)?.sqlType === "JSON") {
          hasResidualPredicate = true;
          break;
        }
        if (val === null || val === undefined) {
          whereClauses.push(`${quoteSqlIdent(key)} IS NULL`);
        } else {
          whereClauses.push(`${quoteSqlIdent(key)} = ?`);
          params.push(serializeColumnValue(val, colMap.get(key)));
        }
      }
    }

    if (!hasResidualPredicate && plan?.filter) {
      const filterParams: unknown[] = [];
      const compiledFilter = tryCompileFilterToSql(plan.filter, colMap, filterParams);
      if (compiledFilter !== null) {
        whereClauses.push(`(${compiledFilter})`);
        params.push(...filterParams);
      } else {
        hasResidualPredicate = true;
      }
    }

    // Native SQLite pushdown when all predicates and target columns are standard SQLite columns
    const targetFields = [ops.sum, ops.avg, ops.min, ops.max].filter((f): f is string => f !== undefined);
    const allTargetsPushable = targetFields.every((f) => isKnownColumn(f) || !tableSnap);

    if (!hasResidualPredicate && allTargetsPushable) {
      const exprs: string[] = [];
      if (ops.count) exprs.push("COUNT(*) AS __agg_count");
      if (ops.sum !== undefined) exprs.push(`SUM(${quoteSqlIdent(ops.sum)}) AS __agg_sum`);
      if (ops.avg !== undefined) exprs.push(`AVG(${quoteSqlIdent(ops.avg)}) AS __agg_avg`);
      if (ops.min !== undefined) exprs.push(`MIN(${quoteSqlIdent(ops.min)}) AS __agg_min`);
      if (ops.max !== undefined) exprs.push(`MAX(${quoteSqlIdent(ops.max)}) AS __agg_max`);

      const sqlWhere = whereClauses.length > 0 ? ` WHERE ${whereClauses.join(" AND ")}` : "";
      const row =
        this.all<Record<string, unknown>>(
          `SELECT ${exprs.join(", ")} FROM ${quoteSqlIdent(table)}${sqlWhere}`,
          ...params,
        )[0] ?? {};

      const out: AggregateResult = {};
      if (ops.count) {
        out.count = Number(row.__agg_count ?? 0);
      }
      if (ops.sum !== undefined) {
        out.sum = row.__agg_sum === undefined || row.__agg_sum === null ? null : Number(row.__agg_sum);
      }
      if (ops.avg !== undefined) {
        out.avg = row.__agg_avg === undefined || row.__agg_avg === null ? null : Number(row.__agg_avg);
      }
      if (ops.min !== undefined) {
        const v = row.__agg_min;
        out.min = v === undefined || v === null ? null : (v as number | string);
      }
      if (ops.max !== undefined) {
        const v = row.__agg_max;
        out.max = v === undefined || v === null ? null : (v as number | string);
      }
      return out;
    }

    // Fallback for JS-only residual predicates (nested JSON fields, complex filters)
    const rows = this.appQuery(table, plan).items;
    return computeJsAggregate(rows, spec, table, tableSnap);
  }

  appSqlQuery(sql: string, params: readonly unknown[] = []): AppSqlQueryResult {
    const rec = this.readSchemaRecord();
    const knownTables = new Set(rec.snapshot ? Object.keys(rec.snapshot.tables) : []);
    const analyzed = validateAndAnalyzeAppSql(sql, "query", knownTables);
    const rawRows = this.all<Record<string, unknown>>(analyzed.sql, ...params);
    const singleTableSnap =
      analyzed.tables.length === 1 ? rec.snapshot?.tables[analyzed.tables[0]!] : undefined;
    const rows = singleTableSnap
      ? rawRows.map((r) => {
          const out: Record<string, unknown> = {};
          const colMap = new Map(singleTableSnap.columns.map((c) => [c.name, c]));
          for (const [k, v] of Object.entries(r)) {
            const col = colMap.get(k);
            if (!col || v === null || v === undefined) {
              out[k] = v;
            } else if (col.sqlType === "BOOLEAN") {
              out[k] = v === 1 || v === true || v === "1" || v === "true";
            } else if (col.sqlType === "JSON" && typeof v === "string") {
              try {
                out[k] = JSON.parse(v);
              } catch {
                out[k] = v;
              }
            } else {
              out[k] = v;
            }
          }
          return out;
        })
      : rawRows;
    return { rows, tables: analyzed.tables };
  }

  appSqlMutate(sql: string, params: readonly unknown[] = []): AppSqlMutateResult {
    const rec = this.readSchemaRecord();
    const knownTables = new Set(rec.snapshot ? Object.keys(rec.snapshot.tables) : []);
    const analyzed = validateAndAnalyzeAppSql(sql, "mutate", knownTables);
    if (analyzed.hasReturning) {
      const rows = this.all<Record<string, unknown>>(analyzed.sql, ...params);
      return { changes: rows.length, rows, mutatedTables: analyzed.tables };
    }
    const res = this.run(analyzed.sql, ...params) as { changes?: number } | undefined;
    return {
      changes: typeof res?.changes === "number" ? Number(res.changes) : 0,
      rows: [],
      mutatedTables: analyzed.tables,
    };
  }

  /** The dev database uses one connection. A read must never observe an
   * uncommitted write while the mutation handler awaits a second operation. */
  async appRunRead<T>(fn: () => Promise<T>): Promise<T> {
    if (this.txLocal.getStore()) return fn();
    const previous = this.txQueue;
    let release!: () => void;
    this.txQueue = new Promise<void>(resolve => { release = resolve; });
    await previous;
    try {
      return await fn();
    } finally {
      release();
    }
  }

  async appRunInTransaction<T>(fn: () => Promise<T> | T, afterCommit?: () => void): Promise<T> {
    if (this.txLocal.getStore() === true) {
      const sp = `sp_${++this.txSavepointSeq}`;
      this.db.exec(`SAVEPOINT ${sp}`);
      try {
        const result = await fn();
        this.db.exec(`RELEASE SAVEPOINT ${sp}`);
        return result;
      } catch (err) {
        try {
          this.db.exec(`ROLLBACK TO SAVEPOINT ${sp}`);
          this.db.exec(`RELEASE SAVEPOINT ${sp}`);
        } catch {
          // Ignore rollback cleanup failure
        }
        throw err;
      }
    }

    let releaseLock!: () => void;
    const prev = this.txQueue;
    this.txQueue = new Promise<void>((resolve) => {
      releaseLock = resolve;
    });
    await prev;

    try {
      this.db.exec("BEGIN IMMEDIATE");
      try {
        const result = await this.txLocal.run(true, () => Promise.resolve(fn()));
        this.db.exec("COMMIT");
        afterCommit?.();
        return result;
      } catch (err) {
        try {
          this.db.exec("ROLLBACK");
        } catch {
          // Ignore rollback cleanup failure
        }
        throw err;
      }
    } finally {
      releaseLock();
    }
  }

  private latestChangeLogSeq(): number {
    const row = this.all<{ seq: number | null }>(`SELECT MAX(seq) AS seq FROM dev_change_log`)[0];
    return row && typeof row.seq === "number" ? Number(row.seq) : 0;
  }

  appRecordChanges(
    changes: readonly RowChange[],
    opts?: AppRecordChangesOptions,
  ): AppRecordChangesResult {
    const now = Date.now();
    const idempotencyKey =
      typeof opts?.idempotencyKey === "string" && opts.idempotencyKey.trim().length > 0
        ? opts.idempotencyKey.trim()
        : null;
    const explicitSource =
      typeof opts?.source === "string" && opts.source.trim().length > 0
        ? opts.source.trim()
        : null;
    const logSource = explicitSource ?? "mutation";
    const cursor = typeof opts?.cursor === "string" ? opts.cursor : null;

    if (idempotencyKey !== null) {
      const existing = this.all<{ commit_seq: number }>(
        `SELECT commit_seq FROM dev_cdc_dedup WHERE idempotency_key = ?`,
        idempotencyKey,
      )[0];
      if (existing) {
        return {
          accepted: 0,
          deduplicated: true,
          commitSeq: Number(existing.commit_seq),
        };
      }
    }

    for (const change of changes) {
      const beforeJson =
        change.before !== null && change.before !== undefined ? JSON.stringify(change.before) : null;
      const afterJson =
        change.after !== null && change.after !== undefined ? JSON.stringify(change.after) : null;
      const createdAt =
        typeof change.ts === "number" && Number.isFinite(change.ts) ? Math.floor(change.ts) : now;
      this.run(
        `INSERT INTO dev_change_log (table_name, op, row_id, before_json, after_json, source, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        change.table,
        change.op,
        change.id,
        beforeJson,
        afterJson,
        logSource,
        createdAt,
      );
    }

    const commitSeq = this.latestChangeLogSeq();

    if (changes.length > 0) {
      this.run(
        `DELETE FROM dev_change_log WHERE seq <= (
          SELECT seq FROM dev_change_log ORDER BY seq DESC LIMIT 1 OFFSET ?
        )`,
        MAX_CHANGE_LOG_ROWS,
      );
    }

    if (idempotencyKey !== null) {
      this.run(
        `INSERT INTO dev_cdc_dedup (idempotency_key, commit_seq, created_at) VALUES (?, ?, ?)`,
        idempotencyKey,
        commitSeq,
        now,
      );
      this.run(
        `DELETE FROM dev_cdc_dedup WHERE rowid <= (
          SELECT rowid FROM dev_cdc_dedup ORDER BY rowid DESC LIMIT 1 OFFSET ?
        )`,
        MAX_CDC_DEDUP_ROWS,
      );
    }

    if (explicitSource !== null) {
      this.run(
        `INSERT INTO dev_cdc_cursors (source, cursor, last_idempotency_key, last_seq, updated_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(source) DO UPDATE SET
           cursor = COALESCE(excluded.cursor, dev_cdc_cursors.cursor),
           last_idempotency_key = COALESCE(excluded.last_idempotency_key, dev_cdc_cursors.last_idempotency_key),
           last_seq = excluded.last_seq,
           updated_at = excluded.updated_at`,
        explicitSource,
        cursor,
        idempotencyKey,
        commitSeq,
        now,
      );
    }

    return {
      accepted: changes.length,
      deduplicated: false,
      commitSeq,
    };
  }

  appGetChangeLogStatus(): AppChangeLogStatus {
    const latestSeq = this.latestChangeLogSeq();
    const rows = this.all<{
      source: string;
      cursor: string | null;
      last_idempotency_key: string | null;
      last_seq: number;
      updated_at: number;
    }>(
      `SELECT source, cursor, last_idempotency_key, last_seq, updated_at
       FROM dev_cdc_cursors
       ORDER BY source ASC`,
    );
    return {
      latestSeq,
      cursors: rows.map((r) => ({
        source: r.source,
        cursor: r.cursor,
        lastIdempotencyKey: r.last_idempotency_key,
        lastSeq: Number(r.last_seq),
        updatedAt: Number(r.updated_at),
      })),
    };
  }

  appListChangesSince(sinceSeq: number, limit = 500): RowChange[] {
    const floor = Number.isFinite(sinceSeq) ? Math.floor(sinceSeq) : 0;
    const cap =
      typeof limit === "number" && Number.isFinite(limit) && limit > 0
        ? Math.min(MAX_CHANGE_LOG_ROWS, Math.floor(limit))
        : 500;
    const rows = this.all<{
      seq: number;
      table_name: string;
      op: string;
      row_id: string;
      before_json: string | null;
      after_json: string | null;
      created_at: number;
    }>(
      `SELECT seq, table_name, op, row_id, before_json, after_json, created_at
       FROM dev_change_log
       WHERE seq > ?
       ORDER BY seq ASC
       LIMIT ?`,
      floor,
      cap,
    );
    return rows.map((r) => ({
      table: r.table_name,
      op: r.op as RowChange["op"],
      id: r.row_id,
      before: r.before_json !== null ? (JSON.parse(r.before_json) as Record<string, unknown>) : null,
      after: r.after_json !== null ? (JSON.parse(r.after_json) as Record<string, unknown>) : null,
      commitSeq: Number(r.seq),
      ts: Number(r.created_at),
    }));
  }

  exportSnapshot(): DevExportSnapshot {
    const schemaInfo = this.appGetSchema();
    const tables: Record<string, Record<string, unknown>[]> = {};
    for (const t of schemaInfo.tables) {
      tables[t.name] = this.appQuery(t.name).items;
    }

    const now = Date.now();
    const kvRows = this.all<{
      hub: string;
      key: string;
      value: string;
      version: number;
      expires_at: number | null;
      updated_at: number;
    }>(
      `SELECT hub, key, value, version, expires_at, updated_at
       FROM dev_kv
       WHERE key NOT LIKE '__rl:%' AND (expires_at IS NULL OR expires_at > ?)
       ORDER BY hub ASC, key ASC`,
      now,
    ).map((r) => ({
      hub: r.hub,
      key: r.key,
      value: r.value,
      version: Number(r.version),
      expiresAt: r.expires_at === null ? null : Number(r.expires_at),
      updatedAt: Number(r.updated_at),
    }));

    return {
      exportedAt: new Date().toISOString(),
      storageBackend: this.backend,
      schema: schemaInfo.snapshot,
      tables,
      kv: kvRows,
    };
  }

  // -------------------------------------------------------------------------
  // Phase 4: Built-In File Storage (SQLite metadata + LocalBlobStore bytes)
  // -------------------------------------------------------------------------

  private mapStorageFileRow(row: {
    id: string;
    content_type: string;
    size_bytes: number;
    sha256: string;
    access: string;
    metadata_json: string | null;
    owner_id: string | null;
    created_at: number;
  }): StorageFileMetadata {
    let metadata: Record<string, unknown> | undefined;
    if (row.metadata_json) {
      try {
        const parsed = JSON.parse(row.metadata_json);
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          metadata = parsed as Record<string, unknown>;
        }
      } catch {
        // Ignore malformed metadata
      }
    }
    return {
      storageId: row.id,
      contentType: row.content_type,
      sizeBytes: Number(row.size_bytes),
      sha256: row.sha256,
      access: normalizeStorageAccess(row.access as StorageAccess),
      ...(metadata !== undefined ? { metadata } : {}),
      ownerId: row.owner_id,
      createdAt: Number(row.created_at),
    };
  }

  storageTotalBytes(): number {
    const row = this.all<{ total: number | null }>(
      `SELECT SUM(size_bytes) AS total FROM dev_storage_files`,
    )[0];
    return Number(row?.total ?? 0) || 0;
  }

  storagePutFile(input: StoragePutFileInput): StorageFileMetadata {
    const bytes =
      input.bytes instanceof Uint8Array ? input.bytes : new Uint8Array(input.bytes);
    if (input.maxStorageBytes !== undefined) {
      const used = this.storageTotalBytes();
      if (used + bytes.byteLength > input.maxStorageBytes) {
        throw new AndromedusError(
          "limit_exceeded",
          `Storage quota exceeded (${used + bytes.byteLength} bytes > max ${input.maxStorageBytes} bytes).`,
          { status: 429 },
        );
      }
    }
    const storageId =
      typeof input.id === "string" && input.id.trim().length > 0
        ? input.id.trim()
        : `st_${randomUUID().replace(/-/g, "")}`;
    const contentType =
      typeof input.contentType === "string" && input.contentType.trim().length > 0
        ? input.contentType.trim()
        : "application/octet-stream";
    const access = normalizeStorageAccess(input.access);
    const sha256 = sha256Hex(bytes);
    const metadataJson =
      input.metadata && typeof input.metadata === "object" && !Array.isArray(input.metadata)
        ? JSON.stringify(input.metadata)
        : null;
    const ownerId =
      typeof input.ownerId === "string" && input.ownerId.trim().length > 0
        ? input.ownerId.trim()
        : null;
    const createdAt = Date.now();

    this.blobs.putFile(storageId, bytes);
    this.run(
      `INSERT OR REPLACE INTO dev_storage_files
        (id, content_type, size_bytes, sha256, access, metadata_json, owner_id, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      storageId,
      contentType,
      bytes.byteLength,
      sha256,
      access,
      metadataJson,
      ownerId,
      createdAt,
    );

    return {
      storageId,
      contentType,
      sizeBytes: bytes.byteLength,
      sha256,
      access,
      ...(input.metadata !== undefined ? { metadata: structuredClone(input.metadata) } : {}),
      ownerId,
      createdAt,
    };
  }

  storageGetMetadata(id: string): StorageFileMetadata | null {
    const cleanId = typeof id === "string" ? id.trim() : "";
    if (!cleanId) return null;
    const row = this.all<{
      id: string;
      content_type: string;
      size_bytes: number;
      sha256: string;
      access: string;
      metadata_json: string | null;
      owner_id: string | null;
      created_at: number;
    }>(
      `SELECT id, content_type, size_bytes, sha256, access, metadata_json, owner_id, created_at
       FROM dev_storage_files WHERE id = ?`,
      cleanId,
    )[0];
    return row ? this.mapStorageFileRow(row) : null;
  }

  storageGetFile(id: string): { bytes: Uint8Array; metadata: StorageFileMetadata } | null {
    const metadata = this.storageGetMetadata(id);
    if (!metadata) return null;
    const bytes = this.blobs.getFile(metadata.storageId);
    if (!bytes) return null;
    return { bytes, metadata };
  }

  storageListFiles(opts?: { limit?: number; prefix?: string }): StorageFileMetadata[] {
    const limit = Math.max(1, Math.min(200, Math.floor(opts?.limit ?? 50)));
    const prefix = typeof opts?.prefix === "string" && opts.prefix.length > 0 ? opts.prefix : null;
    let rows: Array<{
      id: string;
      content_type: string;
      size_bytes: number;
      sha256: string;
      access: string;
      metadata_json: string | null;
      owner_id: string | null;
      created_at: number;
    }>;
    if (prefix) {
      const escaped = prefix.replace(/[\\%_]/g, "\\$&");
      rows = this.all(
        `SELECT id, content_type, size_bytes, sha256, access, metadata_json, owner_id, created_at
         FROM dev_storage_files
         WHERE id LIKE ? ESCAPE '\\'
         ORDER BY created_at DESC, id DESC
         LIMIT ?`,
        `${escaped}%`,
        limit,
      );
    } else {
      rows = this.all(
        `SELECT id, content_type, size_bytes, sha256, access, metadata_json, owner_id, created_at
         FROM dev_storage_files
         ORDER BY created_at DESC, id DESC
         LIMIT ?`,
        limit,
      );
    }
    return rows.map((r) => this.mapStorageFileRow(r));
  }

  storageDeleteFile(id: string): boolean {
    const cleanId = typeof id === "string" ? id.trim() : "";
    if (!cleanId) return false;
    const existing = this.storageGetMetadata(cleanId);
    if (!existing) return false;
    this.run(`DELETE FROM dev_storage_files WHERE id = ?`, cleanId);
    this.blobs.deleteFile(cleanId);
    return true;
  }

  storageCreateMultipart(input: StorageCreateMultipartInput): MultipartUploadInit {
    const uploadId = `mpu_${randomUUID().replace(/-/g, "")}`;
    const contentType =
      typeof input.contentType === "string" && input.contentType.trim().length > 0
        ? input.contentType.trim()
        : "application/octet-stream";
    const access = normalizeStorageAccess(input.access);
    const metadataJson =
      input.metadata && typeof input.metadata === "object" && !Array.isArray(input.metadata)
        ? JSON.stringify(input.metadata)
        : null;
    const ownerId =
      typeof input.ownerId === "string" && input.ownerId.trim().length > 0
        ? input.ownerId.trim()
        : null;
    const now = Date.now();

    this.run(
      `INSERT INTO dev_storage_multiparts
        (upload_id, content_type, access, metadata_json, owner_id, expires_at, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
      uploadId,
      contentType,
      access,
      metadataJson,
      ownerId,
      input.expiresAt,
      now,
    );

    return {
      uploadId,
      contentType,
      maxPartBytes: DEFAULT_MAX_PART_BYTES,
      expiresAt: input.expiresAt,
    };
  }

  storageUploadPart(
    uploadId: string,
    partNumber: number,
    bytes: Uint8Array,
    maxStorageBytes?: number,
  ): MultipartPartResult {
    const cleanId = typeof uploadId === "string" ? uploadId.trim() : "";
    if (!cleanId) {
      throw new AndromedusError("invalid", "uploadId must be a non-empty string.");
    }
    if (!Number.isInteger(partNumber) || partNumber < 1 || partNumber > 10_000) {
      throw new AndromedusError("invalid", "partNumber must be an integer between 1 and 10000.");
    }
    const mp = this.all<{ upload_id: string; expires_at: number }>(
      `SELECT upload_id, expires_at FROM dev_storage_multiparts WHERE upload_id = ?`,
      cleanId,
    )[0];
    if (!mp) {
      throw new AndromedusError("not_found", `Multipart upload ${JSON.stringify(cleanId)} not found.`, {
        status: 404,
      });
    }
    if (Number(mp.expires_at) <= Date.now()) {
      throw new AndromedusError("invalid", `Multipart upload ${JSON.stringify(cleanId)} has expired.`);
    }

    const buf = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
    if (maxStorageBytes !== undefined) {
      const otherRow = this.all<{ total: number | null }>(
        `SELECT SUM(size_bytes) AS total FROM dev_storage_multipart_parts WHERE upload_id = ? AND part_number != ?`,
        cleanId,
        partNumber,
      )[0];
      const pendingBytes = (Number(otherRow?.total ?? 0) || 0) + buf.byteLength;
      const used = this.storageTotalBytes();
      if (used + pendingBytes > maxStorageBytes) {
        throw new AndromedusError(
          "limit_exceeded",
          `Storage quota exceeded (${used + pendingBytes} bytes > max ${maxStorageBytes} bytes).`,
          { status: 429 },
        );
      }
    }

    const etag = sha256Hex(buf);
    this.blobs.putPart(cleanId, partNumber, buf);
    this.run(
      `INSERT OR REPLACE INTO dev_storage_multipart_parts
        (upload_id, part_number, etag, size_bytes)
       VALUES (?, ?, ?, ?)`,
      cleanId,
      partNumber,
      etag,
      buf.byteLength,
    );

    return {
      partNumber,
      etag,
      sizeBytes: buf.byteLength,
    };
  }

  storageCompleteMultipart(
    uploadId: string,
    parts: ReadonlyArray<{ partNumber: number; etag: string }>,
    maxStorageBytes?: number,
  ): StorageFileMetadata {
    const cleanId = typeof uploadId === "string" ? uploadId.trim() : "";
    if (!cleanId) {
      throw new AndromedusError("invalid", "uploadId must be a non-empty string.");
    }
    const mp = this.all<{
      upload_id: string;
      content_type: string;
      access: string;
      metadata_json: string | null;
      owner_id: string | null;
      expires_at: number;
    }>(`SELECT * FROM dev_storage_multiparts WHERE upload_id = ?`, cleanId)[0];
    if (!mp) {
      throw new AndromedusError("not_found", `Multipart upload ${JSON.stringify(cleanId)} not found.`, {
        status: 404,
      });
    }

    const uploadedRows = this.all<{ part_number: number; etag: string; size_bytes: number }>(
      `SELECT part_number, etag, size_bytes FROM dev_storage_multipart_parts WHERE upload_id = ? ORDER BY part_number ASC`,
      cleanId,
    );

    let orderedParts = uploadedRows;
    if (Array.isArray(parts) && parts.length > 0) {
      const byPart = new Map(uploadedRows.map((r) => [Number(r.part_number), r]));
      const sortedReq = [...parts].sort((a, b) => a.partNumber - b.partNumber);
      orderedParts = sortedReq.map((req) => {
        const found = byPart.get(req.partNumber);
        if (!found) {
          throw new AndromedusError("invalid", `Multipart part ${req.partNumber} has not been uploaded.`);
        }
        if (req.etag && found.etag !== req.etag) {
          throw new AndromedusError("conflict", `Multipart part ${req.partNumber} etag mismatch.`, {
            status: 409,
          });
        }
        return found;
      });
    }

    if (orderedParts.length === 0) {
      throw new AndromedusError("invalid", "Cannot complete multipart upload with zero parts.");
    }

    const chunks: Uint8Array[] = [];
    let totalBytes = 0;
    for (const part of orderedParts) {
      const data = this.blobs.getPart(cleanId, Number(part.part_number));
      if (!data) {
        throw new AndromedusError("not_found", `Multipart part ${part.part_number} data missing.`, {
          status: 404,
        });
      }
      chunks.push(data);
      totalBytes += data.byteLength;
    }

    const combined = new Uint8Array(totalBytes);
    let offset = 0;
    for (const chunk of chunks) {
      combined.set(chunk, offset);
      offset += chunk.byteLength;
    }

    let metadata: Record<string, unknown> | undefined;
    if (mp.metadata_json) {
      try {
        const parsed = JSON.parse(mp.metadata_json);
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          metadata = parsed as Record<string, unknown>;
        }
      } catch {
        // Ignore
      }
    }

    const stored = this.storagePutFile({
      bytes: combined,
      contentType: mp.content_type,
      access: normalizeStorageAccess(mp.access as StorageAccess),
      metadata,
      ownerId: mp.owner_id,
      maxStorageBytes,
    });

    this.run(`DELETE FROM dev_storage_multipart_parts WHERE upload_id = ?`, cleanId);
    this.run(`DELETE FROM dev_storage_multiparts WHERE upload_id = ?`, cleanId);
    this.blobs.deleteUploadParts(cleanId);

    return stored;
  }

  storageAbortMultipart(uploadId: string): boolean {
    const cleanId = typeof uploadId === "string" ? uploadId.trim() : "";
    if (!cleanId) return false;
    const mp = this.all<{ upload_id: string }>(
      `SELECT upload_id FROM dev_storage_multiparts WHERE upload_id = ?`,
      cleanId,
    )[0];
    if (!mp) return false;
    this.run(`DELETE FROM dev_storage_multipart_parts WHERE upload_id = ?`, cleanId);
    this.run(`DELETE FROM dev_storage_multiparts WHERE upload_id = ?`, cleanId);
    this.blobs.deleteUploadParts(cleanId);
    return true;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    try {
      this.db.close();
    } catch {
      // Ignore double-close
    }
  }
}

// ---------------------------------------------------------------------------
// JSON file fallback storage (for Node 18-21 without built-in SQLite)
// ---------------------------------------------------------------------------

interface StoredChangeLogRow {
  seq: number;
  table: string;
  op: RowChange["op"];
  id: string;
  before: Record<string, unknown> | null;
  after: Record<string, unknown> | null;
  source: string;
  createdAt: number;
}

interface StoredCdcDedupRow {
  idempotencyKey: string;
  commitSeq: number;
  createdAt: number;
}

interface StoredJsonSnapshotRow {
  id: string;
  label: string | null;
  schemaVersion: number;
  tableCount: number;
  rowCount: number;
  sizeBytes: number;
  payloadJson: string;
  createdAt: number;
}

interface StoredJsonMultipartRow {
  uploadId: string;
  contentType: string;
  access: StorageAccess;
  metadata?: Record<string, unknown>;
  ownerId: string | null;
  expiresAt: number;
  createdAt: number;
}

interface StoredJsonMultipartPartRow {
  uploadId: string;
  partNumber: number;
  etag: string;
  sizeBytes: number;
}

interface JsonStorageSnapshot {
  version: 1;
  nextLogId: number;
  nextWorkflowEventId: number;
  latestChangeSeq: number;
  topicSeq: Record<string, number>;
  events: StoredEventRow[];
  kv: StoredKvRow[];
  logs: StoredLogRow[];
  computeJobs: Array<{ project: string; id: string; record: string }>;
  jobs: StoredJobRow[];
  queueMessages: StoredQueueMessageRow[];
  queueDlq: StoredDlqRow[];
  workflows: StoredWorkflowRow[];
  workflowSteps: StoredWorkflowStepRow[];
  workflowEvents: StoredWorkflowEventRow[];
  appSchema: { version: number; snapshot: SchemaSnapshot | null; updatedAt: number | null };
  appManifest: { version: string | null; updatedAt: number | null; manifest: Record<string, unknown> | null };
  appTables: Record<string, Record<string, unknown>[]>;
  changeLog: StoredChangeLogRow[];
  cdcCursors: StoredCdcCursor[];
  cdcDedup: StoredCdcDedupRow[];
  schemaHistory: SchemaHistoryEntry[];
  snapshots: StoredJsonSnapshotRow[];
  storageFiles: StorageFileMetadata[];
  storageMultiparts: StoredJsonMultipartRow[];
  storageMultipartParts: StoredJsonMultipartPartRow[];
}

function emptyJsonSnapshot(): JsonStorageSnapshot {
  return {
    version: 1,
    nextLogId: 1,
    nextWorkflowEventId: 1,
    latestChangeSeq: 0,
    topicSeq: {},
    events: [],
    kv: [],
    logs: [],
    computeJobs: [],
    jobs: [],
    queueMessages: [],
    queueDlq: [],
    workflows: [],
    workflowSteps: [],
    workflowEvents: [],
    appSchema: { version: 0, snapshot: null, updatedAt: null },
    appManifest: { version: null, updatedAt: null, manifest: null },
    appTables: {},
    changeLog: [],
    cdcCursors: [],
    cdcDedup: [],
    schemaHistory: [],
    snapshots: [],
    storageFiles: [],
    storageMultiparts: [],
    storageMultipartParts: [],
  };
}

export function resolveJsonFallbackPath(dbPath: string): string {
  if (dbPath === ":memory:") return ":memory:";
  const base = basename(dbPath);
  const dir = dirname(dbPath);
  if (base === "dev.db") {
    return join(dir, "dev-state.json");
  }
  if (base.endsWith(".db") || base.endsWith(".sqlite")) {
    return join(dir, `${base.replace(/\.(db|sqlite)$/, "")}.json`);
  }
  return dbPath;
}

class JsonDevStorage implements DevStorage {
  readonly backend = "json" as const;
  readonly path: string;
  private data: JsonStorageSnapshot;
  private readonly blobs: LocalBlobStore;
  private readonly txLocal = new AsyncLocalStorage<boolean>();
  private txQueue: Promise<void> = Promise.resolve();
  private inTransaction = false;

  constructor(filePath: string) {
    this.path = filePath;
    this.blobs = new LocalBlobStore(filePath);
    this.data = emptyJsonSnapshot();
    if (filePath !== ":memory:" && existsSync(filePath)) {
      try {
        const raw = readFileSync(filePath, "utf8");
        const parsed = JSON.parse(raw) as Partial<JsonStorageSnapshot>;
        if (parsed && typeof parsed === "object") {
          this.data = {
            ...emptyJsonSnapshot(),
            ...parsed,
          };
        }
      } catch {
        this.data = emptyJsonSnapshot();
      }
    }
  }

  private persist(): void {
    if (this.path === ":memory:" || this.inTransaction) return;
    mkdirSync(dirname(this.path), { recursive: true });
    const tmp = `${this.path}.tmp`;
    writeFileSync(tmp, JSON.stringify(this.data), "utf8");
    renameSync(tmp, this.path);
  }

  private topicKey(hub: string, topic: string): string {
    return `${hub}\0${topic}`;
  }

  appendEvent(
    hub: string,
    topic: string,
    kind: "delta" | "invalidate",
    event: string,
    payloadJson: string,
    ts: number,
    maxRing: number,
  ): number {
    const tk = this.topicKey(hub, topic);
    const seq = (this.data.topicSeq[tk] ?? 0) + 1;
    this.data.topicSeq[tk] = seq;
    this.data.events.push({ seq, hub, topic, kind, event, payload: payloadJson, createdAt: ts });
    const cutoff = seq - Math.max(1, Math.floor(maxRing));
    if (cutoff > 0) {
      this.data.events = this.data.events.filter((e) => !(e.hub === hub && e.topic === topic && e.seq <= cutoff));
    }
    this.persist();
    return seq;
  }

  latestSeq(hub: string, topic: string): number {
    return this.data.topicSeq[this.topicKey(hub, topic)] ?? 0;
  }

  earliestSeq(hub: string, topic: string): number | null {
    let min: number | null = null;
    for (const e of this.data.events) {
      if (e.hub === hub && e.topic === topic) {
        if (min === null || e.seq < min) min = e.seq;
      }
    }
    return min;
  }

  getEventsSince(hub: string, topic: string, since: number): StoredEventRow[] {
    const floor = Math.floor(since);
    return this.data.events
      .filter((e) => e.hub === hub && e.topic === topic && e.seq > floor)
      .sort((a, b) => a.seq - b.seq);
  }

  kvGet(hub: string, key: string, now: number): StoredKvRow | null {
    const idx = this.data.kv.findIndex((r) => r.hub === hub && r.key === key);
    if (idx === -1) return null;
    const row = this.data.kv[idx]!;
    if (row.expiresAt !== null && row.expiresAt <= now) {
      this.data.kv.splice(idx, 1);
      this.persist();
      return null;
    }
    return { ...row };
  }

  kvSet(
    hub: string,
    key: string,
    valueJson: string,
    expiresAt: number | null,
    now: number,
    expectedVersion?: number,
  ): StoredKvRow {
    const existing = this.kvGet(hub, key, now);
    if (expectedVersion !== undefined) {
      if (expectedVersion === 0 && existing !== null) {
        throw new DurangoLiveError(
          "conflict",
          `State key ${JSON.stringify(key)} already exists (version ${existing.version}).`,
          { status: 409 },
        );
      }
      if (expectedVersion > 0 && (!existing || existing.version !== expectedVersion)) {
        throw new DurangoLiveError(
          "conflict",
          `Version conflict for state key ${JSON.stringify(key)}: expected ${expectedVersion}, got ${existing ? existing.version : 0}.`,
          { status: 409 },
        );
      }
    }
    const nextVersion = existing ? existing.version + 1 : 1;
    const next: StoredKvRow = {
      hub,
      key,
      value: valueJson,
      version: nextVersion,
      expiresAt,
      updatedAt: now,
    };
    const idx = this.data.kv.findIndex((r) => r.hub === hub && r.key === key);
    if (idx !== -1) {
      this.data.kv[idx] = next;
    } else {
      this.data.kv.push(next);
    }
    this.persist();
    return { ...next };
  }

  kvDelete(hub: string, key: string, now: number): boolean {
    const existing = this.kvGet(hub, key, now);
    this.data.kv = this.data.kv.filter((r) => !(r.hub === hub && r.key === key));
    if (existing) this.persist();
    return existing !== null;
  }

  kvList(hub: string, prefix: string, limit: number, now: number): StoredKvRow[] {
    return this.data.kv
      .filter(
        (r) =>
          r.hub === hub &&
          !r.key.startsWith("__rl:") &&
          r.key.startsWith(prefix) &&
          (r.expiresAt === null || r.expiresAt > now),
      )
      .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
      .slice(0, limit)
      .map((r) => ({ ...r }));
  }

  kvCount(hub: string, now: number): number {
    return this.data.kv.filter(
      (r) => r.hub === hub && !r.key.startsWith("__rl:") && (r.expiresAt === null || r.expiresAt > now),
    ).length;
  }

  logAppend(hub: string, key: string, itemJson: string, ts: number, maxItems: number): StoredLogRow {
    const id = this.data.nextLogId++;
    const entry: StoredLogRow = { id, hub, key, item: itemJson, ts };
    this.data.logs.push(entry);
    const matching = this.data.logs.filter((l) => l.hub === hub && l.key === key);
    if (matching.length > maxItems) {
      const dropIds = new Set(matching.slice(0, matching.length - maxItems).map((l) => l.id));
      this.data.logs = this.data.logs.filter((l) => !dropIds.has(l.id));
    }
    this.persist();
    return { ...entry };
  }

  logGet(hub: string, key: string, limit: number): StoredLogRow[] {
    const matching = this.data.logs.filter((l) => l.hub === hub && l.key === key).sort((a, b) => a.id - b.id);
    return matching.slice(-limit).map((r) => ({ ...r }));
  }

  computeLoad(project: string): string[] {
    return this.data.computeJobs.filter(row => row.project === project).map(row => row.record);
  }

  computeWrite(project: string, id: string, record: string | null): void {
    this.data.computeJobs = this.data.computeJobs.filter(row => row.project !== project || row.id !== id);
    if (record !== null) this.data.computeJobs.push({ project, id, record });
    this.persist();
  }

  jobUpsert(job: StoredJobRow): StoredJobRow {
    const idx = this.data.jobs.findIndex((j) => j.hub === job.hub && j.id === job.id);
    if (idx !== -1) {
      const prev = this.data.jobs[idx]!;
      this.data.jobs[idx] = { ...job, createdAt: prev.createdAt };
    } else {
      this.data.jobs.push({ ...job });
    }
    this.persist();
    return { ...this.data.jobs.find((j) => j.hub === job.hub && j.id === job.id)! };
  }

  jobGet(hub: string, id: string): StoredJobRow | null {
    const found = this.data.jobs.find((j) => j.hub === hub && j.id === id);
    return found ? { ...found } : null;
  }

  jobList(hub: string, filter?: { status?: JobStatus; name?: string; limit?: number }): StoredJobRow[] {
    const limit = Math.max(1, Math.min(200, Math.floor(filter?.limit ?? 50)));
    return this.data.jobs
      .filter((j) => {
        if (j.hub !== hub) return false;
        if (filter?.status && j.status !== filter.status) return false;
        if (filter?.name && j.name !== filter.name) return false;
        return true;
      })
      .sort((a, b) => a.runAt - b.runAt)
      .slice(0, limit)
      .map((j) => ({ ...j }));
  }

  jobCancel(hub: string, id: string, now: number): boolean {
    const found = this.data.jobs.find((j) => j.hub === hub && j.id === id);
    if (!found || (found.status !== "scheduled" && found.status !== "running")) return false;
    found.status = "canceled";
    found.updatedAt = now;
    this.persist();
    return true;
  }

  jobCountPending(hub: string): number {
    return this.data.jobs.filter((j) => j.hub === hub && (j.status === "scheduled" || j.status === "running")).length;
  }

  jobResetStaleRunning(staleBeforeMs: number, now: number): void {
    let changed = false;
    for (const j of this.data.jobs) {
      if (j.status === "running" && j.updatedAt <= staleBeforeMs) {
        j.status = "scheduled";
        j.updatedAt = now;
        changed = true;
      }
    }
    if (changed) this.persist();
  }

  jobListDue(now: number, limit: number): StoredJobRow[] {
    return this.data.jobs
      .filter((j) => j.status === "scheduled" && j.runAt <= now)
      .sort((a, b) => a.runAt - b.runAt)
      .slice(0, limit)
      .map((j) => ({ ...j }));
  }

  jobUpdate(
    hub: string,
    id: string,
    patch: Partial<Pick<StoredJobRow, "status" | "attempts" | "runAt" | "lastError" | "updatedAt">>,
  ): void {
    const found = this.data.jobs.find((j) => j.hub === hub && j.id === id);
    if (!found) return;
    Object.assign(found, patch);
    this.persist();
  }

  jobPruneFinished(hub: string, retainCount: number): void {
    const finished = this.data.jobs
      .filter((j) => j.hub === hub && (j.status === "completed" || j.status === "failed" || j.status === "canceled"))
      .sort((a, b) => b.updatedAt - a.updatedAt);
    if (finished.length <= retainCount) return;
    const dropIds = new Set(finished.slice(retainCount).map((j) => j.id));
    this.data.jobs = this.data.jobs.filter((j) => !(j.hub === hub && dropIds.has(j.id)));
    this.persist();
  }

  queueFindByIdempotencyKey(hub: string, queue: string, idempotencyKey: string): string | null {
    const found = this.data.queueMessages.find(
      (m) => m.hub === hub && m.queue === queue && m.idempotencyKey === idempotencyKey,
    );
    return found ? found.id : null;
  }

  queueInsert(msg: StoredQueueMessageRow): void {
    this.data.queueMessages.push({ ...msg });
    this.persist();
  }

  queueStats(hub: string, queue: string, now: number): QueueStats {
    let pending = 0;
    let delayed = 0;
    let processing = 0;
    for (const m of this.data.queueMessages) {
      if (m.hub !== hub || m.queue !== queue) continue;
      if (m.status === "processing") processing += 1;
      else if (m.availableAt <= now) pending += 1;
      else delayed += 1;
    }
    const deadLettered = this.data.queueDlq.filter((d) => d.hub === hub && d.queue === queue).length;
    return { queue, pending, delayed, processing, deadLettered };
  }

  queueCountPending(hub: string): number {
    return this.data.queueMessages.filter((m) => m.hub === hub).length;
  }

  queueCountDlq(hub: string): number {
    return this.data.queueDlq.filter((d) => d.hub === hub).length;
  }

  queueListDlq(hub: string, queue: string, limit: number): StoredDlqRow[] {
    return this.data.queueDlq
      .filter((d) => d.hub === hub && d.queue === queue)
      .sort((a, b) => b.deadLetteredAt - a.deadLetteredAt)
      .slice(0, limit)
      .map((d) => ({ ...d }));
  }

  private replayDlqItem(row: StoredDlqRow, now: number, defaultMaxRetries: number): void {
    const exists = this.data.queueMessages.some((m) => m.hub === row.hub && m.id === row.id);
    this.data.queueMessages.push({
      hub: row.hub,
      id: exists ? randomUUID() : row.id,
      queue: row.queue,
      body: row.body,
      status: "pending",
      attempts: 0,
      maxRetries: defaultMaxRetries,
      availableAt: now,
      lockedUntil: null,
      idempotencyKey: null,
      webhookUrl: row.webhookUrl,
      lastError: null,
      createdAt: row.originalCreatedAt,
      updatedAt: now,
    });
    this.data.queueDlq = this.data.queueDlq.filter((d) => !(d.hub === row.hub && d.id === row.id));
  }

  queueReplayDlq(hub: string, queue: string, id: string, now: number, defaultMaxRetries: number): boolean {
    const found = this.data.queueDlq.find((d) => d.hub === hub && d.queue === queue && d.id === id);
    if (!found) return false;
    this.replayDlqItem(found, now, defaultMaxRetries);
    this.persist();
    return true;
  }

  queueReplayAllDlq(hub: string, queue: string, limit: number, now: number, defaultMaxRetries: number): number {
    const matching = this.data.queueDlq
      .filter((d) => d.hub === hub && d.queue === queue)
      .sort((a, b) => a.deadLetteredAt - b.deadLetteredAt)
      .slice(0, limit);
    if (matching.length === 0) return 0;
    for (const row of matching) {
      this.replayDlqItem(row, now, defaultMaxRetries);
    }
    this.persist();
    return matching.length;
  }

  queuePurgeDlq(hub: string, queue: string): number {
    const before = this.data.queueDlq.length;
    this.data.queueDlq = this.data.queueDlq.filter((d) => !(d.hub === hub && d.queue === queue));
    const purged = before - this.data.queueDlq.length;
    if (purged > 0) this.persist();
    return purged;
  }

  queueReleaseExpiredLocks(now: number): void {
    let changed = false;
    for (const m of this.data.queueMessages) {
      if (m.status === "processing" && m.lockedUntil !== null && m.lockedUntil <= now) {
        m.status = "pending";
        m.lockedUntil = null;
        m.availableAt = now;
        m.updatedAt = now;
        changed = true;
      }
    }
    if (changed) this.persist();
  }

  queueListDueWithWebhook(now: number, limit: number): StoredQueueMessageRow[] {
    return this.data.queueMessages
      .filter((m) => m.status === "pending" && m.availableAt <= now && m.webhookUrl !== null)
      .sort((a, b) => a.availableAt - b.availableAt)
      .slice(0, limit)
      .map((m) => ({ ...m }));
  }

  queueClaimMessage(hub: string, id: string, attempts: number, lockedUntil: number, now: number): boolean {
    const m = this.data.queueMessages.find((item) => item.hub === hub && item.id === id);
    if (!m || m.status !== "pending") return false;
    m.status = "processing";
    m.attempts = attempts;
    m.lockedUntil = lockedUntil;
    m.updatedAt = now;
    this.persist();
    return true;
  }

  queueAckMessage(hub: string, id: string): void {
    this.data.queueMessages = this.data.queueMessages.filter((m) => !(m.hub === hub && m.id === id));
    this.persist();
  }

  queueRetryMessage(hub: string, id: string, availableAt: number, lastError: string | null, now: number): void {
    const m = this.data.queueMessages.find((item) => item.hub === hub && item.id === id);
    if (!m) return;
    m.status = "pending";
    m.availableAt = availableAt;
    m.lockedUntil = null;
    m.lastError = lastError;
    m.updatedAt = now;
    this.persist();
  }

  queueMoveToDlq(row: StoredQueueMessageRow, attempts: number, lastError: string | null, now: number): void {
    this.data.queueDlq = this.data.queueDlq.filter((d) => !(d.hub === row.hub && d.id === row.id));
    this.data.queueDlq.push({
      hub: row.hub,
      id: row.id,
      queue: row.queue,
      body: row.body,
      attempts,
      lastError,
      webhookUrl: row.webhookUrl,
      originalCreatedAt: row.createdAt,
      deadLetteredAt: now,
    });
    this.data.queueMessages = this.data.queueMessages.filter((m) => !(m.hub === row.hub && m.id === row.id));
    this.persist();
  }

  workflowCreate(row: StoredWorkflowRow): void {
    this.data.workflows.push({ ...row });
    this.persist();
  }

  workflowGet(hub: string, id: string): StoredWorkflowRow | null {
    const found = this.data.workflows.find((w) => w.hub === hub && w.id === id);
    return found ? { ...found } : null;
  }

  workflowGetSteps(hub: string, id: string): StoredWorkflowStepRow[] {
    return this.data.workflowSteps
      .filter((s) => s.hub === hub && s.instanceId === id)
      .sort((a, b) => a.startedAt - b.startedAt)
      .map((s) => ({ ...s }));
  }

  workflowGetStep(hub: string, instanceId: string, stepName: string): StoredWorkflowStepRow | null {
    const found = this.data.workflowSteps.find(
      (s) => s.hub === hub && s.instanceId === instanceId && s.stepName === stepName,
    );
    return found ? { ...found } : null;
  }

  workflowUpsertStep(row: StoredWorkflowStepRow): void {
    const idx = this.data.workflowSteps.findIndex(
      (s) => s.hub === row.hub && s.instanceId === row.instanceId && s.stepName === row.stepName,
    );
    if (idx !== -1) {
      this.data.workflowSteps[idx] = { ...row };
    } else {
      this.data.workflowSteps.push({ ...row });
    }
    this.persist();
  }

  workflowInsertEvent(hub: string, instanceId: string, eventType: string, payloadJson: string, now: number): number {
    const id = this.data.nextWorkflowEventId++;
    this.data.workflowEvents.push({
      id,
      hub,
      instanceId,
      eventType,
      payload: payloadJson,
      createdAt: now,
      consumedAt: null,
    });
    this.persist();
    return id;
  }

  workflowHasUnconsumedEvent(hub: string, instanceId: string, eventType: string): boolean {
    return this.data.workflowEvents.some(
      (e) => e.hub === hub && e.instanceId === instanceId && e.eventType === eventType && e.consumedAt === null,
    );
  }

  workflowUpdate(
    hub: string,
    id: string,
    patch: Partial<
      Pick<
        StoredWorkflowRow,
        | "status"
        | "output"
        | "error"
        | "wakeAt"
        | "waitingEventType"
        | "waitingStepName"
        | "waitingTimeoutAt"
        | "updatedAt"
        | "completedAt"
      >
    >,
  ): void {
    const found = this.data.workflows.find((w) => w.hub === hub && w.id === id);
    if (!found) return;
    Object.assign(found, patch);
    this.persist();
  }

  workflowCountActive(hub: string): number {
    return this.data.workflows.filter(
      (w) =>
        w.hub === hub &&
        (w.status === "queued" ||
          w.status === "running" ||
          w.status === "sleeping" ||
          w.status === "waiting" ||
          w.status === "paused"),
    ).length;
  }

  // -------------------------------------------------------------------------
  // Phase 2: App tables, schema, manifest, transactions & export (JSON fallback)
  // -------------------------------------------------------------------------

  private ensureJsonTable(table: string): { rows: Record<string, unknown>[]; snap: TableSnapshot | undefined } {
    validateTableName(table);
    const snap = this.data.appSchema.snapshot?.tables[table];
    const rows = this.data.appTables[table];
    if (!rows) {
      throw new AndromedusError("not_found", `Table "${table}" does not exist.`, { status: 404 });
    }
    return { rows, snap };
  }

  private assertJsonUniqueConstraints(
    table: string,
    snap: TableSnapshot | undefined,
    rows: Record<string, unknown>[],
    candidate: Record<string, unknown>,
    ignoreId?: string,
  ): void {
    for (const existing of rows) {
      if (ignoreId !== undefined && existing._id === ignoreId) continue;
      if (existing._id === candidate._id) {
        throw new AndromedusError("conflict", `Duplicate _id "${candidate._id}" on table "${table}".`, {
          status: 409,
        });
      }
      if (snap) {
        for (const idx of snap.indexes) {
          if (!idx.unique) continue;
          const allMatch = idx.fields.every((f) => deepEqual(existing[f], candidate[f]));
          const hasNonNull = idx.fields.some((f) => candidate[f] !== null && candidate[f] !== undefined);
          if (allMatch && hasNonNull) {
            throw new AndromedusError(
              "conflict",
              `Unique constraint violation on index "${idx.name}" of table "${table}".`,
              { status: 409 },
            );
          }
        }
      }
    }
  }

  appApplySchema(snapshot: SchemaSnapshot, opts?: AppApplySchemaOptions): AppApplySchemaResult {
    const prev = this.data.appSchema;
    if (opts?.expectedVersion !== undefined) {
      if (
        typeof opts.expectedVersion !== "number" ||
        !Number.isInteger(opts.expectedVersion) ||
        opts.expectedVersion < 0
      ) {
        throw new AndromedusError("invalid", "expectedVersion must be a non-negative integer.");
      }
      if (opts.expectedVersion !== prev.version) {
        throw new AndromedusError(
          "conflict",
          `Schema version conflict: expected version ${opts.expectedVersion}, but current version is ${prev.version}.`,
          { status: 409, details: { expectedVersion: opts.expectedVersion, currentVersion: prev.version } },
        );
      }
    }

    const compatibility = validateSchemaCompatibility(prev.snapshot, snapshot);
    if (!compatibility.safe && !opts?.allowBreaking) {
      throw new AndromedusError(
        "conflict",
        "Breaking schema migration blocked (pass allowBreaking: true to override).",
        { status: 409, details: { compatibility } },
      );
    }

    const diff = diffSchemas(prev.snapshot, snapshot, "sqlite", { includeFts: false });

    for (const tableName of Object.keys(snapshot.tables)) {
      if (!this.data.appTables[tableName]) {
        this.data.appTables[tableName] = [];
      }
    }

    const prevJson = prev.snapshot ? JSON.stringify(prev.snapshot) : null;
    const nextJson = JSON.stringify(snapshot);
    const now = Date.now();
    const nextVersion =
      prev.snapshot === null
        ? 1
        : prevJson === nextJson
          ? prev.version
          : prev.version + 1;

    this.data.appSchema = {
      version: nextVersion,
      snapshot: structuredClone(snapshot),
      updatedAt: now,
    };

    const historyEntry: SchemaHistoryEntry = {
      version: nextVersion,
      appliedAt: now,
      level: compatibility.level,
      statements: [...diff.statements],
      warnings: [...diff.warnings],
      snapshot: structuredClone(snapshot) as unknown as Record<string, unknown>,
    };
    const existingIdx = this.data.schemaHistory.findIndex((h) => h.version === nextVersion);
    if (existingIdx !== -1) {
      this.data.schemaHistory[existingIdx] = historyEntry;
    } else {
      this.data.schemaHistory.push(historyEntry);
    }

    this.persist();

    return {
      version: nextVersion,
      compatibility,
      appliedStatements: diff.statements,
      warnings: diff.warnings,
      destructiveChanges: diff.destructiveChanges,
      tables: Object.keys(snapshot.tables).sort(),
    };
  }

  appGetSchemaHistory(limit = 50): SchemaHistoryEntry[] {
    const capped = Math.max(1, Math.min(200, Math.floor(limit)));
    return [...this.data.schemaHistory]
      .sort((a, b) => b.version - a.version)
      .slice(0, capped)
      .map((h) => structuredClone(h));
  }

  appCreateSnapshot(label?: string): SnapshotMetadata {
    let cleanLabel: string | null = null;
    if (label !== undefined && label !== null) {
      if (typeof label !== "string" || label.trim().length > 128) {
        throw new AndromedusError("invalid", "Snapshot label must be a string up to 128 characters.");
      }
      cleanLabel = label.trim() || null;
    }

    const rec = this.data.appSchema;
    const schemaVersion = rec.version;
    const schemaSnapshot = rec.snapshot ? structuredClone(rec.snapshot) : null;
    const tablesData: Record<string, Record<string, unknown>[]> = {};
    let tableCount = 0;
    let rowCount = 0;

    if (schemaSnapshot) {
      for (const tableName of Object.keys(schemaSnapshot.tables).sort()) {
        validateTableName(tableName);
        const rows = (this.data.appTables[tableName] ?? []).map((r) => structuredClone(r));
        tablesData[tableName] = rows;
        tableCount += 1;
        rowCount += rows.length;
      }
    }

    const payloadJson = JSON.stringify({
      schemaVersion,
      snapshot: schemaSnapshot,
      tables: tablesData,
    });
    const sizeBytes = Buffer.byteLength(payloadJson, "utf8");
    const id = `snap_${randomUUID().replace(/-/g, "").slice(0, 16)}`;
    const createdAt = Date.now();

    this.data.snapshots.push({
      id,
      label: cleanLabel,
      schemaVersion,
      tableCount,
      rowCount,
      sizeBytes,
      payloadJson,
      createdAt,
    });

    if (this.data.snapshots.length > MAX_RETAINED_SNAPSHOTS) {
      this.data.snapshots = this.data.snapshots.slice(-MAX_RETAINED_SNAPSHOTS);
    }

    this.persist();

    return {
      id,
      label: cleanLabel,
      schemaVersion,
      tableCount,
      rowCount,
      sizeBytes,
      createdAt,
    };
  }

  appListSnapshots(limit = 25): SnapshotMetadata[] {
    const capped = Math.max(1, Math.min(100, Math.floor(limit)));
    return [...this.data.snapshots]
      .reverse()
      .sort((a, b) => b.createdAt - a.createdAt)
      .slice(0, capped)
      .map((s) => ({
        id: s.id,
        label: s.label,
        schemaVersion: s.schemaVersion,
        tableCount: s.tableCount,
        rowCount: s.rowCount,
        sizeBytes: s.sizeBytes,
        createdAt: s.createdAt,
      }));
  }

  appRestoreSnapshot(snapshotId: string): AppRestoreSnapshotResult {
    if (typeof snapshotId !== "string" || snapshotId.trim().length === 0) {
      throw new AndromedusError("invalid", "appRestoreSnapshot requires a non-empty snapshotId.");
    }
    const cleanId = snapshotId.trim();
    const snapRow = this.data.snapshots.find((s) => s.id === cleanId);
    if (!snapRow) {
      throw new AndromedusError("not_found", `Snapshot ${JSON.stringify(cleanId)} not found.`, { status: 404 });
    }

    let parsed: {
      schemaVersion?: number;
      snapshot?: SchemaSnapshot | null;
      tables?: Record<string, Record<string, unknown>[]>;
    };
    try {
      parsed = JSON.parse(snapRow.payloadJson) as typeof parsed;
    } catch {
      throw new AndromedusError("invalid", `Snapshot ${JSON.stringify(cleanId)} payload is corrupted.`);
    }

    const backup = structuredClone(this.data);
    const wasInTx = this.inTransaction;
    this.inTransaction = true;
    const restoredTables: string[] = [];
    let restoredRows = 0;
    const restoredChanges: RowChange[] = [];
    const ts = Date.now();

    try {
      if (parsed.snapshot) {
        this.appApplySchema(parsed.snapshot, { allowBreaking: true });
      }

      const tablesMap = parsed.tables && typeof parsed.tables === "object" ? parsed.tables : {};
      for (const [tableName, rows] of Object.entries(tablesMap)) {
        validateTableName(tableName);
        if (!this.data.appTables[tableName]) {
          this.data.appTables[tableName] = [];
        }
        const beforeRows = this.data.appTables[tableName]!.map((r) => structuredClone(r));
        const beforeById = new Map<string, Record<string, unknown>>();
        for (const r of beforeRows) {
          if (typeof r._id === "string") beforeById.set(r._id, r);
        }

        this.data.appTables[tableName] = [];
        restoredTables.push(tableName);

        const afterIds = new Set<string>();
        if (Array.isArray(rows)) {
          for (const row of rows) {
            if (!row || typeof row !== "object" || Array.isArray(row)) continue;
            const inserted = this.appInsert(tableName, row);
            restoredRows += 1;
            const rowId = String(inserted._id);
            afterIds.add(rowId);
            const prev = beforeById.get(rowId) ?? null;
            restoredChanges.push({
              table: tableName,
              op: prev ? "update" : "insert",
              id: rowId,
              before: prev,
              after: inserted,
              ts,
            });
          }
        }
        for (const [oldId, oldRow] of beforeById.entries()) {
          if (!afterIds.has(oldId)) {
            restoredChanges.push({
              table: tableName,
              op: "delete",
              id: oldId,
              before: oldRow,
              after: null,
              ts,
            });
          }
        }
      }

      if (restoredChanges.length > 0) {
        this.appRecordChanges(restoredChanges, { source: "snapshot_restore" });
      }

      this.inTransaction = wasInTx;
      this.persist();
    } catch (err) {
      this.data = backup;
      this.inTransaction = wasInTx;
      throw err;
    }

    return {
      ok: true,
      snapshotId: cleanId,
      restoredTables: restoredTables.sort(),
      restoredRows,
      schemaVersion: parsed.schemaVersion ?? snapRow.schemaVersion,
      restoredChanges,
    };
  }

  appSearch(table: string, opts: AppSearchOptions): AppSearchResult {
    const { rows, snap } = this.ensureJsonTable(table);
    if (!opts || typeof opts !== "object") {
      throw new AndromedusError("invalid", "appSearch requires options.");
    }
    if (typeof opts.query !== "string") {
      throw new AndromedusError("invalid", "appSearch requires a string query.");
    }
    const limit = Math.max(1, Math.min(200, Math.floor(opts.limit ?? 20)));
    const searchIndex = snap?.searchIndexes?.find(
      (si) => si.name.toLowerCase() === opts.indexName.toLowerCase(),
    );
    if (!searchIndex && !opts.searchField) {
      throw new AndromedusError(
        "not_found",
        `Search index "${opts.indexName}" not found on table "${table}".`,
        { status: 404 },
      );
    }
    const resolvedSearchField = opts.searchField ?? searchIndex!.searchField;
    const normalizedFilter = validateIndexFilter(
      table,
      snap,
      opts.filter,
      searchIndex?.filterFields,
    );

    const candidates =
      Object.keys(normalizedFilter).length > 0
        ? rows.filter((r) => matchesWhere(r, normalizedFilter)).map((r) => structuredClone(r))
        : rows.map((r) => structuredClone(r));
    const items = rankFullTextRows(candidates, resolvedSearchField, opts.query, limit);
    return { items, engine: "token" };
  }

  appVectorSearch(
    table: string,
    opts: AppVectorSearchOptions,
  ): Array<VectorSearchHit<Record<string, unknown>>> {
    const { rows, snap } = this.ensureJsonTable(table);
    if (!opts || typeof opts !== "object") {
      throw new AndromedusError("invalid", "appVectorSearch requires options.");
    }
    if (!Array.isArray(opts.vector) || opts.vector.length === 0) {
      throw new AndromedusError("invalid", "appVectorSearch requires a non-empty numeric vector.");
    }
    for (let i = 0; i < opts.vector.length; i++) {
      if (typeof opts.vector[i] !== "number" || !Number.isFinite(opts.vector[i])) {
        throw new AndromedusError("invalid", `Vector element at index ${i} must be a finite number.`);
      }
    }
    const metric: VectorMetric = opts.metric ?? "cosine";
    if (metric !== "cosine" && metric !== "dot" && metric !== "euclidean") {
      throw new AndromedusError("invalid", `Invalid vector similarity metric ${JSON.stringify(metric)}.`);
    }
    const limit = Math.max(1, Math.min(200, Math.floor(opts.limit ?? 10)));
    if (opts.minScore !== undefined && (typeof opts.minScore !== "number" || !Number.isFinite(opts.minScore))) {
      throw new AndromedusError("invalid", "minScore must be a finite number.");
    }

    const vectorIndex = snap?.vectorIndexes?.find(
      (vi) => vi.name.toLowerCase() === opts.indexName.toLowerCase(),
    );
    if (!vectorIndex) {
      throw new AndromedusError(
        "not_found",
        `Vector index "${opts.indexName}" not found on table "${table}".`,
        { status: 404 },
      );
    }
    if (opts.vector.length !== vectorIndex.dimensions) {
      throw new AndromedusError(
        "invalid",
        `Query vector length (${opts.vector.length}) does not match vector index "${vectorIndex.name}" dimensions (${vectorIndex.dimensions}).`,
      );
    }

    const normalizedFilter = validateIndexFilter(
      table,
      snap,
      opts.filter,
      vectorIndex.filterFields,
    );
    const candidates =
      Object.keys(normalizedFilter).length > 0
        ? rows.filter((r) => matchesWhere(r, normalizedFilter)).map((r) => structuredClone(r))
        : rows.map((r) => structuredClone(r));

    return scoreVectorCandidates(
      candidates,
      vectorIndex.vectorField,
      vectorIndex.dimensions,
      opts.vector,
      metric,
      limit,
      opts.minScore,
    );
  }

  appGetSchema(): AppSchemaInfo {
    const rec = this.data.appSchema;
    const tableNames = rec.snapshot ? Object.keys(rec.snapshot.tables).sort() : [];
    return {
      version: rec.version,
      snapshot: rec.snapshot ? structuredClone(rec.snapshot) : null,
      updatedAt: rec.updatedAt,
      tables: tableNames.map((name) => ({
        name,
        rowCount: this.data.appTables[name]?.length ?? 0,
      })),
    };
  }

  appSetManifest(manifest: Record<string, unknown>, version?: string): AppManifestRecord {
    const resolvedVersion =
      typeof version === "string" && version.trim().length > 0
        ? version.trim()
        : typeof manifest.version === "string" && manifest.version.trim().length > 0
          ? manifest.version.trim()
          : String(Date.now());
    const now = Date.now();
    this.data.appManifest = {
      version: resolvedVersion,
      updatedAt: now,
      manifest: structuredClone(manifest),
    };
    this.persist();
    return {
      version: resolvedVersion,
      updatedAt: now,
      manifest: structuredClone(manifest),
    };
  }

  appGetManifest(): AppManifestInfo {
    const rec = this.data.appManifest;
    return {
      version: rec.version,
      updatedAt: rec.updatedAt,
      manifest: rec.manifest ? structuredClone(rec.manifest) : null,
    };
  }

  appInsert(table: string, doc: Record<string, unknown>): Record<string, unknown> {
    const { rows, snap } = this.ensureJsonTable(table);
    const id =
      typeof doc._id === "string" && doc._id.trim().length > 0
        ? doc._id.trim()
        : randomUUID();
    const creationTime =
      typeof doc._creationTime === "number" && Number.isFinite(doc._creationTime)
        ? doc._creationTime
        : Date.now();

    const record: Record<string, unknown> = { _id: id, _creationTime: creationTime };
    if (snap) {
      for (const col of snap.columns) {
        const val = doc[col.name];
        if (val === undefined) {
          if (!col.optional && !col.nullable) {
            throw new AndromedusError("invalid", `Missing required column "${col.name}" on table "${table}".`);
          }
          if (col.nullable && !col.optional) {
            record[col.name] = null;
          }
        } else {
          record[col.name] = structuredClone(val);
        }
      }
    } else {
      for (const [k, v] of Object.entries(doc)) {
        if (k === "_id" || k === "_creationTime") continue;
        if (v !== undefined) record[k] = structuredClone(v);
      }
    }

    this.assertJsonUniqueConstraints(table, snap, rows, record);
    rows.push(record);
    this.persist();
    return structuredClone(record);
  }

  appGet(table: string, id: string): Record<string, unknown> | null {
    const { rows } = this.ensureJsonTable(table);
    const found = rows.find((r) => r._id === id);
    return found ? structuredClone(found) : null;
  }

  appPatchWithBefore(
    table: string,
    id: string,
    patch: Record<string, unknown>,
  ): { before: Record<string, unknown>; after: Record<string, unknown> } {
    const { rows, snap } = this.ensureJsonTable(table);
    const idx = rows.findIndex((r) => r._id === id);
    if (idx === -1) {
      throw new AndromedusError(
        "not_found",
        `Document "${id}" not found in table "${table}".`,
        { status: 404 },
      );
    }
    const existing = rows[idx]!;
    const before = structuredClone(existing);
    const next: Record<string, unknown> = structuredClone(existing);
    const colNames = snap ? new Set(snap.columns.map((c) => c.name)) : null;

    for (const [k, v] of Object.entries(patch)) {
      if (k === "_id" || k === "_creationTime") continue;
      if (colNames && !colNames.has(k)) continue;
      if (v === undefined) {
        delete next[k];
      } else {
        next[k] = structuredClone(v);
      }
    }

    this.assertJsonUniqueConstraints(table, snap, rows, next, id);
    rows[idx] = next;
    this.persist();
    return { before, after: structuredClone(next) };
  }

  appPatch(table: string, id: string, patch: Record<string, unknown>): Record<string, unknown> {
    return this.appPatchWithBefore(table, id, patch).after;
  }

  appReplaceWithBefore(
    table: string,
    id: string,
    doc: Record<string, unknown>,
  ): { before: Record<string, unknown>; after: Record<string, unknown> } {
    const { rows, snap } = this.ensureJsonTable(table);
    const idx = rows.findIndex((r) => r._id === id);
    if (idx === -1) {
      throw new AndromedusError(
        "not_found",
        `Document "${id}" not found in table "${table}".`,
        { status: 404 },
      );
    }
    const existing = rows[idx]!;
    const before = structuredClone(existing);
    const next: Record<string, unknown> = {
      _id: existing._id,
      _creationTime: existing._creationTime,
    };

    if (snap) {
      for (const col of snap.columns) {
        const val = doc[col.name];
        if (val !== undefined) {
          next[col.name] = structuredClone(val);
        } else if (col.nullable && !col.optional) {
          next[col.name] = null;
        }
      }
    } else {
      for (const [k, v] of Object.entries(doc)) {
        if (k === "_id" || k === "_creationTime") continue;
        if (v !== undefined) next[k] = structuredClone(v);
      }
    }

    this.assertJsonUniqueConstraints(table, snap, rows, next, id);
    rows[idx] = next;
    this.persist();
    return { before, after: structuredClone(next) };
  }

  appReplace(table: string, id: string, doc: Record<string, unknown>): Record<string, unknown> {
    return this.appReplaceWithBefore(table, id, doc).after;
  }

  appDeleteWithBefore(table: string, id: string): Record<string, unknown> | null {
    const { rows } = this.ensureJsonTable(table);
    const idx = rows.findIndex((r) => r._id === id);
    if (idx === -1) return null;
    const before = structuredClone(rows[idx]!);
    rows.splice(idx, 1);
    this.persist();
    return before;
  }

  appDelete(table: string, id: string): boolean {
    return this.appDeleteWithBefore(table, id) !== null;
  }

  appQuery(table: string, plan?: AppQueryPlan): AppQueryResult {
    const { rows, snap } = this.ensureJsonTable(table);
    const indexFields = plan?.index
      ? validateQueryIndex(table, snap, plan.index.name)
      : null;

    let docs = rows.map((r) => structuredClone(r));

    if (plan?.index && plan.index.clauses.length > 0) {
      const clauses = plan.index.clauses;
      docs = docs.filter((d) => matchesIndexClauses(d, clauses));
    }
    if (plan?.where) {
      const where = plan.where;
      docs = docs.filter((d) => matchesWhere(d, where));
    }
    if (plan?.filter) {
      const expr = plan.filter;
      docs = docs.filter((d) => matchesFilterExpr(d, expr));
    }

    return applyOrderAndPagination(docs, plan, indexFields);
  }

  appAggregate(
    table: string,
    spec: AggregateSpec<Record<string, unknown>>,
    plan?: AppQueryPlan,
  ): AggregateResult {
    const { snap } = this.ensureJsonTable(table);
    validateAggregateSpec(spec, table, snap);
    const rows = this.appQuery(table, plan).items;
    return computeJsAggregate(rows, spec, table, snap);
  }

  appSqlQuery(sql: string, _params: readonly unknown[] = []): AppSqlQueryResult {
    const knownTables = new Set(
      this.data.appSchema.snapshot ? Object.keys(this.data.appSchema.snapshot.tables) : [],
    );
    validateAndAnalyzeAppSql(sql, "query", knownTables);
    throw new AndromedusError(
      "unavailable",
      "Raw SQL queries require SQLite storage (available on Bun and Node 22.5+).",
      { status: 503 },
    );
  }

  appSqlMutate(sql: string, _params: readonly unknown[] = []): AppSqlMutateResult {
    const knownTables = new Set(
      this.data.appSchema.snapshot ? Object.keys(this.data.appSchema.snapshot.tables) : [],
    );
    validateAndAnalyzeAppSql(sql, "mutate", knownTables);
    throw new AndromedusError(
      "unavailable",
      "Raw SQL mutations require SQLite storage (available on Bun and Node 22.5+).",
      { status: 503 },
    );
  }

  /** The dev database uses one connection. A read must never observe an
   * uncommitted write while the mutation handler awaits a second operation. */
  async appRunRead<T>(fn: () => Promise<T>): Promise<T> {
    if (this.txLocal.getStore()) return fn();
    const previous = this.txQueue;
    let release!: () => void;
    this.txQueue = new Promise<void>(resolve => { release = resolve; });
    await previous;
    try {
      return await fn();
    } finally {
      release();
    }
  }

  async appRunInTransaction<T>(fn: () => Promise<T> | T, afterCommit?: () => void): Promise<T> {
    if (this.txLocal.getStore() === true) {
      const snapshot = structuredClone(this.data);
      try {
        return await fn();
      } catch (err) {
        this.data = snapshot;
        throw err;
      }
    }

    let releaseLock!: () => void;
    const prev = this.txQueue;
    this.txQueue = new Promise<void>((resolve) => {
      releaseLock = resolve;
    });
    await prev;

    const snapshot = structuredClone(this.data);
    this.inTransaction = true;
    try {
      const result = await this.txLocal.run(true, () => Promise.resolve(fn()));
      this.inTransaction = false;
      this.persist();
      afterCommit?.();
      return result;
    } catch (err) {
      this.data = snapshot;
      this.inTransaction = false;
      throw err;
    } finally {
      releaseLock();
    }
  }

  appRecordChanges(
    changes: readonly RowChange[],
    opts?: AppRecordChangesOptions,
  ): AppRecordChangesResult {
    const now = Date.now();
    const idempotencyKey =
      typeof opts?.idempotencyKey === "string" && opts.idempotencyKey.trim().length > 0
        ? opts.idempotencyKey.trim()
        : null;
    const explicitSource =
      typeof opts?.source === "string" && opts.source.trim().length > 0
        ? opts.source.trim()
        : null;
    const logSource = explicitSource ?? "mutation";
    const cursor = typeof opts?.cursor === "string" ? opts.cursor : null;

    if (idempotencyKey !== null) {
      const existing = this.data.cdcDedup.find((d) => d.idempotencyKey === idempotencyKey);
      if (existing) {
        return {
          accepted: 0,
          deduplicated: true,
          commitSeq: existing.commitSeq,
        };
      }
    }

    for (const change of changes) {
      const seq = ++this.data.latestChangeSeq;
      const createdAt =
        typeof change.ts === "number" && Number.isFinite(change.ts) ? Math.floor(change.ts) : now;
      this.data.changeLog.push({
        seq,
        table: change.table,
        op: change.op,
        id: change.id,
        before: change.before !== null && change.before !== undefined ? structuredClone(change.before) : null,
        after: change.after !== null && change.after !== undefined ? structuredClone(change.after) : null,
        source: logSource,
        createdAt,
      });
    }

    if (this.data.changeLog.length > MAX_CHANGE_LOG_ROWS) {
      this.data.changeLog.splice(0, this.data.changeLog.length - MAX_CHANGE_LOG_ROWS);
    }

    const commitSeq = this.data.latestChangeSeq;

    if (idempotencyKey !== null) {
      this.data.cdcDedup.push({ idempotencyKey, commitSeq, createdAt: now });
      if (this.data.cdcDedup.length > MAX_CDC_DEDUP_ROWS) {
        this.data.cdcDedup.splice(0, this.data.cdcDedup.length - MAX_CDC_DEDUP_ROWS);
      }
    }

    if (explicitSource !== null) {
      const idx = this.data.cdcCursors.findIndex((c) => c.source === explicitSource);
      if (idx !== -1) {
        const prev = this.data.cdcCursors[idx]!;
        this.data.cdcCursors[idx] = {
          source: explicitSource,
          cursor: cursor !== null ? cursor : prev.cursor,
          lastIdempotencyKey: idempotencyKey !== null ? idempotencyKey : prev.lastIdempotencyKey,
          lastSeq: commitSeq,
          updatedAt: now,
        };
      } else {
        this.data.cdcCursors.push({
          source: explicitSource,
          cursor,
          lastIdempotencyKey: idempotencyKey,
          lastSeq: commitSeq,
          updatedAt: now,
        });
      }
    }

    this.persist();
    return {
      accepted: changes.length,
      deduplicated: false,
      commitSeq,
    };
  }

  appGetChangeLogStatus(): AppChangeLogStatus {
    return {
      latestSeq: this.data.latestChangeSeq,
      cursors: [...this.data.cdcCursors]
        .sort((a, b) => (a.source < b.source ? -1 : a.source > b.source ? 1 : 0))
        .map((c) => ({ ...c })),
    };
  }

  appListChangesSince(sinceSeq: number, limit = 500): RowChange[] {
    const floor = Number.isFinite(sinceSeq) ? Math.floor(sinceSeq) : 0;
    const cap =
      typeof limit === "number" && Number.isFinite(limit) && limit > 0
        ? Math.min(MAX_CHANGE_LOG_ROWS, Math.floor(limit))
        : 500;
    return this.data.changeLog
      .filter((r) => r.seq > floor)
      .sort((a, b) => a.seq - b.seq)
      .slice(0, cap)
      .map((r) => ({
        table: r.table,
        op: r.op,
        id: r.id,
        before: r.before !== null ? structuredClone(r.before) : null,
        after: r.after !== null ? structuredClone(r.after) : null,
        commitSeq: r.seq,
        ts: r.createdAt,
      }));
  }

  exportSnapshot(): DevExportSnapshot {
    const schemaInfo = this.appGetSchema();
    const tables: Record<string, Record<string, unknown>[]> = {};
    for (const t of schemaInfo.tables) {
      tables[t.name] = this.appQuery(t.name).items;
    }
    const now = Date.now();
    const kv = this.data.kv
      .filter((r) => !r.key.startsWith("__rl:") && (r.expiresAt === null || r.expiresAt > now))
      .sort((a, b) => (a.hub !== b.hub ? (a.hub < b.hub ? -1 : 1) : a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
      .map((r) => ({ ...r }));

    return {
      exportedAt: new Date().toISOString(),
      storageBackend: this.backend,
      schema: schemaInfo.snapshot,
      tables,
      kv,
    };
  }

  // -------------------------------------------------------------------------
  // Phase 4: Built-In File Storage (JSON metadata + LocalBlobStore bytes)
  // -------------------------------------------------------------------------

  storageTotalBytes(): number {
    return this.data.storageFiles.reduce((acc, f) => acc + f.sizeBytes, 0);
  }

  storagePutFile(input: StoragePutFileInput): StorageFileMetadata {
    const bytes =
      input.bytes instanceof Uint8Array ? input.bytes : new Uint8Array(input.bytes);
    if (input.maxStorageBytes !== undefined) {
      const used = this.storageTotalBytes();
      if (used + bytes.byteLength > input.maxStorageBytes) {
        throw new AndromedusError(
          "limit_exceeded",
          `Storage quota exceeded (${used + bytes.byteLength} bytes > max ${input.maxStorageBytes} bytes).`,
          { status: 429 },
        );
      }
    }
    const storageId =
      typeof input.id === "string" && input.id.trim().length > 0
        ? input.id.trim()
        : `st_${randomUUID().replace(/-/g, "")}`;
    const contentType =
      typeof input.contentType === "string" && input.contentType.trim().length > 0
        ? input.contentType.trim()
        : "application/octet-stream";
    const access = normalizeStorageAccess(input.access);
    const sha256 = sha256Hex(bytes);
    const ownerId =
      typeof input.ownerId === "string" && input.ownerId.trim().length > 0
        ? input.ownerId.trim()
        : null;
    const createdAt = Date.now();

    const meta: StorageFileMetadata = {
      storageId,
      contentType,
      sizeBytes: bytes.byteLength,
      sha256,
      access,
      ...(input.metadata !== undefined ? { metadata: structuredClone(input.metadata) } : {}),
      ownerId,
      createdAt,
    };

    this.blobs.putFile(storageId, bytes);
    const idx = this.data.storageFiles.findIndex((f) => f.storageId === storageId);
    if (idx !== -1) {
      this.data.storageFiles[idx] = meta;
    } else {
      this.data.storageFiles.push(meta);
    }
    this.persist();
    return structuredClone(meta);
  }

  storageGetMetadata(id: string): StorageFileMetadata | null {
    const cleanId = typeof id === "string" ? id.trim() : "";
    if (!cleanId) return null;
    const found = this.data.storageFiles.find((f) => f.storageId === cleanId);
    return found ? structuredClone(found) : null;
  }

  storageGetFile(id: string): { bytes: Uint8Array; metadata: StorageFileMetadata } | null {
    const metadata = this.storageGetMetadata(id);
    if (!metadata) return null;
    const bytes = this.blobs.getFile(metadata.storageId);
    if (!bytes) return null;
    return { bytes, metadata };
  }

  storageListFiles(opts?: { limit?: number; prefix?: string }): StorageFileMetadata[] {
    const limit = Math.max(1, Math.min(200, Math.floor(opts?.limit ?? 50)));
    const prefix = typeof opts?.prefix === "string" && opts.prefix.length > 0 ? opts.prefix : null;
    return this.data.storageFiles
      .filter((f) => (prefix ? f.storageId.startsWith(prefix) : true))
      .sort((a, b) => (b.createdAt !== a.createdAt ? b.createdAt - a.createdAt : b.storageId.localeCompare(a.storageId)))
      .slice(0, limit)
      .map((f) => structuredClone(f));
  }

  storageDeleteFile(id: string): boolean {
    const cleanId = typeof id === "string" ? id.trim() : "";
    if (!cleanId) return false;
    const before = this.data.storageFiles.length;
    this.data.storageFiles = this.data.storageFiles.filter((f) => f.storageId !== cleanId);
    if (this.data.storageFiles.length === before) return false;
    this.blobs.deleteFile(cleanId);
    this.persist();
    return true;
  }

  storageCreateMultipart(input: StorageCreateMultipartInput): MultipartUploadInit {
    const uploadId = `mpu_${randomUUID().replace(/-/g, "")}`;
    const contentType =
      typeof input.contentType === "string" && input.contentType.trim().length > 0
        ? input.contentType.trim()
        : "application/octet-stream";
    const access = normalizeStorageAccess(input.access);
    const ownerId =
      typeof input.ownerId === "string" && input.ownerId.trim().length > 0
        ? input.ownerId.trim()
        : null;

    this.data.storageMultiparts.push({
      uploadId,
      contentType,
      access,
      ...(input.metadata !== undefined ? { metadata: structuredClone(input.metadata) } : {}),
      ownerId,
      expiresAt: input.expiresAt,
      createdAt: Date.now(),
    });
    this.persist();

    return {
      uploadId,
      contentType,
      maxPartBytes: DEFAULT_MAX_PART_BYTES,
      expiresAt: input.expiresAt,
    };
  }

  storageUploadPart(
    uploadId: string,
    partNumber: number,
    bytes: Uint8Array,
    maxStorageBytes?: number,
  ): MultipartPartResult {
    const cleanId = typeof uploadId === "string" ? uploadId.trim() : "";
    if (!cleanId) {
      throw new AndromedusError("invalid", "uploadId must be a non-empty string.");
    }
    if (!Number.isInteger(partNumber) || partNumber < 1 || partNumber > 10_000) {
      throw new AndromedusError("invalid", "partNumber must be an integer between 1 and 10000.");
    }
    const mp = this.data.storageMultiparts.find((m) => m.uploadId === cleanId);
    if (!mp) {
      throw new AndromedusError("not_found", `Multipart upload ${JSON.stringify(cleanId)} not found.`, {
        status: 404,
      });
    }
    if (mp.expiresAt <= Date.now()) {
      throw new AndromedusError("invalid", `Multipart upload ${JSON.stringify(cleanId)} has expired.`);
    }

    const buf = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
    if (maxStorageBytes !== undefined) {
      const otherBytes = this.data.storageMultipartParts
        .filter((p) => p.uploadId === cleanId && p.partNumber !== partNumber)
        .reduce((acc, p) => acc + p.sizeBytes, 0);
      const used = this.storageTotalBytes();
      if (used + otherBytes + buf.byteLength > maxStorageBytes) {
        throw new AndromedusError(
          "limit_exceeded",
          `Storage quota exceeded (${used + otherBytes + buf.byteLength} bytes > max ${maxStorageBytes} bytes).`,
          { status: 429 },
        );
      }
    }

    const etag = sha256Hex(buf);
    this.blobs.putPart(cleanId, partNumber, buf);
    const idx = this.data.storageMultipartParts.findIndex(
      (p) => p.uploadId === cleanId && p.partNumber === partNumber,
    );
    const row: StoredJsonMultipartPartRow = {
      uploadId: cleanId,
      partNumber,
      etag,
      sizeBytes: buf.byteLength,
    };
    if (idx !== -1) {
      this.data.storageMultipartParts[idx] = row;
    } else {
      this.data.storageMultipartParts.push(row);
    }
    this.persist();

    return {
      partNumber,
      etag,
      sizeBytes: buf.byteLength,
    };
  }

  storageCompleteMultipart(
    uploadId: string,
    parts: ReadonlyArray<{ partNumber: number; etag: string }>,
    maxStorageBytes?: number,
  ): StorageFileMetadata {
    const cleanId = typeof uploadId === "string" ? uploadId.trim() : "";
    if (!cleanId) {
      throw new AndromedusError("invalid", "uploadId must be a non-empty string.");
    }
    const mp = this.data.storageMultiparts.find((m) => m.uploadId === cleanId);
    if (!mp) {
      throw new AndromedusError("not_found", `Multipart upload ${JSON.stringify(cleanId)} not found.`, {
        status: 404,
      });
    }

    const uploadedRows = this.data.storageMultipartParts
      .filter((p) => p.uploadId === cleanId)
      .sort((a, b) => a.partNumber - b.partNumber);

    let orderedParts = uploadedRows;
    if (Array.isArray(parts) && parts.length > 0) {
      const byPart = new Map(uploadedRows.map((p) => [p.partNumber, p]));
      const sortedReq = [...parts].sort((a, b) => a.partNumber - b.partNumber);
      orderedParts = sortedReq.map((req) => {
        const found = byPart.get(req.partNumber);
        if (!found) {
          throw new AndromedusError("invalid", `Multipart part ${req.partNumber} has not been uploaded.`);
        }
        if (req.etag && found.etag !== req.etag) {
          throw new AndromedusError("conflict", `Multipart part ${req.partNumber} etag mismatch.`, {
            status: 409,
          });
        }
        return found;
      });
    }

    if (orderedParts.length === 0) {
      throw new AndromedusError("invalid", "Cannot complete multipart upload with zero parts.");
    }

    const chunks: Uint8Array[] = [];
    let totalBytes = 0;
    for (const part of orderedParts) {
      const data = this.blobs.getPart(cleanId, part.partNumber);
      if (!data) {
        throw new AndromedusError("not_found", `Multipart part ${part.partNumber} data missing.`, {
          status: 404,
        });
      }
      chunks.push(data);
      totalBytes += data.byteLength;
    }

    const combined = new Uint8Array(totalBytes);
    let offset = 0;
    for (const chunk of chunks) {
      combined.set(chunk, offset);
      offset += chunk.byteLength;
    }

    const stored = this.storagePutFile({
      bytes: combined,
      contentType: mp.contentType,
      access: mp.access,
      metadata: mp.metadata,
      ownerId: mp.ownerId,
      maxStorageBytes,
    });

    this.data.storageMultipartParts = this.data.storageMultipartParts.filter((p) => p.uploadId !== cleanId);
    this.data.storageMultiparts = this.data.storageMultiparts.filter((m) => m.uploadId !== cleanId);
    this.blobs.deleteUploadParts(cleanId);
    this.persist();

    return stored;
  }

  storageAbortMultipart(uploadId: string): boolean {
    const cleanId = typeof uploadId === "string" ? uploadId.trim() : "";
    if (!cleanId) return false;
    const before = this.data.storageMultiparts.length;
    this.data.storageMultiparts = this.data.storageMultiparts.filter((m) => m.uploadId !== cleanId);
    if (this.data.storageMultiparts.length === before) return false;
    this.data.storageMultipartParts = this.data.storageMultipartParts.filter((p) => p.uploadId !== cleanId);
    this.blobs.deleteUploadParts(cleanId);
    this.persist();
    return true;
  }

  close(): void {
    this.persist();
  }
}

// ---------------------------------------------------------------------------
// Factory with runtime detection (`bun:sqlite` -> `node:sqlite` -> JSON)
// ---------------------------------------------------------------------------

export interface CreateDevStorageOptions {
  /** SQLite file path (e.g. `.andromedus/dev.db`) or `":memory:"`. */
  dbPath: string;
  /** Force a specific backend (default `"auto"`). */
  backend?: "auto" | "sqlite" | "json";
}

async function tryOpenBunSqlite(dbPath: string): Promise<SqlDatabaseLike | null> {
  if (typeof (globalThis as { Bun?: unknown }).Bun === "undefined") {
    return null;
  }
  try {
    const specifier = "bun:sqlite";
    const mod = (await import(specifier)) as {
      Database?: new (path: string, opts?: { create?: boolean }) => SqlDatabaseLike;
    };
    if (typeof mod.Database !== "function") return null;
    if (dbPath !== ":memory:") {
      mkdirSync(dirname(dbPath), { recursive: true });
    }
    return new mod.Database(dbPath, { create: true });
  } catch {
    return null;
  }
}

const SQLITE_WARNING_FILTER_SYMBOL = Symbol.for("andromedus.sqliteWarningFilterInstalled");

function isNodeSqliteExperimentalWarning(warning: unknown, typeOrOptions?: unknown): boolean {
  const message =
    typeof warning === "string"
      ? warning
      : warning instanceof Error
        ? warning.message
        : "";
  if (!message.includes("SQLite")) return false;

  let warningType = "";
  if (typeof typeOrOptions === "string") {
    warningType = typeOrOptions;
  } else if (
    typeOrOptions &&
    typeof typeOrOptions === "object" &&
    "type" in typeOrOptions &&
    typeof (typeOrOptions as { type?: unknown }).type === "string"
  ) {
    warningType = (typeOrOptions as { type: string }).type;
  } else if (warning instanceof Error) {
    warningType = warning.name;
  }

  return warningType === "ExperimentalWarning";
}

/**
 * Suppresses Node 22's `ExperimentalWarning: SQLite is an experimental feature`
 * banner without silencing any other Node warnings. Idempotent across calls.
 */
export function suppressNodeSqliteExperimentalWarning(): void {
  if (typeof process === "undefined" || typeof process.emitWarning !== "function") {
    return;
  }
  const proc = process as unknown as Record<symbol, unknown> & {
    emitWarning: (...args: unknown[]) => void;
  };
  if (proc[SQLITE_WARNING_FILTER_SYMBOL]) {
    return;
  }
  const originalEmitWarning = proc.emitWarning.bind(process);
  proc.emitWarning = (...args: unknown[]) => {
    if (isNodeSqliteExperimentalWarning(args[0], args[1])) {
      return;
    }
    return originalEmitWarning(...args);
  };
  proc[SQLITE_WARNING_FILTER_SYMBOL] = true;
}

async function tryOpenNodeSqlite(dbPath: string): Promise<SqlDatabaseLike | null> {
  try {
    suppressNodeSqliteExperimentalWarning();
    const specifier = "node:sqlite";
    const mod = (await import(specifier)) as {
      DatabaseSync?: new (path: string) => SqlDatabaseLike;
    };
    if (typeof mod.DatabaseSync !== "function") return null;
    if (dbPath !== ":memory:") {
      mkdirSync(dirname(dbPath), { recursive: true });
    }
    return new mod.DatabaseSync(dbPath);
  } catch {
    return null;
  }
}

export async function createDevStorage(options: CreateDevStorageOptions): Promise<DevStorage> {
  const mode = options.backend ?? "auto";
  const dbPath = options.dbPath;

  if (mode !== "json") {
    const bunDb = await tryOpenBunSqlite(dbPath);
    if (bunDb) {
      return new SqliteDevStorage(bunDb, "bun:sqlite", dbPath);
    }

    const nodeDb = await tryOpenNodeSqlite(dbPath);
    if (nodeDb) {
      return new SqliteDevStorage(nodeDb, "node:sqlite", dbPath);
    }

    if (mode === "sqlite") {
      throw new Error("No built-in SQLite driver (`bun:sqlite` or `node:sqlite`) available in this runtime.");
    }
  }

  return new JsonDevStorage(resolveJsonFallbackPath(dbPath));
}
