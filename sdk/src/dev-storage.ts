// Local persistence layer for `andromedus dev`.
// Uses SQLite when available (`bun:sqlite` under Bun, `node:sqlite` `DatabaseSync` on Node 22.5+),
// with automatic fallback to a persisted JSON file (`.andromedus/dev-state.json`) on Node 18-21.

import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import {
  DurangoLiveError,
  type JobStatus,
  type QueueStats,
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

function normalizeSqlParams(params: unknown[]): unknown[] {
  return params.map((p) => (p === undefined ? null : p));
}

class SqliteDevStorage implements DevStorage {
  readonly backend: "bun:sqlite" | "node:sqlite";
  readonly path: string;
  private readonly db: SqlDatabaseLike;
  private closed = false;

  constructor(db: SqlDatabaseLike, backend: "bun:sqlite" | "node:sqlite", path: string) {
    this.db = db;
    this.backend = backend;
    this.path = path;
    this.initSchema();
  }

  private all<T>(sql: string, ...params: unknown[]): T[] {
    return this.db.prepare(sql).all(...normalizeSqlParams(params)) as T[];
  }

  private run(sql: string, ...params: unknown[]): void {
    this.db.prepare(sql).run(...normalizeSqlParams(params));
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

interface JsonStorageSnapshot {
  version: 1;
  nextLogId: number;
  nextWorkflowEventId: number;
  topicSeq: Record<string, number>;
  events: StoredEventRow[];
  kv: StoredKvRow[];
  logs: StoredLogRow[];
  jobs: StoredJobRow[];
  queueMessages: StoredQueueMessageRow[];
  queueDlq: StoredDlqRow[];
  workflows: StoredWorkflowRow[];
  workflowSteps: StoredWorkflowStepRow[];
  workflowEvents: StoredWorkflowEventRow[];
}

function emptyJsonSnapshot(): JsonStorageSnapshot {
  return {
    version: 1,
    nextLogId: 1,
    nextWorkflowEventId: 1,
    topicSeq: {},
    events: [],
    kv: [],
    logs: [],
    jobs: [],
    queueMessages: [],
    queueDlq: [],
    workflows: [],
    workflowSteps: [],
    workflowEvents: [],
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

  constructor(filePath: string) {
    this.path = filePath;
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
    if (this.path === ":memory:") return;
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

async function tryOpenNodeSqlite(dbPath: string): Promise<SqlDatabaseLike | null> {
  try {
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
