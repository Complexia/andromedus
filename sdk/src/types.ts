// Shared wire protocol, client, server, and domain types for andromedus.
import type { QueryReactivitySpec } from "./reactivity.js";

export type LiveConnectionStatus =
  | "idle"
  | "connecting"
  | "connected"
  | "reconnecting"
  | "disconnected";

export type LiveTier = "free" | "pro" | "scale";

export type LiveAuthTransport = "subprotocol" | "query" | "message" | "header";

export type LiveTokenRotationMode = "in-band" | "reconnect-overlap";

export type LiveFunctionTransport = "auto" | "ws" | "http";

export type LiveErrorCode =
  | "unavailable"
  | "unauthorized"
  | "forbidden"
  | "invalid"
  | "not_found"
  | "conflict"
  | "payload_too_large"
  | "limit_exceeded"
  | "project_suspended"
  | "timeout"
  | "network"
  | "internal";

export const WS_SUBPROTOCOL_V1 = "durango-live.v1";
export const WS_SUBPROTOCOL_PK_PREFIX = "durango-live.pk.";
export const WS_SUBPROTOCOL_AUTH_PREFIX = "durango-live.auth.";
export const WEBHOOK_SIGNATURE_HEADER = "X-Andromedus-Signature";
export const WEBHOOK_TIMESTAMP_HEADER = "X-Andromedus-Timestamp";
export const LEGACY_WEBHOOK_SIGNATURE_HEADER = "X-Durango-Live-Signature";
export const LEGACY_WEBHOOK_TIMESTAMP_HEADER = "X-Durango-Live-Timestamp";

export class AndromedusError extends Error {
  readonly code: LiveErrorCode;
  readonly status: number;
  readonly topic?: string;
  readonly details?: unknown;

  constructor(
    code: LiveErrorCode,
    message: string,
    options?: { status?: number; topic?: string; details?: unknown; cause?: unknown },
  ) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = "AndromedusError";
    this.code = code;
    this.status = options?.status ?? errorCodeToStatus(code);
    this.topic = options?.topic;
    this.details = options?.details;
  }
}

/** Backwards-compatible alias for `AndromedusError`. */
export const DurangoLiveError = AndromedusError;
export type DurangoLiveError = AndromedusError;

export function errorCodeToStatus(code: LiveErrorCode): number {
  switch (code) {
    case "unavailable":
      return 503;
    case "unauthorized":
      return 401;
    case "forbidden":
    case "project_suspended":
      return 403;
    case "not_found":
      return 404;
    case "conflict":
      return 409;
    case "payload_too_large":
      return 413;
    case "limit_exceeded":
      return 429;
    case "timeout":
      return 408;
    case "network":
      return 0;
    case "internal":
      return 500;
    default:
      return 400;
  }
}

export interface LiveUser {
  id: string;
  /** Present on Andromedus Auth identities, including persistent guests. */
  isAnonymous?: boolean;
  provider?: "guest" | "email" | "durango" | "google" | "github" | "apple" | "microsoft" | "password" | "magic" | "passkey" | "sso";
  email?: string | null;
  name?: string | null;
  image?: string | null;
  roles?: string[];
  claims?: Record<string, unknown>;
}

export interface LiveAuthState {
  authenticated: boolean;
  user: LiveUser | null;
  expiresAt: number | null;
}

export interface LiveEventMessage<T = unknown> {
  seq: number;
  topic: string;
  kind: "delta" | "invalidate" | "ephemeral";
  event: string;
  payload: T;
  ts: number;
}

export interface LivePresencePeer<T = Record<string, unknown>> {
  id: string;
  userId?: string;
  name?: string | null;
  image?: string | null;
  data: T;
  updatedAt: number;
}

export interface LiveServerError {
  code: string;
  message: string;
  topic?: string;
}

// ---------------------------------------------------------------------------
// WebSocket wire protocol
// ---------------------------------------------------------------------------

export type QueryDeltaOp =
  | { op: "upsert"; id: string; sortKey?: string | number | null; row: Record<string, unknown> }
  | { op: "delete"; id: string };

export type ClientLiveMessage =
  | { type: "auth"; token: string }
  | { type: "subscribe"; topic: string; since?: number; streamVersion?: 2; streamPairs?: boolean; streamKey?: string }
  | { type: "unsubscribe"; topic: string }
  | { type: "presence"; topic: string; data: Record<string, unknown> }
  | { type: "query_subscribe"; subId: string; path: string; args?: Record<string, unknown> }
  | { type: "query_unsubscribe"; subId: string }
  | {
      type: "rpc_req";
      timing?: boolean;
      id: string;
      kind: "query" | "mutation" | "action";
      path: string;
      args?: Record<string, unknown>;
      idempotencyKey?: string;
      expectedVersion?: string;
      expectedSubject?: string | null;
      subscription?: string;
      withMeta?: boolean;
    }
  | { type: "ping" };

export interface ServerHelloMessage {
  type: "hello";
  connId: string;
  project: string;
  hub: string;
  user: LiveUser | null;
  expiresAt: number | null;
  serverTime?: number;
  rpc?: boolean;
}

export type ServerLiveMessage =
  | ServerHelloMessage
  | {
      type: "auth_ok";
      user: LiveUser | null;
      expiresAt: number | null;
    }
  | {
      type: "auth_error";
      code: string;
      message: string;
    }
  | { type: "subscribed"; streamVersion?: 1 | 2; topic: string; seq: number; peers: LivePresencePeer[] }
  | { type: "unsubscribed"; topic: string; reason?: string }
  | {
      type: "event";
      topic: string;
      seq: number;
      kind: "delta" | "invalidate" | "ephemeral";
      event: string;
      payload: unknown;
      ts: number;
    }
  | { type: "resync"; topic: string; seq: number }
  | { type: "presence"; topic: string; peers: LivePresencePeer[] }
  | { type: "query_data"; subId: string; value: unknown; version: number }
  | {
      type: "query_delta";
      subId: string;
      version: number;
      ops: QueryDeltaOp[];
      order?: { field: string; dir: "asc" | "desc" };
      limit?: number;
    }
  | { type: "query_error"; subId: string; code: string; message: string; status?: number; details?: unknown }
  | {
      type: "rpc_res";
      timing?: { hub: string; locationHint?: string; admissionMs?: number; executionMs: number };
      id: string;
      ok: true;
      value: unknown;
      tables?: string[];
      tableSeq?: Record<string, number>;
      reactivity?: QueryReactivitySpec;
      traceId?: string;
      deduplicated?: boolean;
      commitSeq?: number;
    }
  | {
      type: "rpc_res";
      id: string;
      ok: false;
      code: string;
      message: string;
      status?: number;
      details?: unknown;
    }
  | { type: "pong"; ts: number }
  | { type: "error"; code: string; message: string; topic?: string };

// ---------------------------------------------------------------------------
// Pluggable WebSocket & lifecycle interfaces (isomorphic across runtimes)
// ---------------------------------------------------------------------------

export interface WebSocketMessageEventLike {
  data: unknown;
}

export interface WebSocketCloseEventLike {
  code?: number;
  reason?: string;
  wasClean?: boolean;
}

export interface WebSocketLike {
  readonly readyState: number;
  readonly protocol?: string;
  binaryType?: string;
  readonly bufferedAmount?: number;
  send(data: string | Uint8Array): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (event: WebSocketMessageEventLike) => void): void;
  addEventListener(type: "close", listener: (event: WebSocketCloseEventLike) => void): void;
  addEventListener(type: "error", listener: (event: unknown) => void): void;
  removeEventListener?(type: string, listener: (...args: any[]) => void): void;
}

export interface WebSocketConstructorOptions {
  headers?: Record<string, string>;
}

export type WebSocketConstructor = {
  new (
    url: string,
    protocols?: string | string[],
    options?: WebSocketConstructorOptions,
  ): WebSocketLike;
  readonly CONNECTING?: number;
  readonly OPEN?: number;
  readonly CLOSING?: number;
  readonly CLOSED?: number;
};

export interface LiveLifecycleHandlers {
  onOnline: () => void;
  onForeground: () => void;
  onBackground?: () => void;
  onOffline?: () => void;
}

export interface LiveLifecycleAdapter {
  subscribe(handlers: LiveLifecycleHandlers): () => void;
}

// ---------------------------------------------------------------------------
// Routing & Hot State types
// ---------------------------------------------------------------------------

export interface LiveRoutingOptions {
  /** Explicit scope hub name (default "global"). */
  hub?: string;
  /** Deterministic shard routing key (automatically mapped to a hub shard). */
  shardKey?: string;
}

export interface PublishInput<T = unknown> {
  event: string;
  payload: T;
  /** When true, broadcast directly without persisting to the replay ring or execution logs. */
  ephemeral?: boolean;
}

export interface PublishOptions extends LiveRoutingOptions {
  /** When true, broadcast directly without persisting to the replay ring or execution logs. */
  ephemeral?: boolean;
}

export interface PublishResult {
  seq: number;
  delivered: number;
}

export interface PublishBatchItem<T = unknown> {
  topic: string;
  event: string;
  payload?: T;
  /** When true, broadcast directly without persisting to the replay ring or execution logs. */
  ephemeral?: boolean;
  /** Optional per-item explicit hub override. */
  hub?: string;
  /** Optional per-item deterministic shard routing key. */
  shardKey?: string;
}

export interface PublishBatchOptions extends LiveRoutingOptions {
  /** Default ephemeral flag applied to items that omit `ephemeral`. */
  ephemeral?: boolean;
}

export interface PublishBatchResult {
  results: PublishResult[];
  delivered: number;
}

export interface InvalidateResult {
  seqs: Record<string, number>;
  delivered: number;
}

export interface StateWriteOptions extends LiveRoutingOptions {
  /** Optional time-to-live in milliseconds. */
  ttlMs?: number;
  /**
   * Optional optimistic concurrency (CAS) version check:
   * - `0`: create-if-absent (throws `409 conflict` if a non-expired entry already exists).
   * - `N > 0`: update only if the current non-expired entry's `version === N` (throws `409 conflict` otherwise).
   */
  expectedVersion?: number;
  /** Optional topic to broadcast a direct delta to on write. */
  topic?: string;
  /** Event name for the broadcast delta (default "state.updated"). */
  event?: string;
}

export interface StateDeleteOptions extends LiveRoutingOptions {
  topic?: string;
  event?: string;
}

export interface AppendLogOptions extends LiveRoutingOptions {
  /** Maximum entries retained in the ring buffer (default 100, max 1000). */
  maxItems?: number;
  /** Optional topic to broadcast the appended entry as a direct delta. */
  topic?: string;
  /** Event name for the broadcast delta (default "log.appended"). */
  event?: string;
}

export interface LiveStateEntry<T = unknown> {
  key: string;
  value: T;
  version: number;
  expiresAt: number | null;
  updatedAt: number;
}

export interface StateLogEntry<T = unknown> {
  id: number;
  item: T;
  ts: number;
}

export interface RateLimitResult {
  allowed: boolean;
  count: number;
  remaining: number;
  resetAt: number;
}

// ---------------------------------------------------------------------------
// Scheduler types
// ---------------------------------------------------------------------------

export type JobStatus = "scheduled" | "running" | "completed" | "failed" | "canceled";

export interface ScheduledJob<TPayload = unknown> {
  id: string;
  name: string;
  payload: TPayload;
  runAt: number;
  status: JobStatus;
  attempts: number;
  maxAttempts: number;
  backoffMs: number;
  intervalMs: number | null;
  cron: string | null;
  webhookUrl?: string | null;
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
}

export interface ScheduleOptions extends LiveRoutingOptions {
  /** Optional stable job id (upserts/replaces an existing scheduled job with the same id). */
  id?: string;
  /** Maximum delivery attempts before marking failed (default 3, range 1..10). */
  maxAttempts?: number;
  /** Base exponential retry backoff in ms (default 1000, range 100..600000). */
  backoffMs?: number;
  /** Optional webhook URL to invoke when this job executes. */
  webhookUrl?: string;
  /** Optional extra headers sent with the webhook invocation. */
  webhookHeaders?: Record<string, string>;
}

export interface ScheduleListFilter extends LiveRoutingOptions {
  status?: JobStatus;
  name?: string;
  limit?: number;
}

// ---------------------------------------------------------------------------
// Queues types
// ---------------------------------------------------------------------------

export type BackoffStrategy = "constant" | "linear" | "exponential";

export interface QueueSendOptions extends LiveRoutingOptions {
  delaySeconds?: number;
  idempotencyKey?: string;
  maxRetries?: number;
  webhookUrl?: string;
}

export interface QueueBatchItem<T = unknown> {
  body: T;
  delaySeconds?: number;
  idempotencyKey?: string;
}

export interface QueueSendBatchOptions extends LiveRoutingOptions {
  maxRetries?: number;
  webhookUrl?: string;
}

export interface QueueStats {
  queue: string;
  pending: number;
  delayed: number;
  processing: number;
  deadLettered: number;
}

export interface DeadLetterMessage<T = unknown> {
  id: string;
  queue: string;
  body: T;
  attempts: number;
  lastError: string | null;
  webhookUrl?: string | null;
  originalCreatedAt: number;
  deadLetteredAt: number;
}

// ---------------------------------------------------------------------------
// Workflows types
// ---------------------------------------------------------------------------

export type WorkflowStatus =
  | "queued"
  | "running"
  | "sleeping"
  | "waiting"
  | "paused"
  | "complete"
  | "errored"
  | "terminated";

export type WorkflowStepKind = "shard" | "do" | "sleep" | "sleepUntil" | "waitForEvent" | "external";

export type WorkflowStepStatus =
  | "running"
  | "retrying"
  | "sleeping"
  | "waiting"
  | "waiting_callback"
  | "completed"
  | "failed";

export interface WorkflowStepTrace {
  name: string;
  kind: WorkflowStepKind;
  status: WorkflowStepStatus;
  attempts: number;
  output?: unknown;
  error: string | null;
  startedAt: number;
  completedAt: number | null;
  durationMs: number | null;
}

export interface WorkflowInstanceStatus<Output = unknown> {
  id: string;
  name: string;
  status: WorkflowStatus;
  output?: Output;
  error: string | null;
  wakeAt: number | null;
  waitingEventType: string | null;
  waitingStepName: string | null;
  waitingTimeoutAt: number | null;
  createdAt: number;
  updatedAt: number;
  completedAt: number | null;
}

export interface WorkflowInstanceDetail<Params = unknown, Output = unknown>
  extends WorkflowInstanceStatus<Output> {
  params: Params;
  steps: WorkflowStepTrace[];
}

export interface WorkflowCreateOptions<Params = unknown> extends LiveRoutingOptions {
  id?: string;
  params?: Params;
  webhookUrl?: string;
}

// ---------------------------------------------------------------------------
// Project & Hub stats
// ---------------------------------------------------------------------------

export interface LiveProjectLimits {
  maxConnectionsPerProject: number;
  monthlyEvents: number;
  maxPayloadBytes: number;
  maxTopicsPerSocket: number;
  maxRingEventsPerTopic: number;
  maxPendingJobs: number;
  maxShards: number;
  maxStorageBytes?: number;
}

export interface ProjectHubStats {
  projectId: string;
  projectSlug: string;
  hub: string;
  connections: number;
  subscribedTopics: number;
  topics: Record<string, number>;
  stateEntries: number;
  pendingJobs: number;
  pendingQueueMessages: number;
  deadLetterMessages: number;
  activeWorkflows: number;
  limits?: LiveProjectLimits;
}

// ---------------------------------------------------------------------------
// Phase 4: Vector search, File storage, External workflows, Schema & Snapshots
// ---------------------------------------------------------------------------

export type VectorMetric = "cosine" | "dot" | "euclidean";

export interface VectorSearchOptions {
  vector: readonly number[];
  limit?: number;
  filter?: Record<string, unknown>;
  metric?: VectorMetric;
  minScore?: number;
}

export interface VectorSearchHit<TDoc = Record<string, unknown>> {
  _id: string;
  _score: number;
  doc: TDoc;
}

export type StorageAccess = "signed" | "public" | "private";

export interface StorageFileMetadata {
  storageId: string;
  contentType: string;
  sizeBytes: number;
  sha256: string;
  access: StorageAccess;
  metadata?: Record<string, unknown>;
  ownerId?: string | null;
  createdAt: number;
}

export interface StorageUploadUrlResult {
  uploadUrl: string;
  token: string;
  expiresAt: number;
  maxBytes: number;
}

export interface StorageUrlResult {
  url: string;
  expiresAt: number | null;
}

export interface MultipartUploadInit {
  uploadId: string;
  contentType: string;
  maxPartBytes: number;
  expiresAt: number;
}

export interface MultipartPartResult {
  partNumber: number;
  etag: string;
  sizeBytes: number;
}

export interface WorkflowExternalStepOptions {
  url: string;
  payload?: unknown;
  headers?: Record<string, string>;
  timeoutMs?: number;
  maxRetries?: number;
}

export interface WorkflowExternalDispatchResult {
  workflowId: string;
  stepName: string;
  callbackUrl: string;
  callbackToken: string;
  status: "waiting_callback";
  timeoutAt: number | null;
}

export interface WorkflowCallbackPayload {
  ok: boolean;
  output?: unknown;
  error?: string;
  nonRetryable?: boolean;
}

export type SchemaCompatibilityLevel = "safe" | "requires_backfill" | "breaking";

export interface SchemaCompatibilityIssue {
  level: SchemaCompatibilityLevel;
  kind: string;
  table: string;
  column?: string;
  index?: string;
  message: string;
}

export interface SchemaCompatibilityReport {
  level: SchemaCompatibilityLevel;
  safe: boolean;
  issues: SchemaCompatibilityIssue[];
  breakingChanges: SchemaCompatibilityIssue[];
  backfillColumns: SchemaCompatibilityIssue[];
}

export interface SchemaHistoryEntry {
  version: number;
  appliedAt: number;
  level: SchemaCompatibilityLevel;
  statements: string[];
  warnings: string[];
  snapshot: Record<string, unknown>;
}

export interface SnapshotMetadata {
  id: string;
  label: string | null;
  schemaVersion: number;
  tableCount: number;
  rowCount: number;
  sizeBytes: number;
  createdAt: number;
}

export interface SnapshotRestoreResult {
  ok: true;
  snapshotId: string;
  restoredTables: string[];
  restoredRows: number;
  schemaVersion: number;
}
