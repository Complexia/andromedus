import type { StreamRoute, StreamSession, StreamProbeTicket } from "./stream-placement.js";
export { selectStreamRoute, type StreamRoute, type StreamSession, type StreamProbeTicket, type StreamMeasurement } from "./stream-placement.js";
import { createRealtimeGrants } from "./realtime.js";
import {
  getFunctionPath,
  type FunctionArgs,
  type FunctionReference,
  type FunctionReturnType,
} from "./functions.js";
import {
  isSchemaDefinition,
  type SchemaDefinition,
  type SchemaSnapshot,
  type TableSnapshot,
} from "./schema.js";
import type { DocObject, DocValue } from "./doc-engine.js";
import type { CdcIngestResult, CdcIngestTarget } from "./postgres.js";
import type {
  ReactivityEngineStats,
  ReactivityMode,
  RegisterSubscriptionInput,
  RowChange,
} from "./reactivity.js";
import {
  AndromedusError,
  LEGACY_WEBHOOK_SIGNATURE_HEADER,
  LEGACY_WEBHOOK_TIMESTAMP_HEADER,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
  type AppendLogOptions,
  type DeadLetterMessage,
  type InvalidateResult,
  type LiveErrorCode,
  type LivePresencePeer,
  type LiveRoutingOptions,
  type LiveStateEntry,
  type LiveUser,
  type MultipartPartResult,
  type MultipartUploadInit,
  type ProjectHubStats,
  type PublishBatchItem,
  type PublishBatchOptions,
  type PublishBatchResult,
  type PublishInput,
  type PublishOptions,
  type PublishResult,
  type QueueBatchItem,
  type QueueSendBatchOptions,
  type QueueSendOptions,
  type QueueStats,
  type RateLimitResult,
  type ScheduleListFilter,
  type ScheduleOptions,
  type ScheduledJob,
  type SchemaCompatibilityReport,
  type SchemaHistoryEntry,
  type SnapshotMetadata,
  type SnapshotRestoreResult,
  type StateDeleteOptions,
  type StateLogEntry,
  type StateWriteOptions,
  type StorageAccess,
  type StorageFileMetadata,
  type StorageUploadUrlResult,
  type StorageUrlResult,
  type VectorSearchHit,
  type VectorSearchOptions,
  type WorkflowCallbackPayload,
  type WorkflowCreateOptions,
  type WorkflowExternalDispatchResult,
  type WorkflowExternalStepOptions,
  type WorkflowInstanceDetail,
  type WorkflowInstanceStatus,
} from "./types.js";

const DEFAULT_TIMEOUT_MS = 15_000;
const DEFAULT_TOKEN_EXPIRES_IN_SECONDS = 3_600;
const DEFAULT_WEBHOOK_MAX_SKEW_SECONDS = 300;
const textEncoder = new TextEncoder();

export type FetchLike = (input: string | URL | Request, init?: RequestInit) => Promise<Response>;

export interface AndromedusServerOptions {
  /** Base Andromedus URL (e.g. "https://api.andromedus.dev" or "https://my-app.api.andromedus.dev"). */
  url: string;
  /** Project slug. When set and `url` does not already include `/v1/projects/`, targets `/v1/projects/:slug/...`. */
  project?: string;
  /** Project secret key (`and_sec_...`) sent as `Authorization: Bearer <secretKey>`. */
  secretKey: string;
  /** Optional custom `fetch` implementation (defaults to `globalThis.fetch`). */
  fetch?: FetchLike;
  /** Request timeout in milliseconds (default `15_000`). */
  timeoutMs?: number;
}

export interface AndromedusStateClient {
  get: <T = unknown>(key: string, opts?: LiveRoutingOptions) => Promise<LiveStateEntry<T> | null>;
  set: <T = unknown>(key: string, value: T, opts?: StateWriteOptions) => Promise<LiveStateEntry<T>>;
  delete: (key: string, opts?: StateDeleteOptions) => Promise<{ deleted: boolean }>;
  increment: (key: string, delta?: number, opts?: StateWriteOptions) => Promise<LiveStateEntry<number>>;
  rateLimit: (
    key: string,
    opts: { limit: number; windowMs: number } & LiveRoutingOptions,
  ) => Promise<RateLimitResult>;
  appendLog: <T = unknown>(key: string, item: T, opts?: AppendLogOptions) => Promise<StateLogEntry<T>>;
  getLog: <T = unknown>(
    key: string,
    opts?: { limit?: number } & LiveRoutingOptions,
  ) => Promise<StateLogEntry<T>[]>;
  list: <T = unknown>(
    prefix?: string,
    opts?: { limit?: number } & LiveRoutingOptions,
  ) => Promise<LiveStateEntry<T>[]>;
}

export interface AndromedusSchedulerClient {
  runAfter: <T = unknown>(
    delayMs: number,
    name: string,
    payload?: T,
    opts?: ScheduleOptions,
  ) => Promise<ScheduledJob<T>>;
  runAt: <T = unknown>(
    when: Date | number,
    name: string,
    payload?: T,
    opts?: ScheduleOptions,
  ) => Promise<ScheduledJob<T>>;
  every: <T = unknown>(
    intervalMs: number,
    name: string,
    payload?: T,
    opts?: ScheduleOptions,
  ) => Promise<ScheduledJob<T>>;
  cron: <T = unknown>(
    expression: string,
    name: string,
    payload?: T,
    opts?: ScheduleOptions,
  ) => Promise<ScheduledJob<T>>;
  cancel: (id: string, opts?: LiveRoutingOptions) => Promise<{ canceled: boolean }>;
  get: <T = unknown>(id: string, opts?: LiveRoutingOptions) => Promise<ScheduledJob<T> | null>;
  list: (filter?: ScheduleListFilter) => Promise<ScheduledJob[]>;
}

export interface AndromedusQueuesClient {
  send: <T = unknown>(
    queueName: string,
    body: T,
    opts?: QueueSendOptions,
  ) => Promise<{ id: string; deduplicated: boolean }>;
  sendBatch: <T = unknown>(
    queueName: string,
    items: Array<QueueBatchItem<T>>,
    opts?: QueueSendBatchOptions,
  ) => Promise<{ ids: string[]; deduplicated: number }>;
  stats: (queueName: string, opts?: LiveRoutingOptions) => Promise<QueueStats>;
  listDeadLetters: <T = unknown>(
    queueName: string,
    opts?: { limit?: number } & LiveRoutingOptions,
  ) => Promise<DeadLetterMessage<T>[]>;
  replayDeadLetter: (queueName: string, id: string, opts?: LiveRoutingOptions) => Promise<boolean>;
  replayAllDeadLetters: (
    queueName: string,
    opts?: { limit?: number } & LiveRoutingOptions,
  ) => Promise<{ replayed: number }>;
  purgeDeadLetters: (queueName: string, opts?: LiveRoutingOptions) => Promise<{ purged: number }>;
}

export interface AndromedusWorkflowsClient {
  create: <Params = unknown>(
    name: string,
    opts?: WorkflowCreateOptions<Params>,
  ) => Promise<WorkflowInstanceStatus>;
  get: <Params = unknown, Output = unknown>(
    id: string,
    opts?: LiveRoutingOptions,
  ) => Promise<WorkflowInstanceDetail<Params, Output> | null>;
  sendEvent: (
    id: string,
    event: { type: string; payload?: unknown },
    opts?: LiveRoutingOptions,
  ) => Promise<{ accepted: boolean }>;
  pause: (id: string, opts?: LiveRoutingOptions) => Promise<WorkflowInstanceStatus>;
  resume: (id: string, opts?: LiveRoutingOptions) => Promise<WorkflowInstanceStatus>;
  terminate: (id: string, opts?: LiveRoutingOptions) => Promise<WorkflowInstanceStatus>;
  dispatchExternal: (
    workflowId: string,
    stepName: string,
    opts: WorkflowExternalStepOptions,
    routing?: LiveRoutingOptions,
  ) => Promise<WorkflowExternalDispatchResult>;
  completeCallback: (
    workflowId: string,
    stepName: string,
    payload: WorkflowCallbackPayload,
    opts?: LiveRoutingOptions & { callbackToken?: string },
  ) => Promise<WorkflowInstanceDetail>;
}

export interface FunctionLogsFilter extends LiveRoutingOptions {
  linked?: boolean;
  traceId?: string;
  path?: string;
  kind?: string;
  level?: string;
  status?: string;
  limit?: number;
  since?: number;
}

export interface FunctionLogEntry {
  id?: string;
  path: string;
  kind: string;
  status: string;
  durationMs?: number;
  error?: string | null;
  ts: number;
  [key: string]: unknown;
}

export interface ComputeUsage {
  day: string;
  dailyCpuMs: number;
  reservedCpuMs: number;
  attempts: number;
  maximumDailyCpuMs: number;
}

export interface AndromedusFunctionsClient {
  compute: {
    <Ref extends FunctionReference<"action", any, any, any>>(
      ref: Ref,
      args?: FunctionArgs<Ref>,
    ): Promise<FunctionReturnType<Ref>>;
    <T = unknown>(path: string, args?: Record<string, unknown>): Promise<T>;
  };
  computeUsage(): Promise<ComputeUsage>;
  setComputeBudget(dailyCpuMs: number): Promise<ComputeUsage>;
  query: {
    <Ref extends FunctionReference<"query", any, any, any>>(
      ref: Ref,
      args?: FunctionArgs<Ref>,
      opts?: LiveRoutingOptions,
    ): Promise<FunctionReturnType<Ref>>;
    <T = unknown>(
      path: string,
      args?: Record<string, unknown>,
      opts?: LiveRoutingOptions,
    ): Promise<T>;
  };
  mutation: {
    <Ref extends FunctionReference<"mutation", any, any, any>>(
      ref: Ref,
      args?: FunctionArgs<Ref>,
      opts?: LiveRoutingOptions,
    ): Promise<FunctionReturnType<Ref>>;
    <T = unknown>(
      path: string,
      args?: Record<string, unknown>,
      opts?: LiveRoutingOptions,
    ): Promise<T>;
  };
  action: {
    <Ref extends FunctionReference<"action", any, any, any>>(
      ref: Ref,
      args?: FunctionArgs<Ref>,
      opts?: LiveRoutingOptions,
    ): Promise<FunctionReturnType<Ref>>;
    <T = unknown>(
      path: string,
      args?: Record<string, unknown>,
      opts?: LiveRoutingOptions,
    ): Promise<T>;
  };
  manifest: (opts?: LiveRoutingOptions) => Promise<Record<string, unknown>>;
  logs: (filter?: FunctionLogsFilter, opts?: LiveRoutingOptions) => Promise<FunctionLogEntry[]>;
}

export interface RuntimeSchemaSnapshot {
  version: number;
  tables: TableSnapshot[];
}

export type SchemaApplyInput =
  | SchemaDefinition<any>
  | SchemaSnapshot
  | RuntimeSchemaSnapshot;

export interface ServerSchemaTableInfo {
  name: string;
  rowCount: number;
  columns: number;
  indexes: number;
}

export interface ServerSchemaInfo {
  version: number;
  snapshot: RuntimeSchemaSnapshot | null;
  updatedAt: number | null;
  tables: ServerSchemaTableInfo[];
}

export interface ApplySchemaOptions extends LiveRoutingOptions {
  /** Optimistic concurrency fence: reject apply with 409 if server schema version !== expectedVersion. */
  expectedVersion?: number;
  /** Explicitly allow breaking schema changes when applying. */
  allowBreaking?: boolean;
}

export interface ApplySchemaResult {
  version: number;
  appliedStatements: string[];
  warnings: string[];
  destructiveChanges: string[];
  tables: string[];
  compatibility?: SchemaCompatibilityReport;
}

export interface AndromedusSchemaClient {
  get: (opts?: LiveRoutingOptions) => Promise<ServerSchemaInfo>;
  apply: (
    schemaOrSnapshot: SchemaApplyInput,
    opts?: ApplySchemaOptions,
  ) => Promise<ApplySchemaResult>;
  history: (limit?: number, opts?: LiveRoutingOptions) => Promise<SchemaHistoryEntry[]>;
}

export interface ServerManifestInfo {
  version: string | null;
  updatedAt: number | null;
  manifest: Record<string, unknown> | null;
}

export interface SetManifestResult {
  version: string;
  updatedAt: number;
  manifest: Record<string, unknown>;
}

export interface AndromedusManifestClient {
  get: (opts?: LiveRoutingOptions) => Promise<ServerManifestInfo>;
  set: (
    manifest: Record<string, unknown>,
    version?: string,
    opts?: LiveRoutingOptions,
  ) => Promise<SetManifestResult>;
}

export interface DbSqlStatement {
  sql: string;
  params?: unknown[];
}

export interface DbQueryResult<Row extends Record<string, unknown> = Record<string, unknown>> {
  rows: Row[];
  tables: string[];
}

export interface DbMutateResult {
  results: Array<{ rows: Record<string, unknown>[]; tables: string[] }>;
  invalidatedTables: string[];
}

export interface DbSearchOptions {
  indexName: string;
  query: string;
  filter?: Record<string, unknown>;
  limit?: number;
}

export interface AndromedusDbClient {
  query: <Row extends Record<string, unknown> = Record<string, unknown>>(
    sql: string,
    params?: unknown[],
    opts?: LiveRoutingOptions,
  ) => Promise<DbQueryResult<Row>>;
  mutate: (
    statements: DbSqlStatement[],
    invalidateTables?: string[],
    opts?: LiveRoutingOptions,
  ) => Promise<DbMutateResult>;
  search: <TDoc = Record<string, unknown>>(
    table: string,
    opts: DbSearchOptions,
    routing?: LiveRoutingOptions,
  ) => Promise<TDoc[]>;
  vectorSearch: <TDoc = Record<string, unknown>>(
    table: string,
    indexName: string,
    opts: VectorSearchOptions,
    routing?: LiveRoutingOptions,
  ) => Promise<VectorSearchHit<TDoc>[]>;
}

export interface StorageUploadUrlOptions {
  contentType?: string;
  maxBytes?: number;
  access?: StorageAccess;
  metadata?: Record<string, unknown>;
  ownerId?: string;
  expiresInSeconds?: number;
}

export interface StorageUploadOptions {
  contentType?: string;
  access?: StorageAccess;
  metadata?: Record<string, unknown>;
  ownerId?: string;
}

export interface StorageMultipartCreateOptions {
  contentType?: string;
  access?: StorageAccess;
  metadata?: Record<string, unknown>;
  ownerId?: string;
}

export interface AndromedusStorageClient {
  generateUploadUrl: (
    opts?: StorageUploadUrlOptions,
    routing?: LiveRoutingOptions,
  ) => Promise<StorageUploadUrlResult>;
  upload: (
    bytes: Uint8Array | ArrayBuffer | string,
    opts?: StorageUploadOptions,
    routing?: LiveRoutingOptions,
  ) => Promise<StorageFileMetadata>;
  get: (storageId: string, routing?: LiveRoutingOptions) => Promise<Uint8Array>;
  getMetadata: (
    storageId: string,
    routing?: LiveRoutingOptions,
  ) => Promise<StorageFileMetadata | null>;
  getUrl: (
    storageId: string,
    opts?: { expiresInSeconds?: number },
    routing?: LiveRoutingOptions,
  ) => Promise<StorageUrlResult>;
  list: (
    opts?: { limit?: number; prefix?: string; ownerId?: string; access?: StorageAccess },
    routing?: LiveRoutingOptions,
  ) => Promise<StorageFileMetadata[]>;
  delete: (
    storageId: string,
    routing?: LiveRoutingOptions,
  ) => Promise<{ deleted: boolean; storageId?: string }>;
  createMultipart: (
    opts?: StorageMultipartCreateOptions,
    routing?: LiveRoutingOptions,
  ) => Promise<MultipartUploadInit>;
  uploadPart: (
    uploadId: string,
    partNumber: number,
    bytes: Uint8Array | ArrayBuffer | string,
    routing?: LiveRoutingOptions,
  ) => Promise<MultipartPartResult>;
  completeMultipart: (
    uploadId: string,
    parts?: ReadonlyArray<{ partNumber: number; etag: string }>,
    routing?: LiveRoutingOptions,
  ) => Promise<StorageFileMetadata>;
  abortMultipart: (
    uploadId: string,
    routing?: LiveRoutingOptions,
  ) => Promise<{ aborted: boolean; uploadId?: string }>;
}

export interface RecoveryPlan {
  project: string;
  point: number;
  capturedAt: number;
  applied: number;
  schemaVersion: number;
  rows: Record<string, number>;
}
export interface RecoveryBranch extends RecoveryPlan {
  schema: RuntimeSchemaSnapshot;
  tables: Record<string, Record<string, unknown>[]>;
}
export interface RecoveryStatus {
  project: string;
  schedule: { hours: number; next: number | null; failure: string | null } | null;
  history: { point: number; kind: string; capturedAt: number; bytes: number }[];
}
export type RecoveryTime = { point: number; at?: never } | { at: number; point?: never };

export interface AndromedusSnapshotsClient {
  create: (label?: string, routing?: LiveRoutingOptions) => Promise<SnapshotMetadata>;
  list: (limit?: number, routing?: LiveRoutingOptions) => Promise<SnapshotMetadata[]>;
  restore: (snapshotId: string, routing?: LiveRoutingOptions) => Promise<SnapshotRestoreResult>;
}

export interface CdcCursorInfo {
  source: string;
  cursor: string | null;
  lastIdempotencyKey: string | null;
  lastSeq: number;
  updatedAt: number;
}

export interface CdcStatusResult {
  latestSeq: number;
  cursors: CdcCursorInfo[];
  reactivity: ReactivityEngineStats;
}

export interface CreateHostedClientTokenInput {
  /** Server-verified membership. Available as ctx.auth.requireUser().claims.room.
   * Application metadata stays in claims.app and cannot replace token grants. */
  claims?: { room?: string; app?: Record<string, unknown> };
  user: { id: string; name?: string; email?: string };
  /** Exact topics the user may subscribe to (`topics` claim). */
  topics?: readonly string[];
  /** Topic prefixes the user may subscribe to (`topicPrefixes` claim). */
  topicPrefixes?: readonly string[];
  /** Live documents the user may open and change, such as `world/lobby` (`docs` claim). */
  docs?: readonly string[];
  /** Live documents the user may only read (`docsRead` claim). */
  docsRead?: readonly string[];
  /** Grants every document whose id starts this way. Include the space: `world/`. */
  docPrefixes?: readonly string[];
  /** Defaults to 15 minutes; capped at 24 hours. */
  expiresInSeconds?: number;
}

export interface HostedClientToken {
  token: string;
  /** Present on /scoped. Register this grant ID before releasing the token. */
  jti?: string;
  /** Expiry as epoch milliseconds. */
  expiresAt: number;
}

export interface AndromedusTokensClient {
  /**
   * Mints a short-lived HS256 client token signed by the project, without
   * handling its signing secret. Grant only the topics this user may read;
   * topics under the project's scoped prefixes require such a grant.
   */
  create: (input: CreateHostedClientTokenInput) => Promise<HostedClientToken>;
}

/** One change to a live document. `path` lists the field names from the top. */
export type LiveDocumentChange =
  | { path: readonly string[]; value: DocValue }
  | { path: readonly string[]; add: number }
  | { path: readonly string[]; delete: true };

export interface LiveDocumentInfo { id: string; version: number; bytes: number; updatedAt: number }

/** Live documents from trusted code. Open clients see changes at once. */
export interface AndromedusDocsClient {
  get: <T extends object = DocObject>(id: string) => Promise<{ id: string; data: T; version: number } | null>;
  /** Resolves once the change is on disk. */
  change: (id: string, changes: readonly LiveDocumentChange[]) => Promise<{ version: number }>;
  /** Replaces the whole document. */
  set: (id: string, data: object) => Promise<{ version: number }>;
  /** Deletes the document for everyone, including what they have open. */
  delete: (id: string) => Promise<{ deleted: boolean }>;
  /** Documents in a space, by id. Pass the last id as `after` for the next page. */
  list: (space: string, options?: { prefix?: string; after?: string; limit?: number }) => Promise<LiveDocumentInfo[]>;
}

export interface AndromedusCdcClient extends CdcIngestTarget {
  ingest: (
    input: {
      changes: readonly RowChange[];
      source?: string;
      cursor?: string;
      idempotencyKey?: string;
    },
    opts?: LiveRoutingOptions,
  ) => Promise<CdcIngestResult>;
  status: (opts?: LiveRoutingOptions) => Promise<CdcStatusResult>;
}

export interface ReactiveSubscriptionRegistrationResult {
  subscriptionId: string;
  subscriptionTopic: string;
  mode: ReactivityMode;
  tables: string[];
  expiresAt?: number;
}

export interface AndromedusReactivityClient {
  subscribe: (
    spec: RegisterSubscriptionInput,
    opts?: LiveRoutingOptions,
  ) => Promise<ReactiveSubscriptionRegistrationResult>;
  unsubscribe: (
    subscriptionId: string,
    opts?: LiveRoutingOptions,
  ) => Promise<{ removed: boolean; subscriptionId: string }>;
  stats: (opts?: LiveRoutingOptions) => Promise<ReactivityEngineStats>;
}

function toRuntimeSchemaSnapshot(input: SchemaApplyInput): RuntimeSchemaSnapshot {
  const snap = isSchemaDefinition(input) ? input.toSnapshot() : input;
  if (!snap || typeof snap !== "object") {
    throw new AndromedusError(
      "invalid",
      "schema.apply() requires a SchemaDefinition or SchemaSnapshot.",
    );
  }
  const version = typeof snap.version === "number" ? snap.version : 1;
  const tables = Array.isArray(snap.tables)
    ? snap.tables
    : Object.values(snap.tables as Record<string, TableSnapshot>);
  return { version, tables };
}

function resolveApiBase(url: string, project?: string): string {
  const clean = url.trim().replace(/\/+$/, "");
  if (!clean) {
    throw new AndromedusError("invalid", "AndromedusServer requires a non-empty `url`.");
  }
  const parsed = new URL(clean);
  const path = parsed.pathname.replace(/\/+$/, "");

  if (project && !path.includes("/v1/projects/")) {
    parsed.pathname = `${path}/v1/projects/${encodeURIComponent(project)}`;
  } else {
    parsed.pathname = path;
  }

  return parsed.toString().replace(/\/+$/, "");
}

function mapHttpErrorCode(status: number, bodyCode?: string): LiveErrorCode {
  if (
    bodyCode === "unavailable" ||
    bodyCode === "unauthorized" ||
    bodyCode === "forbidden" ||
    bodyCode === "invalid" ||
    bodyCode === "not_found" ||
    bodyCode === "conflict" ||
    bodyCode === "payload_too_large" ||
    bodyCode === "limit_exceeded" ||
    bodyCode === "project_suspended" ||
    bodyCode === "timeout" ||
    bodyCode === "network" ||
    bodyCode === "internal"
  ) {
    return bodyCode;
  }
  if (status === 401) return "unauthorized";
  if (status === 403) return "forbidden";
  if (status === 404) return "not_found";
  if (status === 408) return "timeout";
  if (status === 409) return "conflict";
  if (status === 413) return "payload_too_large";
  if (status === 429) return "limit_exceeded";
  if (status === 503) return "unavailable";
  if (status >= 500) return "internal";
  return "invalid";
}

export class AndromedusServer {
  streamProbe({ hub, locationHint }: StreamRoute) {
    return this.request<StreamProbeTicket>("POST", "/stream-sessions", { hub, locationHint, probe: true });
  }

  streamSession({ hub, locationHint, userId, room, expiresInSeconds }: StreamRoute & {
    userId: string; room: string; expiresInSeconds?: number;
  }) {
    return this.request<StreamSession>("POST", "/stream-sessions", { hub, locationHint, userId, room, expiresInSeconds });
  }

  readonly baseUrl: string;
  private readonly secretKey: string;
  private readonly fetchImpl: FetchLike;
  private readonly timeoutMs: number;
  private readonly computeTimeoutMs: number;

  readonly state: AndromedusStateClient;
  readonly scheduler: AndromedusSchedulerClient;
  readonly queues: AndromedusQueuesClient;
  readonly workflows: AndromedusWorkflowsClient;
  readonly fn: AndromedusFunctionsClient;
  readonly schema: AndromedusSchemaClient;
  readonly manifest: AndromedusManifestClient;
  readonly db: AndromedusDbClient;
  readonly cdc: AndromedusCdcClient;
  readonly tokens: AndromedusTokensClient;
  readonly docs: AndromedusDocsClient;
  readonly grants: ReturnType<typeof createRealtimeGrants>;
  readonly reactivity: AndromedusReactivityClient;
  readonly storage: AndromedusStorageClient;
  readonly snapshots: AndromedusSnapshotsClient;

  constructor(options: AndromedusServerOptions) {
    if (!options?.secretKey || typeof options.secretKey !== "string") {
      throw new AndromedusError("invalid", "AndromedusServer requires a non-empty `secretKey`.");
    }
    this.baseUrl = resolveApiBase(options.url, options.project);
    this.secretKey = options.secretKey;
    this.grants = createRealtimeGrants({
      url: this.baseUrl, projectSlug: "", serverKey: this.secretKey,
    }, { fetch: options.fetch, timeoutMs: options.timeoutMs });
    const resolvedFetch = options.fetch ?? globalThis.fetch?.bind(globalThis);
    if (!resolvedFetch) {
      throw new AndromedusError("unavailable", "No `fetch` implementation available. Pass `fetch` in options.");
    }
    this.fetchImpl = resolvedFetch;
    this.timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    this.computeTimeoutMs = options.timeoutMs ?? 60_000;

    this.state = {
      get: async <T = unknown>(key: string, opts?: LiveRoutingOptions) => {
        const res = await this.request<{ entry: LiveStateEntry<T> | null }>(
          "POST",
          "/state/get",
          { key },
          opts,
        );
        return res.entry;
      },
      set: async <T = unknown>(key: string, value: T, opts?: StateWriteOptions) => {
        const res = await this.request<{ entry: LiveStateEntry<T> }>(
          "POST",
          "/state/set",
          {
            key,
            value: value ?? null,
            ttlMs: opts?.ttlMs,
            expectedVersion: opts?.expectedVersion,
            topic: opts?.topic,
            event: opts?.event,
          },
          opts,
        );
        return res.entry;
      },
      delete: (key: string, opts?: StateDeleteOptions) =>
        this.request<{ deleted: boolean }>(
          "POST",
          "/state/delete",
          {
            key,
            topic: opts?.topic,
            event: opts?.event,
          },
          opts,
        ),
      increment: async (key: string, delta = 1, opts?: StateWriteOptions) => {
        const res = await this.request<{ entry: LiveStateEntry<number> }>(
          "POST",
          "/state/increment",
          {
            key,
            delta,
            ttlMs: opts?.ttlMs,
            topic: opts?.topic,
            event: opts?.event,
          },
          opts,
        );
        return res.entry;
      },
      rateLimit: (key: string, opts: { limit: number; windowMs: number } & LiveRoutingOptions) =>
        this.request<RateLimitResult>(
          "POST",
          "/state/rate-limit",
          {
            key,
            limit: opts.limit,
            windowMs: Math.floor(opts.windowMs),
          },
          opts,
        ),
      appendLog: <T = unknown>(key: string, item: T, opts?: AppendLogOptions) =>
        this.request<StateLogEntry<T>>(
          "POST",
          "/state/log/append",
          {
            key,
            item: item ?? null,
            maxItems: opts?.maxItems,
            topic: opts?.topic,
            event: opts?.event,
          },
          opts,
        ),
      getLog: async <T = unknown>(key: string, opts?: { limit?: number } & LiveRoutingOptions) => {
        const res = await this.request<{ entries: StateLogEntry<T>[] }>(
          "POST",
          "/state/log/get",
          {
            key,
            limit: opts?.limit,
          },
          opts,
        );
        return res.entries;
      },
      list: async <T = unknown>(prefix = "", opts?: { limit?: number } & LiveRoutingOptions) => {
        const res = await this.request<{ entries: LiveStateEntry<T>[] }>(
          "POST",
          "/state/list",
          {
            prefix,
            limit: opts?.limit,
          },
          opts,
        );
        return res.entries;
      },
    };

    const scheduleJob = async <T>(
      payload: Record<string, unknown>,
      opts?: ScheduleOptions,
    ): Promise<ScheduledJob<T>> => {
      const res = await this.request<{ job: ScheduledJob<T> }>(
        "POST",
        "/jobs/schedule",
        {
          ...payload,
          id: opts?.id,
          maxAttempts: opts?.maxAttempts,
          backoffMs: opts?.backoffMs,
          webhookUrl: opts?.webhookUrl,
          webhookHeaders: opts?.webhookHeaders,
        },
        opts,
      );
      return res.job;
    };

    this.scheduler = {
      runAfter: <T = unknown>(delayMs: number, name: string, payload?: T, opts?: ScheduleOptions) => {
        if (!Number.isFinite(delayMs) || delayMs < 0) {
          throw new AndromedusError("invalid", "runAfter delayMs must be a non-negative finite number.");
        }
        return scheduleJob<T>(
          { name, payload: payload ?? null, runAt: Date.now() + Math.floor(delayMs) },
          opts,
        );
      },
      runAt: <T = unknown>(when: Date | number, name: string, payload?: T, opts?: ScheduleOptions) => {
        const ts = when instanceof Date ? when.getTime() : when;
        if (!Number.isFinite(ts)) {
          throw new AndromedusError("invalid", "runAt requires a valid Date or epoch timestamp.");
        }
        return scheduleJob<T>({ name, payload: payload ?? null, runAt: Math.floor(ts) }, opts);
      },
      every: <T = unknown>(intervalMs: number, name: string, payload?: T, opts?: ScheduleOptions) => {
        if (!Number.isFinite(intervalMs) || intervalMs <= 0) {
          throw new AndromedusError("invalid", "every intervalMs must be a positive number.");
        }
        const interval = Math.floor(intervalMs);
        return scheduleJob<T>(
          { name, payload: payload ?? null, runAt: Date.now() + interval, intervalMs: interval },
          opts,
        );
      },
      cron: <T = unknown>(expression: string, name: string, payload?: T, opts?: ScheduleOptions) => {
        if (!expression || typeof expression !== "string" || !expression.trim()) {
          throw new AndromedusError("invalid", "cron requires a non-empty cron expression.");
        }
        return scheduleJob<T>(
          { name, payload: payload ?? null, cron: expression.trim() },
          opts,
        );
      },
      cancel: (id: string, opts?: LiveRoutingOptions) =>
        this.request<{ canceled: boolean }>("POST", "/jobs/cancel", { id }, opts),
      get: async <T = unknown>(id: string, opts?: LiveRoutingOptions) => {
        const res = await this.request<{ job: ScheduledJob<T> | null }>("POST", "/jobs/get", { id }, opts);
        return res.job;
      },
      list: async (filter?: ScheduleListFilter) => {
        const res = await this.request<{ jobs: ScheduledJob[] }>(
          "POST",
          "/jobs/list",
          {
            status: filter?.status,
            name: filter?.name,
            limit: filter?.limit,
          },
          filter,
        );
        return res.jobs;
      },
    };

    this.queues = {
      send: <T = unknown>(queueName: string, body: T, opts?: QueueSendOptions) =>
        this.request<{ id: string; deduplicated: boolean }>(
          "POST",
          "/queues/send",
          {
            queue: queueName,
            body: body ?? null,
            delaySeconds: opts?.delaySeconds,
            idempotencyKey: opts?.idempotencyKey,
            maxRetries: opts?.maxRetries,
            webhookUrl: opts?.webhookUrl,
          },
          opts,
        ),
      sendBatch: async <T = unknown>(
        queueName: string,
        items: Array<QueueBatchItem<T>>,
        opts?: QueueSendBatchOptions,
      ) => {
        if (items.length === 0) {
          return { ids: [], deduplicated: 0 };
        }
        return this.request<{ ids: string[]; deduplicated: number }>(
          "POST",
          "/queues/send-batch",
          {
            queue: queueName,
            items: items.map((item) => ({
              body: item.body ?? null,
              delaySeconds: item.delaySeconds,
              idempotencyKey: item.idempotencyKey,
            })),
            maxRetries: opts?.maxRetries,
            webhookUrl: opts?.webhookUrl,
          },
          opts,
        );
      },
      stats: (queueName: string, opts?: LiveRoutingOptions) =>
        this.request<QueueStats>("POST", "/queues/stats", { queue: queueName }, opts),
      listDeadLetters: async <T = unknown>(
        queueName: string,
        opts?: { limit?: number } & LiveRoutingOptions,
      ) => {
        const res = await this.request<{ messages: DeadLetterMessage<T>[] }>(
          "POST",
          "/queues/dlq/list",
          { queue: queueName, limit: opts?.limit },
          opts,
        );
        return res.messages;
      },
      replayDeadLetter: async (queueName: string, id: string, opts?: LiveRoutingOptions) => {
        const res = await this.request<{ replayed: boolean }>(
          "POST",
          "/queues/dlq/replay",
          { queue: queueName, id },
          opts,
        );
        return res.replayed;
      },
      replayAllDeadLetters: (queueName: string, opts?: { limit?: number } & LiveRoutingOptions) =>
        this.request<{ replayed: number }>(
          "POST",
          "/queues/dlq/replay-all",
          { queue: queueName, limit: opts?.limit },
          opts,
        ),
      purgeDeadLetters: (queueName: string, opts?: LiveRoutingOptions) =>
        this.request<{ purged: number }>("POST", "/queues/dlq/purge", { queue: queueName }, opts),
    };

    this.workflows = {
      create: <Params = unknown>(name: string, opts?: WorkflowCreateOptions<Params>) =>
        this.request<WorkflowInstanceStatus>(
          "POST",
          "/workflows/create",
          {
            id: opts?.id,
            name,
            params: opts?.params ?? null,
            webhookUrl: opts?.webhookUrl,
          },
          opts,
        ),
      get: async <Params = unknown, Output = unknown>(id: string, opts?: LiveRoutingOptions) => {
        const res = await this.request<{ instance: WorkflowInstanceDetail<Params, Output> | null }>(
          "POST",
          "/workflows/get",
          { id },
          opts,
        );
        return res.instance;
      },
      sendEvent: (id: string, event: { type: string; payload?: unknown }, opts?: LiveRoutingOptions) =>
        this.request<{ accepted: boolean }>(
          "POST",
          "/workflows/event",
          {
            id,
            type: event.type,
            payload: event.payload ?? null,
          },
          opts,
        ),
      pause: (id: string, opts?: LiveRoutingOptions) =>
        this.request<WorkflowInstanceStatus>("POST", "/workflows/pause", { id }, opts),
      resume: (id: string, opts?: LiveRoutingOptions) =>
        this.request<WorkflowInstanceStatus>("POST", "/workflows/resume", { id }, opts),
      terminate: (id: string, opts?: LiveRoutingOptions) =>
        this.request<WorkflowInstanceStatus>("POST", "/workflows/terminate", { id }, opts),
      dispatchExternal: (
        workflowId: string,
        stepName: string,
        opts: WorkflowExternalStepOptions,
        routing?: LiveRoutingOptions,
      ) =>
        this.request<WorkflowExternalDispatchResult>(
          "POST",
          `/workflows/${encodeURIComponent(workflowId)}/dispatch-external`,
          {
            stepName,
            url: opts.url,
            payload: opts.payload,
            headers: opts.headers,
            timeoutMs: opts.timeoutMs,
            maxRetries: opts.maxRetries,
          },
          routing,
        ),
      completeCallback: (
        workflowId: string,
        stepName: string,
        payload: WorkflowCallbackPayload,
        opts?: LiveRoutingOptions & { callbackToken?: string },
      ) =>
        this.request<WorkflowInstanceDetail>(
          "POST",
          `/workflows/${encodeURIComponent(workflowId)}/callback/${encodeURIComponent(stepName)}`,
          {
            ok: payload.ok,
            output: payload.output,
            error: payload.error,
            nonRetryable: payload.nonRetryable,
          },
          opts,
          undefined,
          opts?.callbackToken
            ? { "X-Andromedus-Callback-Token": opts.callbackToken }
            : undefined,
        ),
    };

    const callFunction = async <T>(
      kind: "query" | "mutation" | "action",
      refOrPath: FunctionReference<any, any, any, any> | string,
      args?: unknown,
      opts?: LiveRoutingOptions,
    ): Promise<T> => {
      const path = getFunctionPath(refOrPath);
      const res = await this.request<unknown>(
        "POST",
        `/fn/${kind}`,
        { path, args: args ?? {} },
        opts,
      );
      if (res && typeof res === "object" && !Array.isArray(res) && "value" in res) {
        return (res as { value: T }).value;
      }
      return res as T;
    };

    const computeRequest = async <T>(body: Record<string, unknown>) =>
      (await this.request<{ value: T }>("POST", "/fn/compute", body)).value;
    this.fn = {
      compute: ((ref: FunctionReference<"action", any> | string, args: unknown = {}) => computeRequest({
        op: "run", path: getFunctionPath(ref), args,
      })) as AndromedusFunctionsClient["compute"],
      computeUsage: () => computeRequest<ComputeUsage>({ op: "usage" }),
      setComputeBudget: (dailyCpuMs) => computeRequest<ComputeUsage>({ op: "configure", dailyCpuMs }),
      query: ((
        refOrPath: FunctionReference<"query", any, any, any> | string,
        args?: unknown,
        opts?: LiveRoutingOptions,
      ) => callFunction("query", refOrPath, args, opts)) as AndromedusFunctionsClient["query"],
      mutation: ((
        refOrPath: FunctionReference<"mutation", any, any, any> | string,
        args?: unknown,
        opts?: LiveRoutingOptions,
      ) => callFunction("mutation", refOrPath, args, opts)) as AndromedusFunctionsClient["mutation"],
      action: ((
        refOrPath: FunctionReference<"action", any, any, any> | string,
        args?: unknown,
        opts?: LiveRoutingOptions,
      ) => callFunction("action", refOrPath, args, opts)) as AndromedusFunctionsClient["action"],
      manifest: (opts?: LiveRoutingOptions) =>
        this.request<Record<string, unknown>>("GET", "/fn/manifest", undefined, opts),
      logs: async (filter?: FunctionLogsFilter, opts?: LiveRoutingOptions) => {
        const routing: LiveRoutingOptions = {
          hub: opts?.hub ?? filter?.hub,
          shardKey: opts?.shardKey ?? filter?.shardKey,
        };
        const res = await this.request<FunctionLogEntry[] | { logs: FunctionLogEntry[] }>(
          "GET",
          "/fn/logs",
          undefined,
          routing,
          {
            traceId: filter?.traceId,
            linked: filter?.linked ? "true" : undefined,
            path: filter?.path,
            kind: filter?.kind,
            level: filter?.level,
            status: filter?.status,
            limit: filter?.limit !== undefined ? String(filter.limit) : undefined,
            since: filter?.since !== undefined ? String(filter.since) : undefined,
          },
        );
        return Array.isArray(res) ? res : (res.logs ?? []);
      },
    };

    this.schema = {
      get: (opts?: LiveRoutingOptions) =>
        this.request<ServerSchemaInfo>("GET", "/schema", undefined, opts),
      apply: (schemaOrSnapshot: SchemaApplyInput, opts?: ApplySchemaOptions) =>
        this.request<ApplySchemaResult>(
          "POST",
          "/schema/apply",
          {
            snapshot: toRuntimeSchemaSnapshot(schemaOrSnapshot),
            expectedVersion: opts?.expectedVersion,
            allowBreaking: opts?.allowBreaking,
          },
          opts,
        ),
      history: async (limit?: number, opts?: LiveRoutingOptions) => {
        const res = await this.request<SchemaHistoryEntry[] | { history: SchemaHistoryEntry[] }>(
          "GET",
          "/schema/history",
          undefined,
          opts,
          {
            limit: limit !== undefined ? String(limit) : undefined,
          },
        );
        return Array.isArray(res) ? res : (res.history ?? []);
      },
    };

    this.manifest = {
      get: (opts?: LiveRoutingOptions) =>
        this.request<ServerManifestInfo>("GET", "/manifest", undefined, opts),
      set: (manifest: Record<string, unknown>, version?: string, opts?: LiveRoutingOptions) =>
        this.request<SetManifestResult>(
          "POST",
          "/manifest",
          { manifest, version },
          opts,
        ),
    };

    this.db = {
      query: <Row extends Record<string, unknown> = Record<string, unknown>>(
        sql: string,
        params?: unknown[],
        opts?: LiveRoutingOptions,
      ) =>
        this.request<DbQueryResult<Row>>(
          "POST",
          "/db/query",
          { sql, ...(params !== undefined ? { params } : {}) },
          opts,
        ),
      mutate: (
        statements: DbSqlStatement[],
        invalidateTables?: string[],
        opts?: LiveRoutingOptions,
      ) =>
        this.request<DbMutateResult>(
          "POST",
          "/db/mutate",
          {
            statements,
            ...(invalidateTables !== undefined ? { invalidateTables } : {}),
          },
          opts,
        ),
      search: async <TDoc = Record<string, unknown>>(
        table: string,
        opts: DbSearchOptions,
        routing?: LiveRoutingOptions,
      ) => {
        const res = await this.request<TDoc[] | { items: TDoc[]; engine?: string }>(
          "POST",
          "/db/search",
          {
            table,
            indexName: opts.indexName,
            query: opts.query,
            filter: opts.filter,
            limit: opts.limit,
          },
          routing,
        );
        return Array.isArray(res) ? res : (res.items ?? []);
      },
      vectorSearch: async <TDoc = Record<string, unknown>>(
        table: string,
        indexName: string,
        opts: VectorSearchOptions,
        routing?: LiveRoutingOptions,
      ) => {
        const res = await this.request<
          VectorSearchHit<TDoc>[] | { hits: VectorSearchHit<TDoc>[] }
        >(
          "POST",
          "/db/vector-search",
          {
            table,
            indexName,
            vector: [...opts.vector],
            limit: opts.limit,
            filter: opts.filter,
            metric: opts.metric,
            minScore: opts.minScore,
          },
          routing,
        );
        return Array.isArray(res) ? res : (res.hits ?? []);
      },
    };

    this.cdc = {
      ingest: (
        input: {
          changes: readonly RowChange[];
          source?: string;
          cursor?: string;
          idempotencyKey?: string;
        },
        opts?: LiveRoutingOptions,
      ) =>
        this.request<CdcIngestResult>(
          "POST",
          "/cdc/ingest",
          {
            changes: input.changes,
            source: input.source,
            cursor: input.cursor,
            idempotencyKey: input.idempotencyKey,
          },
          opts,
        ),
      status: (opts?: LiveRoutingOptions) =>
        this.request<CdcStatusResult>("GET", "/cdc/status", undefined, opts),
    };

    this.tokens = {
      create: async (input: CreateHostedClientTokenInput) => {
        if (!input?.user?.id) {
          throw new AndromedusError("invalid", "tokens.create requires `user.id`.");
        }
        return this.request<HostedClientToken>("POST", "/tokens", {
          user: input.user,
          claims: input.claims,
          topics: input.topics,
          topicPrefixes: input.topicPrefixes,
          docs: input.docs,
          docsRead: input.docsRead,
          docPrefixes: input.docPrefixes,
          expiresInSeconds: input.expiresInSeconds,
        });
      },
    };

    this.docs = {
      get: async <T extends object = DocObject>(id: string) =>
        (await this.request<{ doc: { id: string; data: T; version: number } | null }>("POST", "/docs/get", { id })).doc,
      change: (id, changes) => this.request<{ version: number }>("POST", "/docs/change", {
        id, ops: changes.map(change => ({ p: change.path, ...("add" in change ? { add: change.add } : "value" in change ? { v: change.value } : {}) })),
      }),
      set: (id, data) => this.request<{ version: number }>("POST", "/docs/change", { id, ops: [{ p: [], v: data }] }),
      delete: id => this.request<{ deleted: boolean }>("POST", "/docs/delete", { id }),
      list: async (space, options) => (await this.request<{ docs: LiveDocumentInfo[] }>("POST", "/docs/list", { space, ...options })).docs,
    };

    this.reactivity = {
      subscribe: (spec: RegisterSubscriptionInput, opts?: LiveRoutingOptions) =>
        this.request<ReactiveSubscriptionRegistrationResult>(
          "POST",
          "/reactivity/subscribe",
          { ...spec },
          opts,
        ),
      unsubscribe: (subscriptionId: string, opts?: LiveRoutingOptions) =>
        this.request<{ removed: boolean; subscriptionId: string }>(
          "POST",
          "/reactivity/unsubscribe",
          { subscriptionId },
          opts,
        ),
      stats: (opts?: LiveRoutingOptions) =>
        this.request<ReactivityEngineStats>("GET", "/reactivity/stats", undefined, opts),
    };

    const toBinaryBody = (bytes: Uint8Array | ArrayBuffer | string): Uint8Array => {
      if (typeof bytes === "string") return textEncoder.encode(bytes);
      if (bytes instanceof ArrayBuffer) return new Uint8Array(bytes);
      return bytes;
    };

    this.storage = {
      generateUploadUrl: (opts?: StorageUploadUrlOptions, routing?: LiveRoutingOptions) =>
        this.request<StorageUploadUrlResult>(
          "POST",
          "/storage/upload-url",
          {
            contentType: opts?.contentType,
            maxBytes: opts?.maxBytes,
            access: opts?.access,
            metadata: opts?.metadata,
            ownerId: opts?.ownerId,
            expiresInSeconds: opts?.expiresInSeconds,
          },
          routing,
        ),
      upload: async (
        bytes: Uint8Array | ArrayBuffer | string,
        opts?: StorageUploadOptions,
        routing?: LiveRoutingOptions,
      ) => {
        const body = toBinaryBody(bytes);
        const extraHeaders: Record<string, string> = {
          "Content-Type": opts?.contentType ?? "application/octet-stream",
          Accept: "application/json",
        };
        if (opts?.access) {
          extraHeaders["X-Andromedus-Access"] = opts.access;
        }
        if (opts?.metadata !== undefined) {
          // HTTP headers are byte strings. Escape UTF-16 code units as JSON,
          // including both halves of surrogate pairs in Unicode filenames.
          extraHeaders["X-Andromedus-Metadata"] = JSON.stringify(opts.metadata).replace(
            /[^\x20-\x7e]/g, c => "\\u" + c.charCodeAt(0).toString(16).padStart(4, "0"),
          );
        }
        const res = await this.requestRaw(
          "POST",
          "/storage/upload",
          body,
          routing,
          {
            access: opts?.access,
            ownerId: opts?.ownerId,
          },
          extraHeaders,
        );
        return (await this.parseJsonResponse<StorageFileMetadata>(res)) as StorageFileMetadata;
      },
      get: async (storageId: string, routing?: LiveRoutingOptions) => {
        const res = await this.requestRaw(
          "GET",
          `/storage/files/${encodeURIComponent(storageId)}`,
          undefined,
          routing,
        );
        return new Uint8Array(await res.arrayBuffer());
      },
      getMetadata: async (storageId: string, routing?: LiveRoutingOptions) => {
        try {
          return await this.request<StorageFileMetadata>(
            "GET",
            `/storage/files/${encodeURIComponent(storageId)}/metadata`,
            undefined,
            routing,
          );
        } catch (err) {
          if (err instanceof AndromedusError && err.code === "not_found") {
            return null;
          }
          throw err;
        }
      },
      getUrl: (
        storageId: string,
        opts?: { expiresInSeconds?: number },
        routing?: LiveRoutingOptions,
      ) =>
        this.request<StorageUrlResult>(
          "POST",
          `/storage/files/${encodeURIComponent(storageId)}/url`,
          { expiresInSeconds: opts?.expiresInSeconds },
          routing,
        ),
      list: async (
        opts?: { limit?: number; prefix?: string; ownerId?: string; access?: StorageAccess },
        routing?: LiveRoutingOptions,
      ) => {
        const res = await this.request<
          StorageFileMetadata[] | { files: StorageFileMetadata[] }
        >("GET", "/storage/files", undefined, routing, {
          limit: opts?.limit !== undefined ? String(opts.limit) : undefined,
          prefix: opts?.prefix,
          ownerId: opts?.ownerId,
          access: opts?.access,
        });
        return Array.isArray(res) ? res : (res.files ?? []);
      },
      delete: (storageId: string, routing?: LiveRoutingOptions) =>
        this.request<{ deleted: boolean; storageId?: string }>(
          "DELETE",
          `/storage/files/${encodeURIComponent(storageId)}`,
          undefined,
          routing,
        ),
      createMultipart: (opts?: StorageMultipartCreateOptions, routing?: LiveRoutingOptions) =>
        this.request<MultipartUploadInit>(
          "POST",
          "/storage/multipart/create",
          {
            contentType: opts?.contentType,
            access: opts?.access,
            metadata: opts?.metadata,
            ownerId: opts?.ownerId,
          },
          routing,
        ),
      uploadPart: async (
        uploadId: string,
        partNumber: number,
        bytes: Uint8Array | ArrayBuffer | string,
        routing?: LiveRoutingOptions,
      ) => {
        const body = toBinaryBody(bytes);
        const res = await this.requestRaw(
          "PUT",
          `/storage/multipart/${encodeURIComponent(uploadId)}/part/${partNumber}`,
          body,
          routing,
          undefined,
          {
            "Content-Type": "application/octet-stream",
            Accept: "application/json",
          },
        );
        return (await this.parseJsonResponse<MultipartPartResult>(res)) as MultipartPartResult;
      },
      completeMultipart: (
        uploadId: string,
        parts?: ReadonlyArray<{ partNumber: number; etag: string }>,
        routing?: LiveRoutingOptions,
      ) =>
        this.request<StorageFileMetadata>(
          "POST",
          `/storage/multipart/${encodeURIComponent(uploadId)}/complete`,
          { parts: parts ? [...parts] : undefined },
          routing,
        ),
      abortMultipart: (uploadId: string, routing?: LiveRoutingOptions) =>
        this.request<{ aborted: boolean; uploadId?: string }>(
          "DELETE",
          `/storage/multipart/${encodeURIComponent(uploadId)}`,
          undefined,
          routing,
        ),
    };

    this.snapshots = {
      create: (label?: string, routing?: LiveRoutingOptions) =>
        this.request<SnapshotMetadata>(
          "POST",
          "/snapshots/create",
          { label },
          routing,
        ),
      list: async (limit?: number, routing?: LiveRoutingOptions) => {
        const res = await this.request<
          SnapshotMetadata[] | { snapshots: SnapshotMetadata[] }
        >("GET", "/snapshots", undefined, routing, {
          limit: limit !== undefined ? String(limit) : undefined,
        });
        return Array.isArray(res) ? res : (res.snapshots ?? []);
      },
      restore: (snapshotId: string, routing?: LiveRoutingOptions) =>
        this.request<SnapshotRestoreResult>(
          "POST",
          `/snapshots/${encodeURIComponent(snapshotId)}/restore`,
          {},
          routing,
        ),
    };
  }

  /** Inspect a hub's recovery points, control backups or read an isolated copy. */
  recovery(input: { action: "branch"; confirm: string } & RecoveryTime, routing?: LiveRoutingOptions): Promise<RecoveryBranch>;
  recovery(input: { action: "plan" } & RecoveryTime, routing?: LiveRoutingOptions): Promise<RecoveryPlan>;
  recovery(input: { action: "status" } | { action: "checkpoint" | "disable"; confirm: string }
    | { action: "schedule"; confirm: string; hours: number }, routing?: LiveRoutingOptions): Promise<RecoveryStatus>;
  recovery(input: Record<string, unknown>, routing?: LiveRoutingOptions): Promise<RecoveryBranch | RecoveryPlan | RecoveryStatus> {
    return this.request("POST", "/recovery", input, routing);
  }

  publish<T = unknown>(
    topic: string,
    input: PublishInput<T>,
    opts?: PublishOptions,
  ): Promise<PublishResult> {
    if (!topic) {
      throw new AndromedusError("invalid", "publish requires a non-empty topic.");
    }
    if (!input?.event || !input.event.trim()) {
      throw new AndromedusError("invalid", "publish requires a non-empty event name.");
    }
    const ephemeral = opts?.ephemeral ?? input.ephemeral;
    return this.request<PublishResult>(
      "POST",
      "/publish",
      {
        topic,
        event: input.event.trim(),
        payload: input.payload ?? null,
        ...(ephemeral !== undefined ? { ephemeral: Boolean(ephemeral) } : {}),
      },
      opts,
    );
  }

  async publishBatch<T = unknown>(
    items: ReadonlyArray<PublishBatchItem<T>>,
    opts?: PublishBatchOptions,
  ): Promise<PublishBatchResult> {
    if (!Array.isArray(items) || items.length === 0) {
      return { results: [], delivered: 0 };
    }
    const normalized = items.map((item, idx) => {
      if (!item?.topic || typeof item.topic !== "string" || !item.topic.trim()) {
        throw new AndromedusError("invalid", `publishBatch item at index ${idx} requires a non-empty topic.`);
      }
      if (!item.event || typeof item.event !== "string" || !item.event.trim()) {
        throw new AndromedusError("invalid", `publishBatch item at index ${idx} requires a non-empty event name.`);
      }
      const entry: Record<string, unknown> = {
        topic: item.topic,
        event: item.event.trim(),
        payload: item.payload ?? null,
      };
      if (item.ephemeral !== undefined) entry.ephemeral = Boolean(item.ephemeral);
      if (item.hub !== undefined) entry.hub = item.hub;
      if (item.shardKey !== undefined) entry.shardKey = item.shardKey;
      return entry;
    });
    return this.request<PublishBatchResult>(
      "POST",
      "/publish/batch",
      {
        items: normalized,
        ...(opts?.ephemeral !== undefined ? { ephemeral: Boolean(opts.ephemeral) } : {}),
      },
      opts,
    );
  }

  invalidate(topics: string | string[], opts?: LiveRoutingOptions): Promise<InvalidateResult> {
    const list = Array.isArray(topics) ? topics : [topics];
    if (list.length === 0) {
      throw new AndromedusError("invalid", "invalidate requires at least one topic.");
    }
    return this.request<InvalidateResult>("POST", "/invalidate", { topics: list }, opts);
  }

  async presence<T = Record<string, unknown>>(
    topic: string,
    opts?: LiveRoutingOptions,
  ): Promise<LivePresencePeer<T>[]> {
    if (!topic) {
      throw new AndromedusError("invalid", "presence requires a non-empty topic.");
    }
    const res = await this.request<{ peers: LivePresencePeer<T>[] }>(
      "GET",
      "/presence",
      undefined,
      opts,
      { topic },
    );
    return res.peers;
  }

  stats(opts?: LiveRoutingOptions): Promise<ProjectHubStats> {
    return this.request<ProjectHubStats>("GET", "/stats", undefined, opts);
  }

  private async request<T>(
    method: "GET" | "POST" | "PUT" | "DELETE",
    path: string,
    body?: Record<string, unknown>,
    routing?: LiveRoutingOptions,
    extraQuery?: Record<string, string | undefined>,
    extraHeaders?: Record<string, string>,
  ): Promise<T> {
    const target = new URL(`${this.baseUrl}${path}`);

    if (routing?.hub) {
      target.searchParams.set("hub", routing.hub);
    }
    if (routing?.shardKey) {
      target.searchParams.set("shardKey", routing.shardKey);
    }
    if (extraQuery) {
      for (const [k, v] of Object.entries(extraQuery)) {
        if (v !== undefined) target.searchParams.set(k, v);
      }
    }

    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.secretKey}`,
      Accept: "application/json",
      ...(extraHeaders ?? {}),
    };

    let serializedBody: string | undefined;
    if (method === "POST" || method === "PUT") {
      headers["Content-Type"] = "application/json";
      const payload: Record<string, unknown> = { ...(body ?? {}) };
      if (routing?.hub !== undefined) payload.hub = routing.hub;
      if (routing?.shardKey !== undefined) payload.shardKey = routing.shardKey;
      // Strip undefined keys for clean JSON payloads.
      for (const key of Object.keys(payload)) {
        if (payload[key] === undefined) delete payload[key];
      }
      serializedBody = JSON.stringify(payload);
    }

    const res = await this.sendFetch(method, path, target.toString(), headers, serializedBody);
    return this.parseJsonResponse<T>(res);
  }

  private async requestRaw(
    method: "GET" | "POST" | "PUT" | "DELETE",
    path: string,
    body?: Uint8Array,
    routing?: LiveRoutingOptions,
    extraQuery?: Record<string, string | undefined>,
    extraHeaders?: Record<string, string>,
  ): Promise<Response> {
    const target = new URL(`${this.baseUrl}${path}`);

    if (routing?.hub) {
      target.searchParams.set("hub", routing.hub);
    }
    if (routing?.shardKey) {
      target.searchParams.set("shardKey", routing.shardKey);
    }
    if (extraQuery) {
      for (const [k, v] of Object.entries(extraQuery)) {
        if (v !== undefined) target.searchParams.set(k, v);
      }
    }

    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.secretKey}`,
      ...(extraHeaders ?? {}),
    };

    const res = await this.sendFetch(
      method,
      path,
      target.toString(),
      headers,
      body as BodyInit | undefined,
    );
    if (!res.ok) {
      await this.throwHttpError(res);
    }
    return res;
  }

  private async sendFetch(
    method: string,
    path: string,
    url: string,
    headers: Record<string, string>,
    body?: BodyInit,
  ): Promise<Response> {
    const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
    const timeoutMs = path === "/fn/compute" ? this.computeTimeoutMs : this.timeoutMs;
    const timer =
      controller && timeoutMs > 0 && Number.isFinite(timeoutMs)
        ? setTimeout(() => controller.abort(), timeoutMs)
        : null;

    try {
      return await this.fetchImpl(url, {
        method,
        headers,
        body,
        signal: controller?.signal,
      });
    } catch (err) {
      if (timer) clearTimeout(timer);
      const isAbort = err instanceof Error && err.name === "AbortError";
      throw new AndromedusError(
        isAbort ? "timeout" : "network",
        isAbort
          ? `Andromedus request timed out after ${timeoutMs}ms (${method} ${path}).`
          : `Andromedus network error: ${err instanceof Error ? err.message : String(err)}`,
        { cause: err },
      );
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  private async throwHttpError(res: Response): Promise<never> {
    const rawText = await res.text();
    let parsed: unknown = {};
    if (rawText) {
      try {
        parsed = JSON.parse(rawText);
      } catch {
        parsed = { message: rawText };
      }
    }
    const errBody = (parsed && typeof parsed === "object" ? parsed : {}) as {
      error?: string;
      code?: string;
      message?: string;
      topic?: string;
    };
    const code = mapHttpErrorCode(res.status, errBody.code ?? errBody.error);
    throw new AndromedusError(
      code,
      errBody.message ?? `Andromedus request failed (${res.status}).`,
      { status: res.status, topic: errBody.topic, details: parsed },
    );
  }

  private async parseJsonResponse<T>(res: Response): Promise<T> {
    if (!res.ok) {
      return this.throwHttpError(res);
    }
    const rawText = await res.text();
    let parsed: unknown = {};
    if (rawText) {
      try {
        parsed = JSON.parse(rawText);
      } catch {
        parsed = { message: rawText };
      }
    }
    return parsed as T;
  }
}

/** Create a server-side Andromedus SDK instance. */
export function createAndromedusServer(options: AndromedusServerOptions): AndromedusServer {
  return new AndromedusServer(options);
}

/** Backwards-compatible alias for `createAndromedusServer`. */
export const createLiveServer = createAndromedusServer;

// ---------------------------------------------------------------------------
// Zero-dependency Web Crypto helpers: HS256 JWT minting & Webhook verification
// ---------------------------------------------------------------------------

function bytesToBase64Url(bytes: Uint8Array): string {
  let base64: string;
  if (typeof globalThis.btoa === "function") {
    let binary = "";
    const chunk = 0x8000;
    for (let i = 0; i < bytes.length; i += chunk) {
      binary += String.fromCharCode(...bytes.subarray(i, i + chunk));
    }
    base64 = globalThis.btoa(binary);
  } else if (typeof Buffer !== "undefined") {
    base64 = Buffer.from(bytes).toString("base64");
  } else {
    throw new AndromedusError("unavailable", "No base64 encoder available in this runtime.");
  }
  return base64.replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

function hexToBytes(hex: string): Uint8Array | null {
  const clean = hex.trim();
  if (clean.length === 0 || clean.length % 2 !== 0 || !/^[0-9a-fA-F]+$/.test(clean)) {
    return null;
  }
  const out = new Uint8Array(clean.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(clean.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function constantTimeEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) {
    diff |= a[i]! ^ b[i]!;
  }
  return diff === 0;
}

const hmacKeyCache = new Map<string, Promise<CryptoKey>>();
const MAX_HMAC_KEY_CACHE = 64;

function importHmacKeyCached(secret: string): Promise<CryptoKey> {
  const cached = hmacKeyCache.get(secret);
  if (cached) {
    hmacKeyCache.delete(secret);
    hmacKeyCache.set(secret, cached);
    return cached;
  }
  const keyPromise = globalThis.crypto.subtle
    .importKey(
      "raw",
      textEncoder.encode(secret),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["sign"],
    )
    .catch((err) => {
      if (hmacKeyCache.get(secret) === keyPromise) hmacKeyCache.delete(secret);
      throw err;
    });
  if (hmacKeyCache.size >= MAX_HMAC_KEY_CACHE) {
    const oldest = hmacKeyCache.keys().next().value;
    if (oldest !== undefined) hmacKeyCache.delete(oldest);
  }
  hmacKeyCache.set(secret, keyPromise);
  return keyPromise;
}

async function hmacSha256(secret: string, data: Uint8Array): Promise<Uint8Array> {
  if (!globalThis.crypto?.subtle) {
    throw new AndromedusError("unavailable", "Web Crypto API (`crypto.subtle`) is required.");
  }
  const key = await importHmacKeyCached(secret);
  const sig = await globalThis.crypto.subtle.sign("HMAC", key, data as BufferSource);
  return new Uint8Array(sig);
}

export interface CreateClientTokenInput {
  /** Shared HMAC-SHA256 signing secret (or your Andromedus JWT signing secret). */
  secret: string;
  /** Authenticated user identity embedded into the JWT. */
  user: LiveUser;
  /** Token lifetime in seconds (default `3600` = 1 hour). */
  expiresInSeconds?: number;
  /** Optional JWT `iss` claim. */
  issuer?: string;
  /** Optional JWT `aud` claim. */
  audience?: string | string[];
  /** Optional additional custom claims merged into the JWT payload. */
  claims?: Record<string, unknown>;
  /** Optional override for current epoch time in seconds (useful for deterministic tests). */
  nowSeconds?: number;
}

/**
 * Mint a short-lived HS256 JWT for `andromedus` clients using pure Web Crypto (zero external deps).
 * Runs in Node.js, Bun, Deno, Cloudflare Workers, and Vercel Edge.
 */
export async function createClientToken(input: CreateClientTokenInput): Promise<string> {
  if (!input.secret) {
    throw new AndromedusError("invalid", "createClientToken requires a non-empty `secret`.");
  }
  if (!input.user?.id) {
    throw new AndromedusError("invalid", "createClientToken requires `user.id`.");
  }
  const expiresIn = input.expiresInSeconds ?? DEFAULT_TOKEN_EXPIRES_IN_SECONDS;
  if (!Number.isFinite(expiresIn) || expiresIn <= 0) {
    throw new AndromedusError("invalid", "expiresInSeconds must be a positive number.");
  }

  const now = Math.floor(input.nowSeconds ?? Date.now() / 1000);
  const header = { alg: "HS256", typ: "JWT" };
  const payload: Record<string, unknown> = {
    ...(input.user.claims ?? {}),
    ...(input.claims ?? {}),
    sub: input.user.id,
    iat: now,
    exp: now + Math.floor(expiresIn),
  };

  if (input.user.email !== undefined) payload.email = input.user.email;
  if (input.user.name !== undefined) payload.name = input.user.name;
  if (input.user.image !== undefined) {
    payload.picture = input.user.image;
    payload.image = input.user.image;
  }
  if (input.user.roles !== undefined) payload.roles = input.user.roles;
  if (input.issuer !== undefined) payload.iss = input.issuer;
  if (input.audience !== undefined) payload.aud = input.audience;

  const headerB64 = bytesToBase64Url(textEncoder.encode(JSON.stringify(header)));
  const payloadB64 = bytesToBase64Url(textEncoder.encode(JSON.stringify(payload)));
  const signingInput = `${headerB64}.${payloadB64}`;
  const sigBytes = await hmacSha256(input.secret, textEncoder.encode(signingInput));
  return `${signingInput}.${bytesToBase64Url(sigBytes)}`;
}

export interface SignWebhookPayloadInput {
  secret: string;
  timestamp: string | number;
  rawBody: string | Uint8Array;
}

/** Compute a `v1=<hex>` HMAC-SHA256 webhook signature over `${timestamp}.${rawBody}`. */
export async function signWebhookPayload(input: SignWebhookPayloadInput): Promise<string> {
  const ts = String(input.timestamp).trim();
  const bodyBytes =
    typeof input.rawBody === "string" ? textEncoder.encode(input.rawBody) : input.rawBody;
  const prefixBytes = textEncoder.encode(`${ts}.`);
  const combined = new Uint8Array(prefixBytes.length + bodyBytes.length);
  combined.set(prefixBytes, 0);
  combined.set(bodyBytes, prefixBytes.length);
  const mac = await hmacSha256(input.secret, combined);
  return `v1=${bytesToHex(mac)}`;
}

export type WebhookHeadersLike =
  | Headers
  | Record<string, string | string[] | null | undefined>;

function lookupWebhookHeader(
  headers: WebhookHeadersLike | null | undefined,
  ...names: string[]
): string | undefined {
  if (!headers) return undefined;
  if (typeof (headers as Headers).get === "function") {
    const h = headers as Headers;
    for (const name of names) {
      const value = h.get(name);
      if (typeof value === "string" && value.trim()) {
        return value.trim();
      }
    }
    return undefined;
  }

  const entries = Object.entries(headers as Record<string, string | string[] | null | undefined>);
  for (const name of names) {
    const target = name.toLowerCase();
    for (const [k, raw] of entries) {
      if (k.toLowerCase() !== target) continue;
      const val = Array.isArray(raw) ? raw[0] : raw;
      if (typeof val === "string" && val.trim()) {
        return val.trim();
      }
    }
  }
  return undefined;
}

export interface VerifyWebhookSignatureInput {
  /** Project webhook signing secret. */
  secret: string;
  /**
   * Optional HTTP headers (`Headers` or plain `Record<string, string>` / Node `req.headers`).
   * Looks up `X-Andromedus-Signature` / `X-Andromedus-Timestamp` first, falling back to
   * legacy `X-Durango-Live-Signature` / `X-Durango-Live-Timestamp` (case-insensitive).
   */
  headers?: WebhookHeadersLike | null | undefined;
  /** Value of the signature header (supports `"v1=<hex>"`, raw `"<hex>"`, or `"t=<ts>,v1=<hex>"`). Optional when `headers` is provided. */
  signatureHeader?: string | null | undefined;
  /** Value of the timestamp header (Unix seconds or milliseconds; optional if `headers` is provided or embedded as `t=` in `signatureHeader`). */
  timestampHeader?: string | null | undefined;
  /** Raw, unparsed HTTP request body. */
  rawBody: string | Uint8Array;
  /** Maximum allowed clock skew / replay window in seconds (default `300`). */
  maxSkewSeconds?: number;
  /** Optional override for current epoch time in ms (useful for tests). */
  nowMs?: number;
}

/**
 * Constant-time HMAC-SHA256 verification helper for incoming Andromedus job/queue webhooks.
 */
export async function verifyWebhookSignature(input: VerifyWebhookSignatureInput): Promise<boolean> {
  const resolvedSignatureHeader =
    input.signatureHeader?.trim() ||
    lookupWebhookHeader(input.headers, WEBHOOK_SIGNATURE_HEADER, LEGACY_WEBHOOK_SIGNATURE_HEADER);

  if (!input.secret || !resolvedSignatureHeader) {
    return false;
  }

  let timestampRaw =
    input.timestampHeader?.trim() ||
    lookupWebhookHeader(input.headers, WEBHOOK_TIMESTAMP_HEADER, LEGACY_WEBHOOK_TIMESTAMP_HEADER) ||
    "";
  const candidateHexes: string[] = [];

  const header = resolvedSignatureHeader;
  if (header.includes(",")) {
    for (const part of header.split(",")) {
      const [k, v] = part.trim().split("=");
      if (!k || !v) continue;
      if (k === "t" && !timestampRaw) {
        timestampRaw = v.trim();
      } else if (k === "v1") {
        candidateHexes.push(v.trim());
      }
    }
  } else if (header.startsWith("v1=")) {
    candidateHexes.push(header.slice("v1=".length).trim());
  } else if (header.startsWith("sha256=")) {
    candidateHexes.push(header.slice("sha256=".length).trim());
  } else {
    candidateHexes.push(header);
  }

  if (!timestampRaw || candidateHexes.length === 0) {
    return false;
  }

  const parsedTs = Number(timestampRaw);
  if (!Number.isFinite(parsedTs) || parsedTs <= 0) {
    return false;
  }

  const tsSeconds = parsedTs > 1e12 ? parsedTs / 1000 : parsedTs;
  const nowSeconds = (input.nowMs ?? Date.now()) / 1000;
  const maxSkew = input.maxSkewSeconds ?? DEFAULT_WEBHOOK_MAX_SKEW_SECONDS;
  if (Math.abs(nowSeconds - tsSeconds) > maxSkew) {
    return false;
  }

  const bodyBytes =
    typeof input.rawBody === "string" ? textEncoder.encode(input.rawBody) : input.rawBody;
  const prefixBytes = textEncoder.encode(`${timestampRaw}.`);
  const combined = new Uint8Array(prefixBytes.length + bodyBytes.length);
  combined.set(prefixBytes, 0);
  combined.set(bodyBytes, prefixBytes.length);
  const expected = await hmacSha256(input.secret, combined);

  for (const hex of candidateHexes) {
    const provided = hexToBytes(hex);
    if (provided && constantTimeEqual(expected, provided)) {
      return true;
    }
  }

  return false;
}

export {
  AndromedusServer as DurangoLiveServer,
  type AndromedusServerOptions as DurangoLiveServerOptions,
  type AndromedusStateClient as DurangoLiveStateClient,
  type AndromedusSchedulerClient as DurangoLiveSchedulerClient,
  type AndromedusQueuesClient as DurangoLiveQueuesClient,
  type AndromedusWorkflowsClient as DurangoLiveWorkflowsClient,
  type AndromedusFunctionsClient as DurangoLiveFunctionsClient,
  type AndromedusSchemaClient as DurangoLiveSchemaClient,
  type AndromedusManifestClient as DurangoLiveManifestClient,
  type AndromedusDbClient as DurangoLiveDbClient,
  type AndromedusCdcClient as DurangoLiveCdcClient,
  type AndromedusReactivityClient as DurangoLiveReactivityClient,
  type AndromedusStorageClient as DurangoLiveStorageClient,
  type AndromedusSnapshotsClient as DurangoLiveSnapshotsClient,
};

export {
  ROW_DIFF_EVENT,
  ReactivityEngine,
  applyRowDiffToCache,
  applyRowDiffToPaginatedPages,
  flattenPaginatedPages,
  isRowDiffPayload,
  matchesReadDependency,
  type PaginatedPage,
  type QueryReactivitySpec,
  type ReadDependency,
  type ReactivityEngineStats,
  type ReactivityMode,
  type RegisterSubscriptionInput,
  type RowChange,
  type RowDiffOp,
  type RowDiffPayload,
} from "./reactivity.js";

export {
  PostgresOutboxRelay,
  PostgresWalCdcProcessor,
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
  type CdcIngestInput,
  type CdcIngestResult,
  type CdcIngestTarget,
  type PostgresFullSetupSqlOptions,
  type PostgresOutboxRelayOptions,
  type PostgresOutboxSqlOptions,
  type PostgresPublicationSqlOptions,
  type PostgresQueryExecutor,
  type PostgresTriggerSqlOptions,
  type PostgresWalCdcProcessorOptions,
} from "./postgres.js";

export {
  VALIDATOR_SYMBOL,
  isStandardSchema,
  isValidator,
  isValidatorShape,
  v,
  validateArgs,
  validateArgsSync,
  validateReturn,
  validatorToJsonSchema,
  type ArgsValidator,
  type Id,
  type Infer,
  type InferInput,
  type InferShape,
  type JsonPrimitive,
  type JsonValue,
  type OptionalKeys,
  type RequiredKeys,
  type SafeParseResult,
  type Simplify,
  type SqlColumnType,
  type StandardSchemaIssue,
  type StandardSchemaPathSegment,
  type StandardSchemaResult,
  type StandardSchemaV1,
  type ValidationIssue,
  type Validator,
  type ValidatorKind,
  type ValidatorShape,
} from "./values.js";

export {
  SCHEMA_DEF_SYMBOL,
  TABLE_DEF_SYMBOL,
  compilePostgresExtensionsSql,
  compileSchemaSql,
  computeVectorSimilarity,
  defineSchema,
  defineTable,
  diffSchemas,
  isSchemaDefinition,
  isTableDefinition,
  mapSqlColumnType,
  validateColumnName,
  validateSchemaCompatibility,
  validateTableName,
  type ColumnSnapshot,
  type CompileSchemaSqlOptions,
  type DataModelFromSchema,
  type Doc,
  type DocumentFromTable,
  type GenericDataModel,
  type GenericTableInfo,
  type IndexSpec,
  type SchemaChange,
  type SchemaChangeKind,
  type SchemaDefinition,
  type SchemaDiffResult,
  type SchemaSnapshot,
  type SearchIndexSpec,
  type SqlDialect,
  type SystemFields,
  type TableDefinition,
  type TableNamesInDataModel,
  type TableSnapshot,
  type VectorIndexSpec,
} from "./schema.js";

export {
  CRON_REGISTRY_SYMBOL,
  FUNCTION_REF_SYMBOL,
  HTTP_ROUTER_SYMBOL,
  REGISTERED_FN_SYMBOL,
  action,
  anyApi,
  compute,
  createFilterBuilder,
  createFunctionBuilders,
  createIndexRangeBuilder,
  createSearchQueryBuilder,
  cronJobs,
  defineQueue,
  defineWorkflow,
  getFunctionPath,
  httpAction,
  httpRouter,
  internalAction,
  internalCompute,
  internalMutation,
  internalQuery,
  isCronRegistry,
  isFunctionReference,
  isHttpRouter,
  isRegisteredArtifact,
  isRegisteredFunction,
  isRegisteredHttpAction,
  isRegisteredQueue,
  isRegisteredWorkflow,
  makeFunctionReference,
  mutation,
  query,
  type ActionCtx,
  type AnyApi,
  type ApiFromModules,
  type BaseFunctionCtx,
  type ComputeCtx,
  type ComputeReference,
  type CronIntervalInput,
  type CronJobSpec,
  type CronRegistry,
  type CronScheduleSpec,
  type DatabaseReader,
  type DatabaseWriter,
  type FilterApi,
  type FilterBuilder,
  type FilterExpression,
  type FilterValueExpr,
  type FunctionArgs,
  type FunctionAuthCtx,
  type FunctionBuilder,
  type FunctionBuilders,
  type FunctionKind,
  type FunctionLiveCtx,
  type FunctionQueuesCtx,
  type FunctionReference,
  type FunctionReturnType,
  type FunctionSchedulerCtx,
  type FunctionStateCtx,
  type FunctionStorageActionCtx,
  type FunctionStorageReader,
  type FunctionStorageWriter,
  type FunctionVisibility,
  type FunctionWorkflowsCtx,
  type HttpActionCtx,
  type HttpActionHandler,
  type HttpMethod,
  type HttpRouteInput,
  type HttpRouteMatch,
  type HttpRouter,
  type IndexRangeBuilder,
  type IndexRangeOp,
  type MutationCtx,
  type NormalizedHttpRoute,
  type PaginateOptions,
  type PaginateResult,
  type QueryCtx,
  type QueueDefinitionConfig,
  type QueueMessage,
  type RegisteredFunction,
  type RegisteredFunctionToReference,
  type RegisteredHttpAction,
  type RegisteredQueue,
  type RegisteredWorkflow,
  type SearchQueryBuilder,
  type SearchQueryClause,
  type TableQueryBuilder,
  type WorkflowDefinitionConfig,
  type WorkflowRunCtx,
  type WorkflowStepCtx,
  type WorkflowStepRetryOptions,
} from "./functions.js";

export {
  AndromedusError,
  DurangoLiveError,
  LEGACY_WEBHOOK_SIGNATURE_HEADER,
  LEGACY_WEBHOOK_TIMESTAMP_HEADER,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
  errorCodeToStatus,
} from "./types.js";
export type {
  AppendLogOptions,
  BackoffStrategy,
  DeadLetterMessage,
  InvalidateResult,
  JobStatus,
  LiveErrorCode,
  LivePresencePeer,
  LiveRoutingOptions,
  LiveStateEntry,
  LiveTier,
  LiveUser,
  MultipartPartResult,
  MultipartUploadInit,
  ProjectHubStats,
  PublishBatchItem,
  PublishBatchOptions,
  PublishBatchResult,
  PublishInput,
  PublishOptions,
  PublishResult,
  QueueBatchItem,
  QueueSendBatchOptions,
  QueueSendOptions,
  QueueStats,
  RateLimitResult,
  ScheduleListFilter,
  ScheduleOptions,
  ScheduledJob,
  SchemaCompatibilityIssue,
  SchemaCompatibilityLevel,
  SchemaCompatibilityReport,
  SchemaHistoryEntry,
  SnapshotMetadata,
  SnapshotRestoreResult,
  StateDeleteOptions,
  StateLogEntry,
  StateWriteOptions,
  StorageAccess,
  StorageFileMetadata,
  StorageUploadUrlResult,
  StorageUrlResult,
  VectorMetric,
  VectorSearchHit,
  VectorSearchOptions,
  WorkflowCallbackPayload,
  WorkflowCreateOptions,
  WorkflowExternalDispatchResult,
  WorkflowExternalStepOptions,
  WorkflowInstanceDetail,
  WorkflowInstanceStatus,
  WorkflowStatus,
  WorkflowStepKind,
  WorkflowStepStatus,
  WorkflowStepTrace,
} from "./types.js";
