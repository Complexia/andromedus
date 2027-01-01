export type LiveProjectStatus = "active" | "suspended";
export type LiveTier = "free" | "payg" | "pro" | "scale";
export type LiveAuthMode = "jwks" | "hs256" | "mixed" | "open";
export type LiveApiKeyRole = "publishable" | "server" | "admin" | "deploy";
export type LiveShardStrategy = "auto" | "manual";

export interface LiveProjectLimits {
  maxConnectionsPerProject: number;
  monthlyEvents: number;
  maxPayloadBytes: number;
  maxTopicsPerSocket: number;
  maxRingEventsPerTopic: number;
  maxPendingJobs: number;
  maxShards: number;
  maxStorageBytes: number;
}

export const managedProviders = ["guest", "email", "durango", "google", "github", "apple", "microsoft", "magic", "password", "passkey", "sso"] as const;
export type ManagedProvider = typeof managedProviders[number];
export function isManagedProvider(value: unknown): value is ManagedProvider {
  return typeof value === "string" && managedProviders.some(method => method === value);
}

export interface LiveProjectJwks {
  keys: JsonWebKey[];
}

export interface LiveProjectAuthConfig {
  managed?: { guest: boolean; email: boolean; google: boolean } & Partial<Record<ManagedProvider, boolean>>;
  mode: LiveAuthMode;
  jwksUrl?: string | null;
  jwks?: LiveProjectJwks | null;
  issuer?: string | null;
  audience?: string | null;
  allowAnonymous: boolean;
  /**
   * Optional list of topic prefixes (e.g. `["org:", "thread:", "private:"]`) that require
   * explicit JWT claim authorization (`claims.topics` exact match or `claims.topicPrefixes` prefix match).
   * `user:<id>` and `user:<id>:*` remain automatically authorized for that signed-in user.
   */
  scopedTopicPrefixes?: string[];
}

export const LIVE_LOCATION_HINTS = ["wnam", "enam", "sam", "weur", "eeur", "apac", "apac-ne", "apac-se", "oc", "afr", "me"] as const;
export type LiveLocationHint = (typeof LIVE_LOCATION_HINTS)[number];

export interface QueryEdgeCacheConfig {
  ttlSec: number;
  swrSec?: number;
}

export interface LiveProjectShardConfig {
  strategy: LiveShardStrategy;
  shardCount: number;
  locationHint?: LiveLocationHint;
}

export interface LiveProjectApiKey {
  id: string;
  role: LiveApiKeyRole;
  keyHash: string;
}

export interface LiveProjectConfig {
  account?: import("./account-usage").UsageAccount;
  hostedLabel?: string | null;
  id: string;
  slug: string;
  status: LiveProjectStatus;
  tier: LiveTier;
  limits: LiveProjectLimits;
  allowedOrigins: string[];
  authConfig: LiveProjectAuthConfig;
  signingSecret: string;
  managedSigningSecret?: string;
  shardConfig: LiveProjectShardConfig;
  apiKeys: LiveProjectApiKey[];
  deployKeys?: (LiveProjectApiKey & { role: "deploy"; expiresAt: string })[];
  webhookUrl?: string | null;
  /** Control must retire hub authority before changing this preview. */
  localPreview?: boolean;
  configVersion?: number;
  protectedApp?: boolean;
  isAnonymous?: boolean;
  expiresAt?: string | null;
  /** When true (static trusted project config only), disables metering, quotas, and rate limits. */
  unmetered?: boolean;
}

export interface LiveUser {
  id: string;
  /** Present on Andromedus Auth identities, including persistent guests. */
  isAnonymous?: boolean;
  provider?: ManagedProvider;
  email?: string | null;
  name?: string | null;
  image?: string | null;
  claims?: Record<string, unknown>;
}

export interface LiveHubRuntimeContext {
  locationHint?: LiveLocationHint;
  account?: import("./account-usage").UsageAccount;
  tier?: LiveTier;
  projectId: string;
  projectSlug: string;
  hub: string;
  limits: LiveProjectLimits;
  authConfig: LiveProjectAuthConfig;
  signingSecret: string;
  managedSigningSecret?: string;
  webhookUrl?: string | null;
  status?: LiveProjectStatus;
  configVersion?: number;
  protectedApp?: boolean;
  isAnonymous?: boolean;
  expiresAt?: string | null;
  unmetered?: boolean;
}

export interface LiveEnv {
  LIVE_STREAM_SAMPLE_EVERY?: string;
  LIVE_STREAM_SAMPLE_PROJECT_ID?: string;
  LIVE_STREAM_SAMPLE_HUB?: string;
  LIVE_STREAM_SAMPLE_UNTIL?: string;
  LIVE_USAGE?: DurableObjectNamespace;
  ANDROMEDUS_FREE_DAILY_CENTS?: string;
  ANDROMEDUS_IDLE_PAUSE?: string;
  LIVE_DISABLE_ANONYMOUS_PREVIEWS?: string;
  LIVE_DISABLE_HOSTED_FUNCTIONS?: string;
  FUNCTION_LOADER?: WorkerLoader;
  LIVE_PROVIDER?: Fetcher;
  LIVE_GRANTS?: string;
  LIVE_PROVIDER_ACCOUNTS?: string;
  LIVE_HUB: DurableObjectNamespace;
  LIVE_SCOPED_HUB?: DurableObjectNamespace;
  LIVE_HOSTING?: DurableObjectNamespace;
  LIVE_DOCS?: DurableObjectNamespace;
  STORAGE_BUCKET?: R2Bucket;
  DURANGO_CONTROL_PLANE_URL?: string;
  DURANGO_LIVE_CONTROL_SECRET?: string;
  DURANGO_CONTROL_PLANE_SECRET?: string;
  DURANGO_LIVE_STATIC_PROJECTS_JSON?: string;
  LIVE_DOMAIN?: string;
  LIVE_CONSOLE_ORIGIN?: string;
  LIVE_CONSOLE_ORIGINS?: string;
}

export type LiveErrorCode =
  | "unavailable"
  | "unauthorized"
  | "forbidden"
  | "invalid"
  | "not_found"
  | "conflict"
  | "payload_too_large"
  | "limit_exceeded"
  | "storage_quota_exceeded"
  | "project_suspended"
  | "project_expired";

export class LiveError extends Error {
  readonly code: LiveErrorCode;
  readonly status: number;
  readonly details?: Record<string, unknown>;

  constructor(
    code: LiveErrorCode,
    message: string,
    status = codeToStatus(code),
    details?: Record<string, unknown>,
  ) {
    super(message);
    this.name = "LiveError";
    this.code = code;
    this.status = status;
    if (details !== undefined) {
      this.details = details;
    }
  }
}

export function codeToStatus(code: LiveErrorCode): number {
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
    case "project_expired":
      return 410;
    case "payload_too_large":
      return 413;
    case "limit_exceeded":
    case "storage_quota_exceeded":
      return 429;
    default:
      return 400;
  }
}

export interface LiveEvent<T = unknown> {
  seq: number;
  topic: string;
  kind: "delta" | "invalidate" | "ephemeral";
  event: string;
  payload: T;
  ts: number;
}

export interface PresencePeer<T = Record<string, unknown>> {
  id: string;
  userId?: string;
  name?: string | null;
  image?: string | null;
  data: T;
  updatedAt: number;
}

export type LivePresencePeer<T = Record<string, unknown>> = PresencePeer<T>;

export type QueryDeltaOp =
  | { op: "upsert"; id: string; sortKey?: string | number | null; row: Record<string, unknown> }
  | { op: "delete"; id: string };

export type ServerLiveMessage =
  | {
      type: "hello";
      connId: string;
      project: string;
      hub: string;
      user: LiveUser | null;
      expiresAt: number | null;
      rpc?: boolean;
    }
  | { type: "auth_ok"; user: LiveUser; expiresAt: number | null }
  | { type: "auth_error"; code: string; message: string }
  | { type: "subscribed"; streamVersion?: 1 | 2; topic: string; seq: number; peers: PresencePeer[] }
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
  | { type: "presence"; topic: string; peers: PresencePeer[] }
  | { type: "query_data"; subId: string; value: unknown; version: number }
  | {
      type: "query_delta";
      subId: string;
      version: number;
      ops: QueryDeltaOp[];
      order?: { field: string; dir: "asc" | "desc" };
      limit?: number;
    }
  | { type: "query_error"; subId: string; code: string; message: string; details?: Record<string, unknown> }
  | {
      type: "rpc_res";
      id: string;
      ok: true;
      value: unknown;
      tables?: string[];
      tableSeq?: Record<string, number>;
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
      withMeta?: boolean;
    }
  | { type: "ping" };

export interface LiveStateEntry<T = unknown> {
  key: string;
  value: T;
  version: number;
  expiresAt: number | null;
  updatedAt: number;
}

export interface RateLimitResult {
  allowed: boolean;
  count: number;
  remaining: number;
  resetAt: number;
}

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
  webhookUrl: string | null;
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
}

export type BackoffStrategy = "constant" | "linear" | "exponential";

export interface QueueRetryOptions {
  delaySeconds?: number;
}

export interface QueueMessage<T = unknown> {
  readonly id: string;
  readonly body: T;
  readonly attempts: number;
  readonly timestamp: Date;
  ack(): void;
  retry(opts?: QueueRetryOptions): void;
}

export interface QueueBatch<T = unknown> {
  readonly queue: string;
  readonly messages: ReadonlyArray<QueueMessage<T>>;
  ackAll(): void;
  retryAll(opts?: QueueRetryOptions): void;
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
  webhookUrl: string | null;
  originalCreatedAt: number;
  deadLetteredAt: number;
}

export type DurationUnit =
  | "ms"
  | "millisecond"
  | "milliseconds"
  | "s"
  | "sec"
  | "secs"
  | "second"
  | "seconds"
  | "m"
  | "min"
  | "mins"
  | "minute"
  | "minutes"
  | "h"
  | "hr"
  | "hrs"
  | "hour"
  | "hours"
  | "d"
  | "day"
  | "days"
  | "w"
  | "week"
  | "weeks";

export type DurationString = `${number}${"" | " "}${DurationUnit}`;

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

export interface WorkflowEvent<Params = unknown> {
  readonly instanceId: string;
  readonly workflowName: string;
  readonly payload: Params;
  readonly timestamp: Date;
}

export interface WorkflowStepConfig {
  retries?: {
    limit: number;
    delay?: number | DurationString;
    backoff?: BackoffStrategy;
  };
  timeout?: number | DurationString;
}

export interface WorkflowStep {
  do<T>(stepName: string, fn: () => Promise<T> | T): Promise<T>;
  do<T>(stepName: string, config: WorkflowStepConfig, fn: () => Promise<T> | T): Promise<T>;
  sleep(stepName: string, duration: number | DurationString): Promise<void>;
  sleepUntil(stepName: string, timestamp: Date | number | string): Promise<void>;
  waitForEvent<T = unknown>(
    stepName: string,
    opts: { type: string; timeout?: number | DurationString },
  ): Promise<{ type: string; payload: T; timestamp: Date }>;
}

export type WorkflowHandler<Params = unknown, Output = unknown> = (
  event: WorkflowEvent<Params>,
  step: WorkflowStep,
) => Promise<Output>;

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

export interface HubStats {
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
  monthlyEventsUsed?: number;
  databaseBytes?: number;
  limits: LiveProjectLimits;
}

export const INTERNAL_CONTEXT_HEADER = "x-durango-live-context";
export const INTERNAL_USER_HEADER = "x-durango-live-user";
export const INTERNAL_SUBPROTOCOL_HEADER = "x-durango-live-subprotocol";
export const INTERNAL_SECRET_AUTHED_HEADER = "x-durango-live-secret-authed";
export const INTERNAL_CONSOLE_OBSERVER_HEADER = "x-durango-live-console-observer";
export const INTERNAL_BASE_URL_HEADER = "x-durango-live-base-url";
export const WS_SUBPROTOCOL_V1 = "durango-live.v1";
export const WS_SUBPROTOCOL_PK_PREFIX = "durango-live.pk.";
export const WS_SUBPROTOCOL_AUTH_PREFIX = "durango-live.auth.";
