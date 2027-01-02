// Full zero-account local Andromedus HTTP + WebSocket dev server (`andromedus dev`).
// Implements the exact `api.andromedus.dev` wire protocol using zero runtime dependencies.

import { STREAM_FRAME, STREAM_PREFIX, STREAM_ROOM, streamAllowed, validStreamKey } from "./stream.js";
import { StreamRelay } from "./stream-relay.js";
import { createHash, createHmac, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { existsSync, lstatSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage, type Server as HttpServer, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { basename, dirname, isAbsolute, join, posix, resolve, sep } from "node:path";
import type { Duplex } from "node:stream";
import { pathToFileURL } from "node:url";
import { resolveFunctionsDir, runCodegen } from "./codegen.js";
import { createDevDocs, type DocAdmission } from "./dev-docs.js";
import { parseUploadMetadata, storageDownloadHeaders } from "./storage-http.js";
import { createDevCompute } from "./dev-compute.js";
import { DOC_CLOSE, DOC_MAX_MESSAGE_BYTES, DOC_USER_SPACE, parseDocId } from "./doc-engine.js";
import {
  createBackendRuntime,
  normalizeFunctionError,
  queryPrincipal,
  ingestCdcChanges,
  stageAndLoadFunctions,
  validateRowChanges,
  type BackendLiveBridge,
  type BackendLogsFilter,
  type BackendReloadInfo,
  type BackendRuntime,
  type InMemoryBackendRegistration,
  type StageAndLoadResult,
} from "./dev-functions.js";
import {
  isCronRegistry,
  isHttpRouter,
  type CronRegistry,
  type HttpRouter,
} from "./functions.js";
import {
  ReactivityEngine,
  ROW_DIFF_EVENT,
  SUBSCRIPTION_TOPIC_PREFIX,
  TABLE_TOPIC_PREFIX,
  canonicalizeArgsKey,
  type QueryOrder,
  type ReadDependency,
  type ReactivityMode,
  type RegisterSubscriptionInput,
  type RowChange,
} from "./reactivity.js";
import {
  createDevStorage,
  resolveJsonFallbackPath,
  type AppQueryPlan,
  type DevStorage,
  type DevStorageBackend,
  type StoredJobRow,
  type StoredQueueMessageRow,
  type StoredWorkflowRow,
} from "./dev-storage.js";
import {
  parseWebSocketProtocols,
  rejectWebSocketUpgrade,
  upgradeWebSocket,
} from "./dev-ws.js";
import { isSchemaDefinition, type SchemaDefinition, type SchemaSnapshot } from "./schema.js";
import { signWebhookPayload, type FetchLike } from "./server.js";
import {
  DurangoLiveError,
  LEGACY_WEBHOOK_SIGNATURE_HEADER,
  LEGACY_WEBHOOK_TIMESTAMP_HEADER,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  type ClientLiveMessage,
  type DeadLetterMessage,
  type InvalidateResult,
  type JobStatus,
  type LivePresencePeer,
  type LiveProjectLimits,
  type LiveStateEntry,
  type LiveUser,
  type ProjectHubStats,
  type PublishResult,
  type QueueStats,
  type RateLimitResult,
  type ScheduledJob,
  type ServerLiveMessage,
  type StateLogEntry,
  type StorageAccess,
  type StorageFileMetadata,
  type StorageUploadUrlResult,
  type VectorMetric,
  type WorkflowExternalDispatchResult,
  type WorkflowExternalStepOptions,
  type WorkflowInstanceDetail,
  type WorkflowInstanceStatus,
  type WorkflowStepTrace,
} from "./types.js";

const DEFAULT_HUB = "global";
const DEFAULT_HOST = "127.0.0.1";
const DEFAULT_PORT = 8787;
const MAX_PORT_FALLBACK_ATTEMPTS = 25;
const MIN_EVERY_INTERVAL_MS = 5_000;
const MAX_BACKOFF_MS = 60 * 60_000;
const MAX_QUEUE_BATCH_SIZE = 100;
const MAX_QUEUE_RETRIES = 50;
const MAX_QUEUE_RETRY_DELAY_SECONDS = 43_200;
const DEFAULT_QUEUE_MAX_RETRIES = 3;
const DEFAULT_QUEUE_RETRY_DELAY_SECONDS = 5;
const DEFAULT_QUEUE_VISIBILITY_TIMEOUT_MS = 30_000;
const RETAINED_FINISHED_JOBS = 200;
const STALE_RUNNING_MS = 2 * 60_000;
const DEFAULT_MAX_STORAGE_BYTES = 1024 * 1024 * 1024; // 1 GiB

const IDENT_RE = /^[A-Za-z0-9_][A-Za-z0-9:_./-]{0,127}$/;
const HUB_RE = /^[A-Za-z0-9][A-Za-z0-9:_.-]{0,95}$/;
const QUEUE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9:_.-]{0,79}$/;
const WORKFLOW_ID_RE = /^[A-Za-z0-9][A-Za-z0-9:_.-]{0,89}$/;
const SLUG_RE = /^[a-z0-9][a-z0-9-]{0,62}$/;
const SHARD_HUB_RE = /^shard-(\d+)$/;

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

// ---------------------------------------------------------------------------
// Public interfaces
// ---------------------------------------------------------------------------

export interface LocalDevCredentials {
  project: string;
  projectId: string;
  publishableKey: string;
  secretKey: string;
  signingSecret: string;
  createdAt: string;
}

export interface LocalDevServerOptions {
  cwd?: string;
  host?: string;
  /** Port to listen on (default 8787). Pass `0` for an ephemeral port. */
  port?: number;
  /** Fail instead of auto-incrementing when `port` is already in use. */
  strictPort?: boolean;
  /** Explicit project slug override. */
  project?: string;
  /** SQLite DB file path (default `<cwd>/.andromedus/dev.db`) or `":memory:"`. */
  dbPath?: string;
  /** Storage engine override (`"auto"`, `"sqlite"`, or `"json"`). */
  storageBackend?: "auto" | "sqlite" | "json";
  /** Delete existing local DB / JSON state before starting. */
  reset?: boolean;
  /** Whether to persist `.andromedus/local.json` (defaults to true unless `dbPath === ":memory:"`). */
  persistCredentials?: boolean;
  /** Explicit credentials override (mainly for deterministic tests). */
  credentials?: Partial<LocalDevCredentials>;
  /** Ring buffer size per topic (default 250). */
  maxRingEventsPerTopic?: number;
  /** Max JSON payload size in bytes (default 256 KiB, 64 KiB for WebSocket frames). */
  maxPayloadBytes?: number;
  /** Max topic subscriptions per WebSocket (default 256). */
  maxTopicsPerSocket?: number;
  /** Max shards for `shardKey` hashing (default 16). */
  maxShards?: number;
  /** Max total file storage quota in bytes (default 1 GiB). */
  maxStorageBytes?: number;
  /** Background tick interval in ms for due jobs & webhook queues (default 250; `0` disables). */
  tickIntervalMs?: number;
  /** Custom `fetch` implementation for outgoing signed webhooks. */
  fetch?: FetchLike;
  /** Path to backend functions directory, or `false` to disable auto-detection. */
  functionsDir?: string | false;
  /** Watch backend functions directory and hot-reload on changes (default `false`). */
  watchFunctions?: boolean;
  /** Callback invoked when watched functions reload. */
  onFunctionsReload?: (info: BackendReloadInfo) => void;
  /** Environment variables exposed on `ctx.env` inside backend functions. */
  functionEnv?: Record<string, string | undefined>;
  /** Optional module specifier overrides when staging backend functions. */
  moduleAliases?: Record<string, string>;
  /** Optional explicit CORS / WebSocket allowed origins in addition to loopback origins. */
  allowedOrigins?: string[];
}

export type DevStartupCacheStatus = "memory" | "disk" | "miss";

export interface LocalDevServer {
  readonly url: string;
  readonly wsUrl: string;
  readonly host: string;
  readonly port: number;
  readonly project: string;
  readonly credentials: LocalDevCredentials;
  readonly dbPath: string;
  readonly storageBackend: DevStorageBackend;
  readonly server: HttpServer | null;
  /** Loaded Phase 2 local backend function runtime, or `null` if no functions directory was detected. */
  readonly backend: BackendRuntime | null;
  /** Startup function-loading cache status (`"memory"`, `"disk"`, or `"miss"`) when functions were loaded. */
  readonly startupCacheStatus?: DevStartupCacheStatus;
  /** Execute any due scheduled jobs and webhook-backed queue messages immediately. */
  runDueWork(atMs?: number): Promise<{ jobsRan: number; queuesRan: number }>;
  /** Gracefully close all WebSockets, background timers, HTTP server, and local storage. */
  close(): Promise<void>;
}

export type DetectedFramework = "next" | "vite" | "expo";

export interface WriteAndromedusEnvFileOptions {
  cwd: string;
  /** Relative or absolute path to env file (default `".env.local"`). */
  envFile?: string;
  url: string;
  project: string;
  publishableKey: string;
  secretKey: string;
  signingSecret: string;
  mode?: "local" | "cloud";
  /** Only refresh a matching, CLI-generated local block. */
  protectExisting?: boolean;
  claimUrl?: string;
}

export interface WriteAndromedusEnvFileResult {
  path: string;
  frameworks: DetectedFramework[];
  keys: string[];
}

// ---------------------------------------------------------------------------
// Helpers: validation, sharding, cron, JWT, credentials, .env.local writer
// ---------------------------------------------------------------------------

export function sanitizeProjectSlug(raw: string): string {
  const cleaned = raw
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 63);
  return cleaned && SLUG_RE.test(cleaned) ? cleaned : "local-app";
}

export function ensureAndromedusGitignore(cwd: string): string {
  const dir = resolve(cwd, ".andromedus");
  mkdirSync(dir, { recursive: true });
  const gitignorePath = join(dir, ".gitignore");
  if (!existsSync(gitignorePath)) {
    writeFileSync(gitignorePath, "*\n", "utf8");
  }
  return gitignorePath;
}

function readConfigProjectSlug(cwd: string): string | null {
  const cfgPath = resolve(cwd, "andromedus.json");
  if (!existsSync(cfgPath)) return null;
  try {
    const parsed = JSON.parse(readFileSync(cfgPath, "utf8")) as { project?: unknown };
    if (typeof parsed?.project === "string" && parsed.project.trim()) {
      return sanitizeProjectSlug(parsed.project);
    }
  } catch {
    // Ignore malformed config
  }
  return null;
}

export function loadOrCreateLocalCredentials(
  cwd: string,
  options?: {
    project?: string;
    persist?: boolean;
    overrides?: Partial<LocalDevCredentials>;
  },
): LocalDevCredentials {
  const persist = options?.persist ?? true;
  const credPath = resolve(cwd, ".andromedus", "local.json");
  let existing: Partial<LocalDevCredentials> | null = null;

  if (persist && existsSync(credPath)) {
    try {
      const parsed = JSON.parse(readFileSync(credPath, "utf8")) as Partial<LocalDevCredentials>;
      if (parsed && typeof parsed === "object") {
        existing = parsed;
      }
    } catch {
      existing = null;
    }
  }

  const project = sanitizeProjectSlug(
    options?.overrides?.project ??
      options?.project ??
      readConfigProjectSlug(cwd) ??
      existing?.project ??
      basename(resolve(cwd)) ??
      "local-app",
  );

  const credentials: LocalDevCredentials = {
    project,
    projectId: options?.overrides?.projectId ?? existing?.projectId ?? `local_${project}`,
    publishableKey:
      options?.overrides?.publishableKey ??
      existing?.publishableKey ??
      `and_pub_local_${randomBytes(16).toString("hex")}`,
    secretKey:
      options?.overrides?.secretKey ??
      existing?.secretKey ??
      `and_sec_local_${randomBytes(24).toString("hex")}`,
    signingSecret:
      options?.overrides?.signingSecret ??
      existing?.signingSecret ??
      `and_jwt_local_${randomBytes(24).toString("hex")}`,
    createdAt: options?.overrides?.createdAt ?? existing?.createdAt ?? new Date().toISOString(),
  };

  if (persist) {
    ensureAndromedusGitignore(cwd);
    writeFileSync(credPath, `${JSON.stringify(credentials, null, 2)}\n`, "utf8");
  }

  return credentials;
}

export function detectProjectFrameworks(cwd: string): DetectedFramework[] {
  const pkgPath = resolve(cwd, "package.json");
  if (!existsSync(pkgPath)) return [];
  try {
    const pkg = JSON.parse(readFileSync(pkgPath, "utf8")) as {
      dependencies?: Record<string, unknown>;
      devDependencies?: Record<string, unknown>;
      peerDependencies?: Record<string, unknown>;
    };
    const deps = {
      ...(pkg.dependencies ?? {}),
      ...(pkg.devDependencies ?? {}),
      ...(pkg.peerDependencies ?? {}),
    };
    const detected: DetectedFramework[] = [];
    if ("next" in deps) detected.push("next");
    if ("vite" in deps) detected.push("vite");
    if ("expo" in deps) detected.push("expo");
    return detected;
  } catch {
    return [];
  }
}

const ENV_BLOCK_START = "# andromedus:start";
const ENV_BLOCK_END = "# andromedus:end";

export function writeAndromedusEnvFile(options: WriteAndromedusEnvFileOptions): WriteAndromedusEnvFileResult {
  const envRel = options.envFile ?? ".env.local";
  const targetPath = isAbsolute(envRel) ? envRel : resolve(options.cwd, envRel);
  const frameworks = detectProjectFrameworks(options.cwd);

  const entries: Array<[string, string]> = [
    ["ANDROMEDUS_URL", options.url],
    ["ANDROMEDUS_PROJECT", options.project],
    ["ANDROMEDUS_PUBLISHABLE_KEY", options.publishableKey],
    ["ANDROMEDUS_SECRET_KEY", options.secretKey],
    ["ANDROMEDUS_JWT_SECRET", options.signingSecret],
  ];

  if (frameworks.includes("next")) {
    entries.push(
      ["NEXT_PUBLIC_ANDROMEDUS_URL", options.url],
      ["NEXT_PUBLIC_ANDROMEDUS_PROJECT", options.project],
      ["NEXT_PUBLIC_ANDROMEDUS_PUBLISHABLE_KEY", options.publishableKey],
    );
  }
  if (frameworks.includes("vite")) {
    entries.push(
      ["VITE_ANDROMEDUS_URL", options.url],
      ["VITE_ANDROMEDUS_PROJECT", options.project],
      ["VITE_ANDROMEDUS_PUBLISHABLE_KEY", options.publishableKey],
    );
  }
  if (frameworks.includes("expo")) {
    entries.push(
      ["EXPO_PUBLIC_ANDROMEDUS_URL", options.url],
      ["EXPO_PUBLIC_ANDROMEDUS_PROJECT", options.project],
      ["EXPO_PUBLIC_ANDROMEDUS_PUBLISHABLE_KEY", options.publishableKey],
    );
  }

  const managedKeys = new Set(entries.map(([k]) => k));
  const blockLines = [ENV_BLOCK_START];
  if (options.mode === "cloud" && options.claimUrl) {
    blockLines.push(`# Temporary Andromedus Cloud sandbox — claim at ${options.claimUrl}`);
  } else if (options.mode === "local") {
    blockLines.push("# Managed by `andromedus dev` (local mode)");
  }
  for (const [k, v] of entries) {
    blockLines.push(`${k}=${v}`);
  }
  blockLines.push(ENV_BLOCK_END);
  const managedBlock = blockLines.join("\n");

  let nextContent: string;
  if (options.protectExisting && lstatSync(targetPath, { throwIfNoEntry: false })?.isSymbolicLink()) {
    throw new Error("Refusing to replace a linked environment file.");
  }
  if (existsSync(targetPath)) {
    const existing = readFileSync(targetPath, "utf8").replace(/\r\n/g, "\n");
    const blockRe = new RegExp(`${ENV_BLOCK_START}[\\s\\S]*?${ENV_BLOCK_END}`, "m");
    if (options.protectExisting) {
      // Restarting on another port is safe. A different identity, a hosted
      // block or user-managed keys must never be replaced by starter setup.
      const block = existing.match(blockRe)?.[0];
      const normalized = block?.replace(
        /^(\w*ANDROMEDUS_URL=)http:\/\/127\.0\.0\.1:\d+$/gm,
        (_, key) => key + options.url,
      );
      const outside = existing.replace(blockRe, "");
      if ((block && normalized !== managedBlock) ||
          outside.includes(ENV_BLOCK_START) || outside.includes(ENV_BLOCK_END) ||
          /^\s*(?:export\s+)?(?:VITE_|NEXT_PUBLIC_|EXPO_PUBLIC_)?ANDROMEDUS_(?:URL|PROJECT|PUBLISHABLE_KEY|SECRET_KEY|JWT_SECRET)\s*=/m.test(outside)) {
        throw new Error("Preserving existing Andromedus settings in .env.local. Use a separate local checkout.");
      }
    }
    if (blockRe.test(existing)) {
      nextContent = existing.replace(blockRe, managedBlock);
    } else {
      // Remove any standalone duplicate assignments for our managed keys while preserving unrelated vars
      const keptLines = existing.split("\n").filter((line) => {
        const match = /^\s*(?:export\s+)?([A-Z0-9_]+)\s*=/.exec(line);
        if (!match) return true;
        return !managedKeys.has(match[1]!);
      });
      const trimmedExisting = keptLines.join("\n").trimEnd();
      nextContent = trimmedExisting ? `${trimmedExisting}\n\n${managedBlock}` : managedBlock;
    }
  } else {
    nextContent = managedBlock;
  }

  if (!nextContent.endsWith("\n")) {
    nextContent += "\n";
  }

  mkdirSync(resolve(targetPath, ".."), { recursive: true });
  writeFileSync(targetPath, nextContent, "utf8");

  return {
    path: targetPath,
    frameworks,
    keys: entries.map(([k]) => k),
  };
}

function constantTimeStringEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, "utf8");
  const bufB = Buffer.from(b, "utf8");
  if (bufA.byteLength !== bufB.byteLength) return false;
  return timingSafeEqual(bufA, bufB);
}

function fnv1a32(input: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}

function validateHub(hub?: string | null): string {
  if (!hub) return DEFAULT_HUB;
  if (typeof hub !== "string" || hub.length > 96 || !HUB_RE.test(hub)) {
    throw new DurangoLiveError("invalid", `Invalid hub name ${JSON.stringify(hub)}.`);
  }
  return hub;
}

function resolveHubName(input: { hub?: string | null; shardKey?: string | null; maxShards: number }): string {
  const maxShards = Math.max(1, Math.floor(input.maxShards));
  if (typeof input.hub === "string" && input.hub.trim().length > 0) {
    const validated = validateHub(input.hub.trim());
    const match = SHARD_HUB_RE.exec(validated);
    if (match) {
      const idx = Number(match[1]);
      if (!Number.isSafeInteger(idx) || idx < 0 || idx >= maxShards) {
        throw new DurangoLiveError(
          "limit_exceeded",
          `Requested shard ${JSON.stringify(validated)} exceeds maxShards (${maxShards}).`,
          { status: 429 },
        );
      }
    }
    return validated;
  }
  const trimmedShardKey = typeof input.shardKey === "string" ? input.shardKey.trim() : "";
  if (trimmedShardKey.length > 0) {
    const idx = fnv1a32(trimmedShardKey) % maxShards;
    return `shard-${idx}`;
  }
  return DEFAULT_HUB;
}

function validateTopic(topic: unknown): string {
  if (typeof topic !== "string" || topic.length === 0 || topic.length > 128 || !IDENT_RE.test(topic)) {
    throw new DurangoLiveError("invalid", `Invalid topic ${JSON.stringify(topic)}.`);
  }
  return topic;
}

function validateStateKey(key: unknown): string {
  if (typeof key !== "string" || key.length === 0 || key.length > 256 || /[\u0000-\u001f\u007f]/.test(key)) {
    throw new DurangoLiveError("invalid", `Invalid state key ${JSON.stringify(key)}.`);
  }
  return key;
}

function validateJobName(name: unknown): string {
  if (typeof name !== "string" || name.length === 0 || name.length > 96 || !IDENT_RE.test(name)) {
    throw new DurangoLiveError("invalid", `Invalid job name ${JSON.stringify(name)}.`);
  }
  return name;
}

function validateQueueName(name: unknown): string {
  if (typeof name !== "string" || name.length === 0 || name.length > 80 || !QUEUE_NAME_RE.test(name)) {
    throw new DurangoLiveError("invalid", `Invalid queue name ${JSON.stringify(name)}.`);
  }
  return name;
}

function validateWorkflowName(name: unknown): string {
  if (typeof name !== "string" || name.length === 0 || name.length > 96 || !IDENT_RE.test(name)) {
    throw new DurangoLiveError("invalid", `Invalid workflow name ${JSON.stringify(name)}.`);
  }
  return name;
}

function validateWorkflowId(id: unknown): string {
  if (typeof id !== "string" || id.length === 0 || id.length > 90 || !WORKFLOW_ID_RE.test(id)) {
    throw new DurangoLiveError("invalid", `Invalid workflow instance id ${JSON.stringify(id)}.`);
  }
  return id;
}

function validateWebhookUrl(url: unknown): string | null {
  if (url === undefined || url === null || url === "") return null;
  if (typeof url !== "string") {
    throw new DurangoLiveError("invalid", "webhookUrl must be a valid http(s) URL.");
  }
  const trimmed = url.trim();
  if (!trimmed) return null;
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new DurangoLiveError("invalid", `Invalid webhookUrl ${JSON.stringify(url)}.`);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new DurangoLiveError("invalid", "webhookUrl must use http:// or https://.");
  }
  return parsed.toString();
}

function serializePayload(value: unknown, label: string, maxPayloadBytes: number): string {
  let text: string;
  try {
    text = JSON.stringify(value === undefined ? null : value);
  } catch {
    throw new DurangoLiveError("invalid", `${label} must be JSON-serializable.`);
  }
  const byteLength = Buffer.byteLength(text, "utf8");
  if (byteLength > maxPayloadBytes) {
    throw new DurangoLiveError(
      "payload_too_large",
      `${label} (${byteLength} bytes) exceeds the ${maxPayloadBytes} byte limit.`,
      { status: 413 },
    );
  }
  return text;
}

function safeParseJson<T>(text: string, fallback: T): T {
  try {
    return JSON.parse(text) as T;
  } catch {
    return fallback;
  }
}

function defaultTopicAllowed(topic: string, user: LiveUser | null): boolean {
  if (!streamAllowed(topic, user?.claims)) return false;
  if (topic.startsWith("user:")) {
    const rest = topic.slice("user:".length);
    const colon = rest.indexOf(":");
    const ownerId = colon === -1 ? rest : rest.slice(0, colon);
    return Boolean(user && ownerId && user.id === ownerId);
  }
  if (topic.startsWith("private:") || topic.startsWith("auth:")) {
    return Boolean(user);
  }
  return true;
}

function parseCronField(field: string, min: number, max: number, normalize?: (v: number) => number): Set<number> {
  const values = new Set<number>();
  for (const part of field.split(",")) {
    const [rangePart, stepPart, extra] = part.split("/");
    if (!rangePart || extra !== undefined) {
      throw new DurangoLiveError("invalid", `Invalid cron field ${JSON.stringify(field)}.`);
    }
    const step = stepPart === undefined ? 1 : Number(stepPart);
    if (!Number.isInteger(step) || step <= 0) {
      throw new DurangoLiveError("invalid", `Invalid cron step in ${JSON.stringify(field)}.`);
    }
    let start: number;
    let end: number;
    if (rangePart === "*") {
      start = min;
      end = max;
    } else if (rangePart.includes("-")) {
      const [a, b, more] = rangePart.split("-");
      if (more !== undefined) {
        throw new DurangoLiveError("invalid", `Invalid cron range in ${JSON.stringify(field)}.`);
      }
      start = Number(a);
      end = Number(b);
      if (!Number.isInteger(start) || !Number.isInteger(end) || start < min || end > max || start > end) {
        throw new DurangoLiveError("invalid", `Cron range out of bounds in ${JSON.stringify(field)}.`);
      }
    } else {
      start = Number(rangePart);
      if (!Number.isInteger(start) || start < min || start > max) {
        throw new DurangoLiveError("invalid", `Cron value out of bounds in ${JSON.stringify(field)}.`);
      }
      end = stepPart === undefined ? start : max;
    }
    for (let v = start; v <= end; v += step) {
      values.add(normalize ? normalize(v) : v);
    }
  }
  if (values.size === 0) {
    throw new DurangoLiveError("invalid", `Empty cron field ${JSON.stringify(field)}.`);
  }
  return values;
}

function nextCronTime(expression: string, afterMs = Date.now()): number {
  const fields = expression.trim().split(/\s+/);
  if (fields.length !== 5) {
    throw new DurangoLiveError(
      "invalid",
      `Cron expression must have 5 fields (minute hour dom month dow): ${JSON.stringify(expression)}.`,
    );
  }
  const [minF, hourF, domF, monF, dowF] = fields as [string, string, string, string, string];
  const minutes = parseCronField(minF, 0, 59);
  const hours = parseCronField(hourF, 0, 23);
  const doms = parseCronField(domF, 1, 31);
  const months = parseCronField(monF, 1, 12);
  const dows = parseCronField(dowF, 0, 7, (v) => (v === 7 ? 0 : v));
  const domWildcard = domF === "*";
  const dowWildcard = dowF === "*";

  const start = new Date(Math.floor(afterMs / 60_000) * 60_000 + 60_000);
  const maxYear = start.getUTCFullYear() + 5;

  let year = start.getUTCFullYear();
  let month = start.getUTCMonth() + 1;
  let day = start.getUTCDate();
  let hour = start.getUTCHours();
  let minute = start.getUTCMinutes();

  while (year <= maxYear) {
    if (!months.has(month)) {
      month += 1;
      if (month > 12) {
        month = 1;
        year += 1;
      }
      day = 1;
      hour = 0;
      minute = 0;
      continue;
    }

    const daysInMonth = new Date(Date.UTC(year, month, 0)).getUTCDate();
    if (day > daysInMonth) {
      day = 1;
      month += 1;
      if (month > 12) {
        month = 1;
        year += 1;
      }
      hour = 0;
      minute = 0;
      continue;
    }

    const dow = new Date(Date.UTC(year, month - 1, day)).getUTCDay();
    const domMatch = doms.has(day);
    const dowMatch = dows.has(dow);
    const dayOk =
      domWildcard && dowWildcard ? true : domWildcard ? dowMatch : dowWildcard ? domMatch : domMatch || dowMatch;

    if (!dayOk) {
      day += 1;
      hour = 0;
      minute = 0;
      continue;
    }

    if (!hours.has(hour)) {
      hour += 1;
      if (hour > 23) {
        hour = 0;
        day += 1;
      }
      minute = 0;
      continue;
    }

    if (!minutes.has(minute)) {
      minute += 1;
      if (minute > 59) {
        minute = 0;
        hour += 1;
        if (hour > 23) {
          hour = 0;
          day += 1;
        }
      }
      continue;
    }

    return Date.UTC(year, month - 1, day, hour, minute, 0, 0);
  }

  throw new DurangoLiveError("invalid", `Could not compute next run time for cron ${JSON.stringify(expression)}.`);
}

function mintLocalClientToken(
  body: Record<string, unknown>,
  signingSecret: string,
  nowMs = Date.now(),
): { token: string; expiresAt: number } {
  const user = body.user as Record<string, unknown> | undefined;
  const id = user && typeof user === "object" ? user.id : undefined;
  if (typeof id !== "string" || !id.trim() || id.length > 256 || id.startsWith("amu_")) {
    throw new DurangoLiveError("invalid", "tokens requires a user.id (not using the reserved amu_ prefix).");
  }
  const list = (value: unknown, field: string, max: number, length = 256): string[] | undefined => {
    if (value === undefined || value === null) return undefined;
    if (!Array.isArray(value) || value.length > max || value.some((v) => typeof v !== "string" || !v || v.length > length)) {
      throw new DurangoLiveError("invalid", `${field} must be a list of at most ${max} non-empty strings.`);
    }
    return [...new Set(value as string[])];
  };
  const topics = list(body.topics, "topics", 200);
  const topicPrefixes = list(body.topicPrefixes, "topicPrefixes", 20);
  const [granted, docsRead] = (["docs", "docsRead"] as const).map(field => list(body[field], field, 50, 400));
  const docPrefixes = list(body.docPrefixes, "docPrefixes", 20);
  try {
    for (const id of [...granted ?? [], ...docsRead ?? []]) parseDocId(id);
    for (const prefix of docPrefixes ?? []) {
      parseDocId(prefix.endsWith("/") ? prefix + "x" : prefix);
      if (prefix.startsWith(DOC_USER_SPACE + "/")) throw new Error("Personal documents can only be granted one by one, with docs.");
    }
  } catch (error) { throw new DurangoLiveError("invalid", (error as Error).message); }
  const ttlRaw = body.expiresInSeconds ?? 900;
  if (typeof ttlRaw !== "number" || !Number.isFinite(ttlRaw) || ttlRaw < 1) {
    throw new DurangoLiveError("invalid", "expiresInSeconds must be a positive number.");
  }
  const iat = Math.floor(nowMs / 1000);
  const exp = iat + Math.min(Math.floor(ttlRaw), 86_400);
  const payload: Record<string, unknown> = { sub: id, iat, exp };
  if (typeof user?.name === "string") payload.name = user.name;
  if (typeof user?.email === "string") payload.email = user.email;
  // Copy only application data. Never merge arbitrary JWT fields.
  const custom = body.claims as Record<string, unknown> | undefined;
  if (custom !== undefined) {
    if (!custom || typeof custom !== "object" || Array.isArray(custom))
      throw new DurangoLiveError("invalid", "claims must be an object.");
    if (custom.room !== undefined) {
      if (typeof custom.room !== "string" || !custom.room.trim() || custom.room.length > 128)
        throw new DurangoLiveError("invalid", "claims.room must be a non-empty string of at most 128 characters.");
      payload.room = custom.room;
    }
    if (custom.app !== undefined) {
      if (!custom.app || typeof custom.app !== "object" || Array.isArray(custom.app) ||
          new TextEncoder().encode(JSON.stringify(custom.app)).byteLength > 1024)
        throw new DurangoLiveError("invalid", "claims.app must be an object of at most 1024 JSON bytes.");
      payload.app = custom.app;
    }
  }
  if (topics) payload.topics = topics;
  if (topicPrefixes) payload.topicPrefixes = topicPrefixes;
  if (granted) payload.docs = granted;
  if (docsRead) payload.docsRead = docsRead;
  if (docPrefixes) payload.docPrefixes = docPrefixes;
  const header = Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url");
  const claims = Buffer.from(JSON.stringify(payload)).toString("base64url");
  const sig = createHmac("sha256", signingSecret).update(`${header}.${claims}`).digest("base64url");
  return { token: `${header}.${claims}.${sig}`, expiresAt: exp * 1000 };
}

function verifyLocalHs256Jwt(
  token: string,
  signingSecret: string,
  nowSec = Math.floor(Date.now() / 1000),
): { user: LiveUser; expiresAt: number | null } {
  const parts = token.trim().split(".");
  if (parts.length !== 3 || !parts[0] || !parts[1] || !parts[2]) {
    throw new DurangoLiveError("unauthorized", "Malformed JWT.");
  }
  const [headerB64, payloadB64, sigB64] = parts as [string, string, string];

  let header: { alg?: unknown };
  let payload: Record<string, unknown>;
  try {
    header = JSON.parse(Buffer.from(headerB64, "base64url").toString("utf8")) as { alg?: unknown };
    const decoded = JSON.parse(Buffer.from(payloadB64, "base64url").toString("utf8"));
    if (!decoded || typeof decoded !== "object" || Array.isArray(decoded)) {
      throw new Error("invalid payload");
    }
    payload = decoded as Record<string, unknown>;
  } catch {
    throw new DurangoLiveError("unauthorized", "Invalid JWT encoding.");
  }

  if (header.alg !== "HS256") {
    throw new DurangoLiveError("unauthorized", `Unsupported JWT algorithm ${JSON.stringify(header.alg)}.`);
  }

  const expectedSig = createHmac("sha256", signingSecret)
    .update(`${headerB64}.${payloadB64}`)
    .digest();
  let providedSig: Buffer;
  try {
    providedSig = Buffer.from(sigB64, "base64url");
  } catch {
    throw new DurangoLiveError("unauthorized", "Invalid JWT signature encoding.");
  }

  if (expectedSig.byteLength !== providedSig.byteLength || !timingSafeEqual(expectedSig, providedSig)) {
    throw new DurangoLiveError("unauthorized", "Invalid JWT signature.");
  }

  let expiresAt: number | null = null;
  if (payload.exp !== undefined) {
    if (typeof payload.exp !== "number" || !Number.isFinite(payload.exp)) {
      throw new DurangoLiveError("unauthorized", "Invalid JWT exp claim.");
    }
    if (nowSec >= payload.exp) {
      throw new DurangoLiveError("unauthorized", "JWT has expired.");
    }
    expiresAt = Math.floor(payload.exp * 1000);
  }

  if (payload.nbf !== undefined) {
    if (typeof payload.nbf !== "number" || !Number.isFinite(payload.nbf)) {
      throw new DurangoLiveError("unauthorized", "Invalid JWT nbf claim.");
    }
    if (nowSec < payload.nbf) {
      throw new DurangoLiveError("unauthorized", "JWT is not yet valid (nbf).");
    }
  }

  if (typeof payload.sub !== "string" || payload.sub.trim().length === 0) {
    throw new DurangoLiveError("unauthorized", "JWT is missing a valid sub claim.");
  }

  const user: LiveUser = {
    id: payload.sub,
    ...(typeof payload.isAnonymous === "boolean" ? { isAnonymous: payload.isAnonymous } : {}),
    email: typeof payload.email === "string" ? payload.email : null,
    name: typeof payload.name === "string" ? payload.name : null,
    image:
      typeof payload.picture === "string"
        ? payload.picture
        : typeof payload.image === "string"
          ? payload.image
          : null,
    ...(Array.isArray(payload.roles)
      ? { roles: payload.roles.filter((r): r is string => typeof r === "string") }
      : {}),
    claims: payload,
  };

  return { user, expiresAt };
}

function extractBearer(header: string | string[] | undefined): string | null {
  const raw = Array.isArray(header) ? header[0] : header;
  if (!raw) return null;
  const match = /^Bearer\s+(.+)$/i.exec(raw.trim());
  return match?.[1]?.trim() || null;
}

function getHeader(req: IncomingMessage, name: string): string | null {
  const val = req.headers[name.toLowerCase()];
  if (Array.isArray(val)) return val[0]?.trim() || null;
  return typeof val === "string" && val.trim() ? val.trim() : null;
}

const ALT_WS_SUBPROTOCOL_PK_PREFIX = "andromedus.pk.";
const ALT_WS_SUBPROTOCOL_AUTH_PREFIX = "andromedus.auth.";

function isAllowedDevOrigin(origin: string, allowedOrigins?: readonly string[]): boolean {
  const trimmed = origin.trim();
  if (!trimmed || trimmed === "null") return false;
  if (allowedOrigins) {
    for (const allowed of allowedOrigins) {
      if (allowed === "*" || allowed.trim() === trimmed) return true;
    }
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return false;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") return false;
  if (parsed.username || parsed.password) return false;
  if (parsed.origin !== trimmed) return false;
  const host = parsed.hostname.toLowerCase();
  return host === "localhost" || host === "127.0.0.1" || host === "[::1]" || host === "::1";
}

function buildCorsHeaders(origin: string | null, allowedOrigins?: readonly string[]): Record<string, string> {
  const headers: Record<string, string> = {
    "access-control-allow-methods": "GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS",
    "access-control-allow-headers":
      "Authorization, Content-Type, X-Andromedus-Key, X-Andromedus-Publishable-Key, X-Andromedus-Callback-Token, X-Durango-Live-Key, X-Durango-Publishable-Key",
    "access-control-max-age": "86400",
    "cache-control": "no-store",
    vary: "Origin",
  };
  if (origin && isAllowedDevOrigin(origin, allowedOrigins)) {
    headers["access-control-allow-origin"] = origin.trim();
  }
  return headers;
}

function safeDecodeURIComponent(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch {
    throw new DurangoLiveError("invalid", "Malformed percent-encoding in URL.", { status: 400 });
  }
}

function parseSafeRequestUrl(rawUrl: string | undefined, fallbackHost: string): URL | null {
  try {
    const parsed = new URL(rawUrl ?? "/", `http://${fallbackHost}`);
    decodeURIComponent(parsed.pathname);
    return parsed;
  } catch {
    return null;
  }
}

function signDevToken(payload: Record<string, unknown>, secret: string): string {
  const payloadB64 = Buffer.from(JSON.stringify(payload), "utf8").toString("base64url");
  const sigB64 = createHmac("sha256", secret).update(payloadB64).digest("base64url");
  return `${payloadB64}.${sigB64}`;
}

function verifyDevToken<T extends Record<string, unknown>>(
  token: string,
  secret: string,
  nowMs = Date.now(),
): T {
  const parts = token.trim().split(".");
  if (parts.length !== 2 || !parts[0] || !parts[1]) {
    throw new DurangoLiveError("unauthorized", "Malformed signed token.", { status: 401 });
  }
  const [payloadB64, sigB64] = parts as [string, string];
  const expectedSig = createHmac("sha256", secret).update(payloadB64).digest();
  let providedSig: Buffer;
  try {
    providedSig = Buffer.from(sigB64, "base64url");
  } catch {
    throw new DurangoLiveError("unauthorized", "Invalid signed token signature encoding.", { status: 401 });
  }
  if (expectedSig.byteLength !== providedSig.byteLength || !timingSafeEqual(expectedSig, providedSig)) {
    throw new DurangoLiveError("unauthorized", "Invalid signed token signature.", { status: 401 });
  }
  let payload: Record<string, unknown>;
  try {
    const parsed = JSON.parse(Buffer.from(payloadB64, "base64url").toString("utf8"));
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error("not object");
    }
    payload = parsed as Record<string, unknown>;
  } catch {
    throw new DurangoLiveError("unauthorized", "Invalid signed token payload.", { status: 401 });
  }
  if (typeof payload.exp === "number" && Number.isFinite(payload.exp) && nowMs >= payload.exp) {
    throw new DurangoLiveError("unauthorized", "Signed token has expired.", { status: 401 });
  }
  return payload as T;
}

function normalizeMediaType(contentType: string): string {
  return contentType.split(";")[0]!.trim().toLowerCase();
}

function validateStepName(stepName: unknown): string {
  if (typeof stepName !== "string" || stepName.trim().length === 0 || stepName.trim().length > 128) {
    throw new DurangoLiveError("invalid", `Invalid workflow step name ${JSON.stringify(stepName)}.`);
  }
  return stepName.trim();
}

async function dataToUint8Array(data: Uint8Array | ArrayBuffer | string | Blob): Promise<Uint8Array> {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (typeof data === "string") return textEncoder.encode(data);
  if (typeof Blob !== "undefined" && data instanceof Blob) {
    return new Uint8Array(await data.arrayBuffer());
  }
  throw new DurangoLiveError("invalid", "Unsupported storage data input.");
}

interface HttpResponseSink {
  send(status: number, headers: Record<string, string>, body?: string | Uint8Array): void;
}

function sendJson(res: HttpResponseSink, status: number, body: unknown, cors: Record<string, string>): void {
  const text = JSON.stringify(body);
  res.send(
    status,
    {
      ...cors,
      "content-type": "application/json",
      "content-length": String(Buffer.byteLength(text, "utf8")),
    },
    text,
  );
}

async function readNodeRequestBytes(req: IncomingMessage, maxBytes: number): Promise<Uint8Array> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : (chunk as Buffer);
    total += buf.byteLength;
    if (total > maxBytes) {
      throw new DurangoLiveError("payload_too_large", `Request body exceeds ${maxBytes} bytes.`, { status: 413 });
    }
    chunks.push(buf);
  }
  return new Uint8Array(Buffer.concat(chunks, total));
}

async function readNodeRequestText(req: IncomingMessage, maxBytes: number): Promise<string> {
  const bytes = await readNodeRequestBytes(req, maxBytes);
  return Buffer.from(bytes).toString("utf8");
}

function parseJsonBodyText(rawText: string, maxBytes: number): Record<string, unknown> {
  if (Buffer.byteLength(rawText, "utf8") > maxBytes) {
    throw new DurangoLiveError("payload_too_large", `Request body exceeds ${maxBytes} bytes.`, { status: 413 });
  }
  const text = rawText.trim();
  if (!text) return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new DurangoLiveError("invalid", "Request body must be valid JSON.");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new DurangoLiveError("invalid", "Request body must be a JSON object.");
  }
  return parsed as Record<string, unknown>;
}

// ---------------------------------------------------------------------------
// Connection state & local server implementation
// ---------------------------------------------------------------------------

interface DevSocketTransport {
  send(data: string | Uint8Array): void;
  close(code?: number, reason?: string): void;
}

interface LocalQuerySub {
  subId: string;
  path: string;
  args: Record<string, unknown>;
  tables: Set<string>;
  version: number;
  lastValueJson: string | null;
  generation: number;
}

interface ConnectedSocket {
  streamKeys?: Map<string, string>;
  ws: DevSocketTransport;
  connId: string;
  hub: string;
  user: LiveUser | null;
  expiresAt: number | null;
  topics: string[];
  presence: Record<string, { data: Record<string, unknown>; updatedAt: number }>;
  querySubs: Map<string, LocalQuerySub>;
  querySubGen: Map<string, number>;
}

function rowToJob(row: StoredJobRow): ScheduledJob {
  return {
    id: row.id,
    name: row.name,
    payload: safeParseJson(row.payload, null),
    runAt: row.runAt,
    status: row.status,
    attempts: row.attempts,
    maxAttempts: row.maxAttempts,
    backoffMs: row.backoffMs,
    intervalMs: row.intervalMs,
    cron: row.cron,
    webhookUrl: row.webhookUrl,
    lastError: row.lastError,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  };
}

function rowToWorkflowStatus(row: StoredWorkflowRow): WorkflowInstanceStatus {
  const status: WorkflowInstanceStatus = {
    id: row.id,
    name: row.name,
    status: row.status,
    error: row.error,
    wakeAt: row.wakeAt,
    waitingEventType: row.waitingEventType,
    waitingStepName: row.waitingStepName,
    waitingTimeoutAt: row.waitingTimeoutAt,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
    completedAt: row.completedAt,
  };
  if (row.output !== null) {
    status.output = safeParseJson(row.output, null);
  }
  return status;
}

function listenWithFallback(
  server: HttpServer,
  host: string,
  startPort: number,
  strictPort: boolean,
): Promise<number> {
  return new Promise((resolvePort, rejectPort) => {
    let attempt = 0;

    const tryBind = (port: number) => {
      const onError = (err: NodeJS.ErrnoException) => {
        server.off("listening", onListening);
        if (err.code === "EADDRINUSE" && !strictPort && startPort !== 0 && attempt < MAX_PORT_FALLBACK_ATTEMPTS) {
          attempt += 1;
          tryBind(startPort + attempt);
          return;
        }
        rejectPort(err);
      };

      const onListening = () => {
        server.off("error", onError);
        const addr = server.address() as AddressInfo | null;
        resolvePort(addr ? addr.port : port);
      };

      server.once("error", onError);
      server.once("listening", onListening);
      server.listen(port, host);
    };

    tryBind(startPort);
  });
}

// ---------------------------------------------------------------------------
// Incremental content-hash startup cache for fast local dev restarts
// ---------------------------------------------------------------------------

const DEV_STARTUP_CACHE_VERSION = 1;
const DEV_STARTUP_CACHE_DIR_NAME = ".dev-cache";
const DEV_STARTUP_CACHE_FILE_NAME = "startup-cache.json";
const DEV_STARTUP_MEMORY_CACHE_MAX = 64;
const DEV_FINGERPRINT_EXTS = [".ts", ".tsx", ".js", ".mjs", ".json"] as const;
const DEV_SOURCE_EXTS = [".ts", ".tsx", ".js", ".mjs"] as const;

interface FunctionsDirFingerprint {
  contentHash: string;
  fileListHash: string;
  aliasesKey: string;
  hasGeneratedFiles: boolean;
}

interface CachedMemoryStartupEntry {
  contentHash: string;
  fileListHash: string;
  registration: InMemoryBackendRegistration;
}

interface PersistedDevStartupCache {
  version: number;
  functionsDir: string;
  aliasesKey: string;
  contentHash: string;
  fileListHash: string;
  schemaStagedRel: string | null;
  httpStagedRel: string | null;
  cronsStagedRel: string | null;
  modules: Array<{ modulePath: string; stagedRel: string }>;
  createdAt: number;
}

const devStartupMemoryCache = new Map<string, CachedMemoryStartupEntry>();
let nextStartupStageRevision = 0;

/**
 * Clear the in-memory local dev function startup cache (optionally scoped to one functions directory).
 */
export function clearDevStartupCache(functionsDir?: string): void {
  if (!functionsDir) {
    devStartupMemoryCache.clear();
    return;
  }
  const resolved = resolve(functionsDir);
  const prefix = `${resolved}\0`;
  for (const key of devStartupMemoryCache.keys()) {
    if (key.startsWith(prefix)) {
      devStartupMemoryCache.delete(key);
    }
  }
}

function setDevStartupMemoryCache(key: string, entry: CachedMemoryStartupEntry): void {
  if (devStartupMemoryCache.has(key)) {
    devStartupMemoryCache.delete(key);
  } else if (devStartupMemoryCache.size >= DEV_STARTUP_MEMORY_CACHE_MAX) {
    const oldest = devStartupMemoryCache.keys().next().value;
    if (oldest !== undefined) devStartupMemoryCache.delete(oldest);
  }
  devStartupMemoryCache.set(key, entry);
}

function stripDevSourceExt(relPosix: string): string {
  for (const ext of DEV_SOURCE_EXTS) {
    if (relPosix.endsWith(ext)) return relPosix.slice(0, -ext.length);
  }
  return relPosix;
}

function computeFunctionsDirFingerprint(
  functionsDir: string,
  cwd: string,
  moduleAliases?: Record<string, string>,
): FunctionsDirFingerprint {
  const root = resolve(functionsDir);
  const aliasesKey = moduleAliases
    ? JSON.stringify(
        Object.keys(moduleAliases)
          .sort()
          .map((k) => [k, moduleAliases[k]]),
      )
    : "";

  const bunVersion = (globalThis as { Bun?: { version?: string } }).Bun?.version;
  const runtimeTag = bunVersion ? `bun:${bunVersion}` : `node:${process.versions.node}`;

  const contentHasher = createHash("sha256");
  const fileListHasher = createHash("sha256");
  contentHasher.update(`v=${DEV_STARTUP_CACHE_VERSION}\0sdk=${import.meta.url}\0rt=${runtimeTag}\0aliases=${aliasesKey}\0`);

  const pkgPath = join(cwd, "package.json");
  if (existsSync(pkgPath)) {
    try {
      const st = statSync(pkgPath);
      contentHasher.update(`pkg=${st.size}:${st.mtimeMs}\0`);
    } catch {
      // Ignore stat errors
    }
  }

  const walk = (absDir: string, relPrefix: string) => {
    const entries = readdirSync(absDir, { withFileTypes: true }).sort((a, b) =>
      a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
    );
    for (const entry of entries) {
      if (entry.name.startsWith(".")) continue;
      if (entry.isDirectory()) {
        if (entry.name === "node_modules" || entry.name === "_generated") continue;
        const nextRel = relPrefix ? posix.join(relPrefix, entry.name) : entry.name;
        walk(join(absDir, entry.name), nextRel);
        continue;
      }
      if (!entry.isFile()) continue;
      if (
        entry.name.endsWith(".d.ts") ||
        entry.name.endsWith(".d.mts") ||
        /\.test\.[^.]+$/i.test(entry.name) ||
        /\.spec\.[^.]+$/i.test(entry.name)
      ) {
        continue;
      }
      if (!DEV_FINGERPRINT_EXTS.some((ext) => entry.name.endsWith(ext))) continue;
      const relPosix = relPrefix ? posix.join(relPrefix, entry.name) : entry.name;
      const absPath = join(absDir, entry.name);
      const st = statSync(absPath);
      const bytes = readFileSync(absPath);
      const fileSha = createHash("sha256").update(bytes).digest("hex");
      contentHasher.update(`${relPosix}\0${st.size}\0${fileSha}\n`);
      fileListHasher.update(`${relPosix}\n`);
    }
  };

  if (existsSync(root)) {
    walk(root, "");
  }

  const genDir = join(root, "_generated");
  const hasGeneratedFiles =
    existsSync(join(genDir, "api.ts")) &&
    existsSync(join(genDir, "dataModel.ts")) &&
    existsSync(join(genDir, "server.ts"));

  return {
    contentHash: contentHasher.digest("hex"),
    fileListHash: fileListHasher.digest("hex"),
    aliasesKey,
    hasGeneratedFiles,
  };
}

function buildInMemoryRegistrationFromLoaded(loaded: StageAndLoadResult): InMemoryBackendRegistration {
  const modules: Record<string, Record<string, unknown>> = {};
  const assignExport = (fnPath: string, value: unknown) => {
    const colonIdx = fnPath.lastIndexOf(":");
    if (colonIdx <= 0) return;
    const modulePath = fnPath.slice(0, colonIdx);
    const exportName = fnPath.slice(colonIdx + 1);
    let mod = modules[modulePath];
    if (!mod) {
      mod = {};
      modules[modulePath] = mod;
    }
    mod[exportName] = value;
  };
  for (const [fnPath, fn] of loaded.functions) {
    assignExport(fnPath, fn);
  }
  for (const q of loaded.queues.values()) {
    assignExport(q.path, q.def);
  }
  for (const w of loaded.workflows.values()) {
    assignExport(w.path, w.def);
  }
  return {
    ...(loaded.schema ? { schema: loaded.schema } : {}),
    ...(loaded.httpRouter ? { http: loaded.httpRouter } : {}),
    ...(loaded.cronRegistry ? { crons: loaded.cronRegistry } : {}),
    modules,
  };
}

function shouldUseDiskStartupCache(cwd: string, resolvedFnDir: string, rawDbPath: string): boolean {
  if (rawDbPath !== ":memory:") return true;
  return resolvedFnDir === cwd || resolvedFnDir.startsWith(cwd + sep);
}

function readPersistedStartupCache(cacheRoot: string): PersistedDevStartupCache | null {
  const metaPath = join(cacheRoot, DEV_STARTUP_CACHE_FILE_NAME);
  if (!existsSync(metaPath)) return null;
  try {
    const parsed = JSON.parse(readFileSync(metaPath, "utf8")) as PersistedDevStartupCache;
    if (
      !parsed ||
      typeof parsed !== "object" ||
      parsed.version !== DEV_STARTUP_CACHE_VERSION ||
      typeof parsed.contentHash !== "string" ||
      typeof parsed.functionsDir !== "string" ||
      !Array.isArray(parsed.modules)
    ) {
      return null;
    }
    return parsed;
  } catch {
    return null;
  }
}

function resolveStagedRelForSource(revDir: string, relPosix: string | null): string | null {
  if (!relPosix) return null;
  const base = stripDevSourceExt(relPosix);
  for (const ext of [".mjs", ".ts", ".js"] as const) {
    const candidate = `${base}${ext}`;
    if (existsSync(join(revDir, ...candidate.split("/")))) {
      return candidate;
    }
  }
  return null;
}

function copyStagedDirToCache(srcRevDir: string, dstStagedDir: string): void {
  const srcUrl = pathToFileURL(srcRevDir).href;
  const dstUrl = pathToFileURL(dstStagedDir).href;
  mkdirSync(dstStagedDir, { recursive: true });

  const copyWalk = (srcDir: string, dstDir: string) => {
    const entries = readdirSync(srcDir, { withFileTypes: true });
    for (const entry of entries) {
      const srcPath = join(srcDir, entry.name);
      const dstPath = join(dstDir, entry.name);
      if (entry.isDirectory()) {
        mkdirSync(dstPath, { recursive: true });
        copyWalk(srcPath, dstPath);
      } else if (entry.isFile()) {
        if (entry.name.endsWith(".mjs") || entry.name.endsWith(".js") || entry.name.endsWith(".ts")) {
          const text = readFileSync(srcPath, "utf8");
          const rewritten = text.includes(srcUrl) ? text.split(srcUrl).join(dstUrl) : text;
          writeFileSync(dstPath, rewritten, "utf8");
        } else {
          writeFileSync(dstPath, readFileSync(srcPath));
        }
      }
    }
  };

  copyWalk(srcRevDir, dstStagedDir);
}

function persistStartupCache(
  cwd: string,
  cacheRoot: string,
  resolvedFnDir: string,
  fingerprint: FunctionsDirFingerprint,
  loaded: StageAndLoadResult,
): void {
  try {
    ensureAndromedusGitignore(cwd);
    const stagedRoot = join(cacheRoot, "staged");
    const stagedDir = join(stagedRoot, fingerprint.contentHash);
    mkdirSync(stagedRoot, { recursive: true });
    const pkgPath = join(cacheRoot, "package.json");
    if (!existsSync(pkgPath)) {
      writeFileSync(pkgPath, '{"type":"module"}\n', "utf8");
    }

    copyStagedDirToCache(loaded.revDir, stagedDir);

    const schemaStagedRel = resolveStagedRelForSource(stagedDir, loaded.discovered.schemaFile);
    const httpStagedRel = resolveStagedRelForSource(stagedDir, loaded.discovered.httpFile);
    const cronsStagedRel = resolveStagedRelForSource(stagedDir, loaded.discovered.cronsFile);
    const modules: Array<{ modulePath: string; stagedRel: string }> = [];
    for (const mod of loaded.discovered.modules) {
      const stagedRel = resolveStagedRelForSource(stagedDir, mod.relPath);
      if (!stagedRel) return;
      modules.push({ modulePath: mod.modulePath, stagedRel });
    }

    const meta: PersistedDevStartupCache = {
      version: DEV_STARTUP_CACHE_VERSION,
      functionsDir: resolvedFnDir,
      aliasesKey: fingerprint.aliasesKey,
      contentHash: fingerprint.contentHash,
      fileListHash: fingerprint.fileListHash,
      schemaStagedRel,
      httpStagedRel,
      cronsStagedRel,
      modules,
      createdAt: Date.now(),
    };
    writeFileSync(join(cacheRoot, DEV_STARTUP_CACHE_FILE_NAME), `${JSON.stringify(meta, null, 2)}\n`, "utf8");

    // Prune older staged hash directories so `.dev-cache/staged` stays bounded
    for (const entry of readdirSync(stagedRoot, { withFileTypes: true })) {
      if (entry.isDirectory() && entry.name !== fingerprint.contentHash) {
        try {
          rmSync(join(stagedRoot, entry.name), { recursive: true, force: true });
        } catch {
          // Ignore cleanup errors
        }
      }
    }
  } catch {
    // Disk cache persistence is best-effort
  }
}

async function tryLoadFromDiskStartupCache(
  cacheRoot: string,
  resolvedFnDir: string,
  fingerprint: FunctionsDirFingerprint,
): Promise<InMemoryBackendRegistration | null> {
  if (!fingerprint.hasGeneratedFiles) return null;
  const meta = readPersistedStartupCache(cacheRoot);
  if (
    !meta ||
    meta.functionsDir !== resolvedFnDir ||
    meta.aliasesKey !== fingerprint.aliasesKey ||
    meta.contentHash !== fingerprint.contentHash
  ) {
    return null;
  }

  const stagedDir = join(cacheRoot, "staged", meta.contentHash);
  if (!existsSync(stagedDir)) return null;

  const absFor = (rel: string): string => join(stagedDir, ...rel.split("/"));
  if (meta.schemaStagedRel && !existsSync(absFor(meta.schemaStagedRel))) return null;
  if (meta.httpStagedRel && !existsSync(absFor(meta.httpStagedRel))) return null;
  if (meta.cronsStagedRel && !existsSync(absFor(meta.cronsStagedRel))) return null;
  for (const mod of meta.modules) {
    if (!existsSync(absFor(mod.stagedRel))) return null;
  }

  try {
    const importStaged = async (rel: string): Promise<Record<string, unknown>> =>
      (await import(pathToFileURL(absFor(rel)).href)) as Record<string, unknown>;

    const [schemaMod, httpMod, cronsMod, loadedMods] = await Promise.all([
      meta.schemaStagedRel ? importStaged(meta.schemaStagedRel) : Promise.resolve(null),
      meta.httpStagedRel ? importStaged(meta.httpStagedRel) : Promise.resolve(null),
      meta.cronsStagedRel ? importStaged(meta.cronsStagedRel) : Promise.resolve(null),
      Promise.all(
        meta.modules.map(async (m) => ({
          modulePath: m.modulePath,
          mod: await importStaged(m.stagedRel),
        })),
      ),
    ]);

    let schema: SchemaDefinition<any> | undefined;
    if (schemaMod) {
      if (!isSchemaDefinition(schemaMod.default)) return null;
      schema = schemaMod.default;
    }

    let http: HttpRouter | undefined;
    if (httpMod) {
      if (!isHttpRouter(httpMod.default)) return null;
      http = httpMod.default;
    }

    let crons: CronRegistry | undefined;
    if (cronsMod) {
      if (!isCronRegistry(cronsMod.default)) return null;
      crons = cronsMod.default;
    }

    const modules: Record<string, Record<string, unknown>> = {};
    for (const item of loadedMods) {
      modules[item.modulePath] = item.mod;
    }

    return {
      ...(schema ? { schema } : {}),
      ...(http ? { http } : {}),
      ...(crons ? { crons } : {}),
      modules,
    };
  } catch {
    return null;
  }
}

export async function startLocalDevServer(options: LocalDevServerOptions = {}): Promise<LocalDevServer> {
  const cwd = options.cwd ? resolve(options.cwd) : process.cwd();
  const host = options.host ?? DEFAULT_HOST;
  const requestedPort = options.port ?? DEFAULT_PORT;
  const strictPort = options.strictPort ?? false;
  const rawDbPath = options.dbPath ?? resolve(cwd, ".andromedus", "dev.db");
  const persistCredentials = options.persistCredentials ?? rawDbPath !== ":memory:";
  const fetchImpl: FetchLike = options.fetch ?? globalThis.fetch.bind(globalThis);

  if (options.reset && rawDbPath !== ":memory:") {
    for (const candidate of [
      rawDbPath,
      `${rawDbPath}-wal`,
      `${rawDbPath}-shm`,
      resolveJsonFallbackPath(rawDbPath),
    ]) {
      try {
        rmSync(candidate, { force: true });
      } catch {
        // Ignore missing files
      }
    }
    try {
      rmSync(join(dirname(rawDbPath), "blobs"), { recursive: true, force: true });
    } catch {
      // Ignore missing blobs dir
    }
    try {
      rmSync(join(cwd, ".andromedus", DEV_STARTUP_CACHE_DIR_NAME), { recursive: true, force: true });
    } catch {
      // Ignore missing dev cache dir
    }
  }

  if (rawDbPath !== ":memory:") {
    ensureAndromedusGitignore(cwd);
  }

  const credentials = loadOrCreateLocalCredentials(cwd, {
    project: options.project,
    persist: persistCredentials,
    overrides: options.credentials,
  });

  const storage: DevStorage = await createDevStorage({
    dbPath: rawDbPath,
    backend: options.storageBackend ?? "auto",
  });

  const docs = createDevDocs(storage);

  const maxStorageBytes =
    typeof options.maxStorageBytes === "number" &&
    Number.isFinite(options.maxStorageBytes) &&
    options.maxStorageBytes > 0
      ? Math.floor(options.maxStorageBytes)
      : DEFAULT_MAX_STORAGE_BYTES;

  const limits: LiveProjectLimits = {
    maxConnectionsPerProject: 1_000,
    monthlyEvents: 100_000_000,
    maxPayloadBytes: options.maxPayloadBytes ?? 256 * 1024,
    maxTopicsPerSocket: options.maxTopicsPerSocket ?? 256,
    maxRingEventsPerTopic: options.maxRingEventsPerTopic ?? 250,
    maxPendingJobs: 2_500,
    maxShards: options.maxShards ?? 16,
    maxStorageBytes,
  };

  let projectApiBaseUrl = "";

  const connections = new Set<ConnectedSocket>();

  const sendWs = (ws: DevSocketTransport, msg: ServerLiveMessage): boolean => {
    try {
      ws.send(JSON.stringify(msg));
      return true;
    } catch {
      return false;
    }
  };

  const peersForTopic = (hub: string, topic: string): LivePresencePeer[] => {
    const peers: LivePresencePeer[] = [];
    for (const conn of connections) {
      if (conn.hub !== hub) continue;
      const entry = conn.presence[topic];
      if (!entry) continue;
      peers.push({
        id: conn.connId,
        ...(conn.user ? { userId: conn.user.id, name: conn.user.name ?? null, image: conn.user.image ?? null } : {}),
        data: entry.data,
        updatedAt: entry.updatedAt,
      });
    }
    return peers;
  };

  const broadcastToTopic = (hub: string, topic: string, msg: ServerLiveMessage): number => {
    const encoded = JSON.stringify(msg);
    let delivered = 0;
    for (const conn of connections) {
      if (!conn.topics.includes(topic)) continue;
      if (conn.hub !== hub && !(hub === DEFAULT_HUB && topic.startsWith("__fn:"))) continue;
      if (topic.startsWith(SUBSCRIPTION_TOPIC_PREFIX) && !maySubscribe(topic, effectiveUser(conn).user)) continue;
      try {
        conn.ws.send(encoded);
        delivered += 1;
      } catch {
        // Ignore closed socket
      }
    }
    return delivered;
  };

  const broadcastPresence = (hub: string, topic: string): void => {
    broadcastToTopic(hub, topic, {
      type: "presence",
      topic,
      peers: peersForTopic(hub, topic),
    });
  };

  const publishToHub = (
    hub: string,
    topic: string,
    event: string,
    payload: unknown,
    opts?: { ephemeral?: boolean },
  ): PublishResult => {
    validateTopic(topic);
    if (typeof event !== "string" || !event.trim()) {
      throw new DurangoLiveError("invalid", "publish requires a non-empty event name.");
    }
    const cleanEvent = event.trim();
    const ts = Date.now();
    const serialized = serializePayload(payload ?? null, "payload", limits.maxPayloadBytes);
    if (opts?.ephemeral === true) {
      const delivered = broadcastToTopic(hub, topic, {
        type: "event",
        topic,
        seq: 0,
        kind: "ephemeral",
        event: cleanEvent,
        payload: payload ?? null,
        ts,
      });
      return { seq: 0, delivered };
    }
    const seq = storage.appendEvent(hub, topic, "delta", cleanEvent, serialized, ts, limits.maxRingEventsPerTopic);
    const delivered = broadcastToTopic(hub, topic, {
      type: "event",
      topic,
      seq,
      kind: "delta",
      event: cleanEvent,
      payload: payload ?? null,
      ts,
    });
    return { seq, delivered };
  };

  const invalidateInHub = (hub: string, topics: string[]): InvalidateResult => {
    if (!Array.isArray(topics) || topics.length === 0) {
      throw new DurangoLiveError("invalid", "invalidate requires a non-empty topics array.");
    }
    const seqs: Record<string, number> = {};
    let delivered = 0;
    for (const topic of topics) {
      validateTopic(topic);
      const ts = Date.now();
      const seq = storage.appendEvent(hub, topic, "invalidate", "invalidate", "null", ts, limits.maxRingEventsPerTopic);
      seqs[topic] = seq;
      delivered += broadcastToTopic(hub, topic, {
        type: "event",
        topic,
        seq,
        kind: "invalidate",
        event: "invalidate",
        payload: null,
        ts,
      });
    }
    return { seqs, delivered };
  };

  // -------------------------------------------------------------------------
  // Phase 4: Storage & External Workflow Bridge helpers
  // -------------------------------------------------------------------------

  const generateSignedUploadUrl = (
    opts: {
      contentType?: string;
      maxBytes?: number;
      access?: StorageAccess;
      metadata?: Record<string, unknown>;
      ownerId?: string;
      expiresInSeconds?: number;
    },
    baseUrl: string,
  ): StorageUploadUrlResult => {
    const used = storage.storageTotalBytes();
    if (used >= maxStorageBytes) {
      throw new DurangoLiveError(
        "limit_exceeded",
        `Project storage quota exceeded (${used} bytes >= max ${maxStorageBytes} bytes).`,
        { status: 429 },
      );
    }
    const access: StorageAccess =
      opts.access === "public" || opts.access === "signed" || opts.access === "private"
        ? opts.access
        : "private";
    const contentType =
      typeof opts.contentType === "string" && opts.contentType.trim().length > 0
        ? opts.contentType.trim()
        : undefined;
    const defaultMaxBytes = Math.min(50 * 1024 * 1024, maxStorageBytes);
    const maxBytes =
      typeof opts.maxBytes === "number" && Number.isFinite(opts.maxBytes) && opts.maxBytes > 0
        ? Math.floor(opts.maxBytes)
        : defaultMaxBytes;
    const expiresInSeconds = Math.max(
      10,
      Math.min(86_400, Math.floor(opts.expiresInSeconds ?? 900)),
    );
    const expiresAt = Date.now() + expiresInSeconds * 1000;
    const metadata =
      opts.metadata && typeof opts.metadata === "object" && !Array.isArray(opts.metadata)
        ? opts.metadata
        : undefined;
    const ownerId =
      typeof opts.ownerId === "string" && opts.ownerId.trim().length > 0 ? opts.ownerId.trim() : undefined;

    const token = signDevToken(
      {
        kind: "upload",
        projectId: credentials.projectId,
        ...(contentType ? { contentType } : {}),
        maxBytes,
        access,
        ...(metadata ? { metadata } : {}),
        ...(ownerId ? { ownerId } : {}),
        exp: expiresAt,
      },
      credentials.signingSecret,
    );
    const cleanBase = baseUrl.replace(/\/+$/, "");
    return {
      uploadUrl: `${cleanBase}/storage/upload?token=${encodeURIComponent(token)}`,
      token,
      expiresAt,
      maxBytes,
    };
  };

  const generateSignedDownloadUrl = (
    storageId: string,
    expiresInSeconds: number | undefined,
    baseUrl: string,
  ): { url: string; token: string; storageId: string; expiresAt: number } => {
    const meta = storage.storageGetMetadata(storageId);
    if (!meta) {
      throw new DurangoLiveError("not_found", `Storage file ${JSON.stringify(storageId)} not found.`, {
        status: 404,
      });
    }
    const ttl = Math.max(10, Math.min(7 * 86_400, Math.floor(expiresInSeconds ?? 3600)));
    const expiresAt = Date.now() + ttl * 1000;
    const token = signDevToken(
      {
        kind: "download",
        projectId: credentials.projectId,
        storageId: meta.storageId,
        exp: expiresAt,
      },
      credentials.signingSecret,
    );
    const cleanBase = baseUrl.replace(/\/+$/, "");
    return {
      url: `${cleanBase}/storage/files/${encodeURIComponent(meta.storageId)}?token=${encodeURIComponent(token)}`,
      token,
      storageId: meta.storageId,
      expiresAt,
    };
  };

  const getWorkflowDetail = (id: string): WorkflowInstanceDetail | null => {
    const hub = `wf:${id}`;
    const row = storage.workflowGet(hub, id);
    if (!row) return null;
    const steps: WorkflowStepTrace[] = storage.workflowGetSteps(hub, id).map((s) => {
      const trace: WorkflowStepTrace = {
        name: s.stepName,
        kind: s.kind,
        status: s.status,
        attempts: s.attempts,
        error: s.error,
        startedAt: s.startedAt,
        completedAt: s.completedAt,
        durationMs: s.durationMs,
      };
      if (s.output !== null) trace.output = safeParseJson(s.output, null);
      return trace;
    });
    return {
      ...rowToWorkflowStatus(row),
      params: safeParseJson(row.params, null),
      steps,
    };
  };

  const dispatchExternalWorkflowStep = async (
    workflowId: string,
    input: {
      stepName: string;
      url: string;
      payload?: unknown;
      headers?: Record<string, string>;
      timeoutMs?: number;
      maxRetries?: number;
    },
    baseUrl: string,
  ): Promise<WorkflowExternalDispatchResult> => {
    const id = validateWorkflowId(workflowId);
    const stepName = validateStepName(input.stepName);
    const targetUrl = validateWebhookUrl(input.url);
    if (!targetUrl) {
      throw new DurangoLiveError("invalid", "dispatch-external requires a valid http(s) url.");
    }

    const hub = `wf:${id}`;
    const wf = storage.workflowGet(hub, id);
    if (!wf) {
      throw new DurangoLiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, {
        status: 404,
      });
    }
    if (
      wf.status === "complete" ||
      wf.status === "errored" ||
      wf.status === "terminated" ||
      wf.status === "paused"
    ) {
      throw new DurangoLiveError(
        "conflict",
        `Cannot dispatch external step on workflow instance in ${JSON.stringify(wf.status)} state.`,
        { status: 409 },
      );
    }

    const now = Date.now();
    const timeoutMs =
      typeof input.timeoutMs === "number" && Number.isFinite(input.timeoutMs)
        ? Math.max(1_000, Math.floor(input.timeoutMs))
        : 30 * 60_000;
    const timeoutAt = now + timeoutMs;

    const existingStep = storage.workflowGetStep(hub, id, stepName);
    const attempt = (existingStep?.attempts ?? 0) + 1;

    const callbackToken = signDevToken(
      {
        kind: "workflow_callback",
        projectId: credentials.projectId,
        workflowId: id,
        stepName,
        attempt,
        exp: timeoutAt,
      },
      credentials.signingSecret,
    );

    const cleanBase = baseUrl.replace(/\/+$/, "");
    const callbackUrl = `${cleanBase}/workflows/${encodeURIComponent(id)}/callback/${encodeURIComponent(stepName)}`;

    const dispatchBodyObj = {
      workflowId: id,
      workflowName: wf.name,
      stepName,
      payload: input.payload ?? null,
      callbackUrl,
      callbackToken,
      attempt,
      ...(input.maxRetries !== undefined ? { maxRetries: input.maxRetries } : {}),
    };
    const bodyText = serializePayload(dispatchBodyObj, "external workflow payload", limits.maxPayloadBytes);

    const timestampSec = String(Math.floor(now / 1000));
    const sigHeader = await signWebhookPayload({
      secret: credentials.signingSecret,
      timestamp: timestampSec,
      rawBody: bodyText,
    });

    const headers: Record<string, string> = {
      "content-type": "application/json",
      "x-andromedus-event": "workflow.external",
      "x-andromedus-project": credentials.project,
      "x-durango-live-event": "workflow.external",
      "x-durango-live-project": credentials.project,
      [WEBHOOK_SIGNATURE_HEADER]: sigHeader,
      [WEBHOOK_TIMESTAMP_HEADER]: timestampSec,
      [LEGACY_WEBHOOK_SIGNATURE_HEADER]: sigHeader,
      [LEGACY_WEBHOOK_TIMESTAMP_HEADER]: timestampSec,
    };
    if (input.headers && typeof input.headers === "object" && !Array.isArray(input.headers)) {
      for (const [k, v] of Object.entries(input.headers)) {
        if (typeof v !== "string") continue;
        const lower = k.toLowerCase();
        if (
          lower === "x-andromedus-signature" ||
          lower === "x-andromedus-timestamp" ||
          lower === "x-durango-live-signature" ||
          lower === "x-durango-live-timestamp" ||
          lower === "content-type"
        ) {
          continue;
        }
        headers[k] = v;
      }
    }

    storage.workflowUpsertStep({
      hub,
      instanceId: id,
      stepName,
      kind: "external",
      status: "waiting_callback",
      attempts: attempt,
      output: null,
      error: null,
      startedAt: now,
      completedAt: null,
      durationMs: null,
    });
    storage.workflowUpdate(hub, id, {
      status: "waiting",
      wakeAt: timeoutAt,
      waitingEventType: `external:${stepName}`,
      waitingStepName: stepName,
      waitingTimeoutAt: timeoutAt,
      updatedAt: now,
    });

    let res: Response;
    try {
      res = await fetchImpl(targetUrl, {
        method: "POST",
        headers,
        body: bodyText,
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      const failTs = Date.now();
      storage.workflowUpsertStep({
        hub,
        instanceId: id,
        stepName,
        kind: "external",
        status: "failed",
        attempts: attempt,
        output: null,
        error: `External dispatch failed: ${message}`,
        startedAt: now,
        completedAt: failTs,
        durationMs: Math.max(0, failTs - now),
      });
      throw new DurangoLiveError("unavailable", `Failed to dispatch external compute step: ${message}`, {
        status: 503,
      });
    }

    if (!res.ok) {
      const errMsg = `External compute target returned HTTP ${res.status}.`;
      const failTs = Date.now();
      storage.workflowUpsertStep({
        hub,
        instanceId: id,
        stepName,
        kind: "external",
        status: "failed",
        attempts: attempt,
        output: null,
        error: errMsg,
        startedAt: now,
        completedAt: failTs,
        durationMs: Math.max(0, failTs - now),
      });
      throw new DurangoLiveError("unavailable", errMsg, { status: 503 });
    }

    const updated = storage.workflowGet(hub, id);
    if (updated) {
      try {
        publishToHub(hub, `workflow:${id}`, "workflow.updated", rowToWorkflowStatus(updated));
      } catch {
        // Best-effort
      }
    }

    return {
      workflowId: id,
      stepName,
      callbackUrl,
      callbackToken,
      status: "waiting_callback",
      timeoutAt,
    };
  };

  const completeWorkflowCallback = (
    workflowId: string,
    rawStepName: string,
    input: {
      token?: string | null;
      isSecretAuthed: boolean;
      ok: boolean;
      output?: unknown;
      error?: string;
      nonRetryable?: boolean;
    },
  ): WorkflowInstanceDetail => {
    const id = validateWorkflowId(workflowId);
    const stepName = validateStepName(rawStepName);

    if (!input.isSecretAuthed) {
      if (!input.token || typeof input.token !== "string") {
        throw new DurangoLiveError("unauthorized", "Valid callback token or server API key required.", {
          status: 401,
        });
      }
      const claims = verifyDevToken<{
        kind?: string;
        projectId?: string;
        workflowId?: string;
        stepName?: string;
      }>(input.token, credentials.signingSecret);
      if (
        claims.kind !== "workflow_callback" ||
        claims.projectId !== credentials.projectId ||
        claims.workflowId !== id ||
        claims.stepName !== stepName
      ) {
        throw new DurangoLiveError("unauthorized", "Callback token does not match workflow step.", {
          status: 401,
        });
      }
    }

    const hub = `wf:${id}`;
    const wf = storage.workflowGet(hub, id);
    if (!wf) {
      throw new DurangoLiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, {
        status: 404,
      });
    }
    const stepRow = storage.workflowGetStep(hub, id, stepName);
    if (!stepRow) {
      throw new DurangoLiveError("not_found", `Workflow step ${JSON.stringify(stepName)} not found.`, {
        status: 404,
      });
    }

    const now = Date.now();
    const durationMs = Math.max(0, now - stepRow.startedAt);

    if (input.ok) {
      const serializedOutput =
        input.output === undefined
          ? null
          : serializePayload(input.output, `step "${stepName}" output`, limits.maxPayloadBytes);
      storage.workflowUpsertStep({
        ...stepRow,
        status: "completed",
        output: serializedOutput,
        error: null,
        completedAt: now,
        durationMs,
      });
      storage.workflowUpdate(hub, id, {
        status: "running",
        error: null,
        wakeAt: null,
        waitingEventType: null,
        waitingStepName: null,
        waitingTimeoutAt: null,
        updatedAt: now,
      });
      storage.workflowInsertEvent(
        hub,
        id,
        `external:${stepName}:completed`,
        serializePayload({ ok: true, stepName, output: input.output ?? null }, "workflow callback event", limits.maxPayloadBytes),
        now,
      );
    } else {
      const errMsg =
        typeof input.error === "string" && input.error.trim().length > 0
          ? input.error.trim()
          : `External workflow step ${JSON.stringify(stepName)} failed.`;
      storage.workflowUpsertStep({
        ...stepRow,
        status: "failed",
        error: errMsg,
        completedAt: now,
        durationMs,
      });
      storage.workflowUpdate(hub, id, {
        status: input.nonRetryable ? "errored" : "running",
        error: errMsg,
        wakeAt: null,
        waitingEventType: null,
        waitingStepName: null,
        waitingTimeoutAt: null,
        ...(input.nonRetryable ? { completedAt: now } : {}),
        updatedAt: now,
      });
      storage.workflowInsertEvent(
        hub,
        id,
        `external:${stepName}:failed`,
        serializePayload(
          { ok: false, stepName, error: errMsg, nonRetryable: Boolean(input.nonRetryable) },
          "workflow callback event",
          limits.maxPayloadBytes,
        ),
        now,
      );
    }

    const detail = getWorkflowDetail(id)!;
    try {
      publishToHub(hub, `workflow:${id}`, "workflow.updated", detail);
    } catch {
      // Best-effort
    }
    return detail;
  };

  // -------------------------------------------------------------------------
  // Phase 2: Backend functions runtime (auto-detected or explicitly configured)
  // -------------------------------------------------------------------------

  const resolveRoutingHub = (opts?: { hub?: string; shardKey?: string }): string =>
    resolveHubName({
      hub: opts?.hub ?? null,
      shardKey: opts?.shardKey ?? null,
      maxShards: limits.maxShards,
    });

  const allowedOrigins = options.allowedOrigins;

  const extractChangedTablesFromTopics = (topics: readonly string[]): Set<string> => {
    const tables = new Set<string>();
    for (const topic of topics) {
      if (topic.startsWith(TABLE_TOPIC_PREFIX)) {
        const tableName = topic.slice(TABLE_TOPIC_PREFIX.length);
        if (tableName) tables.add(tableName);
      }
    }
    return tables;
  };

  let pushWatchedQueriesFn: (changedTables: Set<string> | null) => Promise<void> = async () => {};

  const liveBridge: BackendLiveBridge = {
    async runCompute(path, args, userId, signal) {
      if (!compute) throw new DurangoLiveError("unavailable", "Compute unavailable.");
      // Mirror the hosted action capability boundary, including serialization.
      const request = JSON.stringify({ op: "compute", path, args });
      if (Buffer.byteLength(request) > 384 * 1024)
        throw new DurangoLiveError("payload_too_large", "Compute request exceeds action limit.");
      const value = await compute.call({ op: "run", path, args: JSON.parse(request).args }, userId, true, signal);
      if (Buffer.byteLength(JSON.stringify(value)) > 384 * 1024)
        throw new DurangoLiveError("payload_too_large", "Compute response exceeds action limit.");
      return value;
    },
    async publish(topic, input, opts) {
      const hub = resolveRoutingHub(opts);
      const res = publishToHub(hub, topic, input.event, input.payload ?? null);
      if (topic === "__fn:reload") {
        await pushWatchedQueriesFn(null);
      }
      return res;
    },
    async invalidate(topics, opts) {
      const hub = resolveRoutingHub(opts);
      const list = Array.isArray(topics) ? topics : [topics];
      const res = invalidateInHub(hub, list);
      const changedTables = extractChangedTablesFromTopics(list);
      if (changedTables.size > 0) {
        await pushWatchedQueriesFn(changedTables);
      }
      return res;
    },
    async presence(topic, opts) {
      const hub = resolveRoutingHub(opts);
      validateTopic(topic);
      return peersForTopic(hub, topic);
    },
    state: {
      async get<T = unknown>(key: string, opts?: { hub?: string; shardKey?: string }) {
        const hub = resolveRoutingHub(opts);
        const k = validateStateKey(key);
        const row = storage.kvGet(hub, k, Date.now());
        if (!row) return null;
        return {
          key: row.key,
          value: safeParseJson<T>(row.value, null as unknown as T),
          version: row.version,
          expiresAt: row.expiresAt,
          updatedAt: row.updatedAt,
        };
      },
      async set<T = unknown>(key: string, value: T, opts?: { hub?: string; shardKey?: string; ttlMs?: number; expectedVersion?: number; topic?: string; event?: string }) {
        const hub = resolveRoutingHub(opts);
        const k = validateStateKey(key);
        const now = Date.now();
        const serialized = serializePayload(value ?? null, "value", limits.maxPayloadBytes);
        const ttlMs = typeof opts?.ttlMs === "number" && opts.ttlMs > 0 ? Math.floor(opts.ttlMs) : null;
        const row = storage.kvSet(hub, k, serialized, ttlMs !== null ? now + ttlMs : null, now, opts?.expectedVersion);
        const entry: LiveStateEntry<T> = {
          key: row.key,
          value: safeParseJson<T>(row.value, null as unknown as T),
          version: row.version,
          expiresAt: row.expiresAt,
          updatedAt: row.updatedAt,
        };
        if (opts?.topic) {
          publishToHub(hub, opts.topic, opts.event ?? "state.updated", entry);
        }
        return entry;
      },
      async increment(key, delta = 1, opts) {
        const hub = resolveRoutingHub(opts);
        const k = validateStateKey(key);
        const now = Date.now();
        const existing = storage.kvGet(hub, k, now);
        const existingVal = existing ? safeParseJson<unknown>(existing.value, 0) : 0;
        const base = typeof existingVal === "number" && Number.isFinite(existingVal) ? existingVal : 0;
        const next = base + delta;
        const ttlMs = typeof opts?.ttlMs === "number" && opts.ttlMs > 0 ? Math.floor(opts.ttlMs) : null;
        const row = storage.kvSet(hub, k, JSON.stringify(next), ttlMs !== null ? now + ttlMs : null, now);
        const entry: LiveStateEntry<number> = {
          key: row.key,
          value: next,
          version: row.version,
          expiresAt: row.expiresAt,
          updatedAt: row.updatedAt,
        };
        if (opts?.topic) {
          publishToHub(hub, opts.topic, opts.event ?? "state.updated", entry);
        }
        return entry;
      },
      async delete(key, opts) {
        const hub = resolveRoutingHub(opts);
        const k = validateStateKey(key);
        const deleted = storage.kvDelete(hub, k, Date.now());
        if (deleted && opts?.topic) {
          publishToHub(hub, opts.topic, opts.event ?? "state.deleted", { key: k });
        }
        return { deleted };
      },
      async list<T = unknown>(prefix = "", opts?: { limit?: number; hub?: string; shardKey?: string }) {
        const hub = resolveRoutingHub(opts);
        const limit = Math.max(1, Math.min(500, Math.floor(opts?.limit ?? 100)));
        return storage.kvList(hub, prefix, limit, Date.now()).map((r) => ({
          key: r.key,
          value: safeParseJson<T>(r.value, null as unknown as T),
          version: r.version,
          expiresAt: r.expiresAt,
          updatedAt: r.updatedAt,
        }));
      },
      async rateLimit(key, opts) {
        const hub = resolveRoutingHub(opts);
        const k = validateStateKey(key);
        const now = Date.now();
        const rlKey = `__rl:${k}`;
        const existingRow = storage.kvGet(hub, rlKey, now);
        const parsed = existingRow ? safeParseJson<{ count?: unknown; resetAt?: unknown }>(existingRow.value, {}) : {};
        const current =
          typeof parsed.count === "number" && typeof parsed.resetAt === "number" && parsed.resetAt > now
            ? { count: parsed.count, resetAt: parsed.resetAt }
            : { count: 0, resetAt: now + Math.floor(opts.windowMs) };
        if (current.count >= opts.limit) {
          return { allowed: false, count: current.count, remaining: 0, resetAt: current.resetAt };
        }
        const nextCount = current.count + 1;
        storage.kvSet(hub, rlKey, JSON.stringify({ count: nextCount, resetAt: current.resetAt }), current.resetAt, now);
        return {
          allowed: true,
          count: nextCount,
          remaining: Math.max(0, opts.limit - nextCount),
          resetAt: current.resetAt,
        };
      },
      async appendLog<T = unknown>(key: string, item: T, opts?: { maxItems?: number; hub?: string; shardKey?: string; topic?: string; event?: string }) {
        const hub = resolveRoutingHub(opts);
        const k = validateStateKey(key);
        const ts = Date.now();
        const maxItems = Math.max(1, Math.min(1000, Math.floor(opts?.maxItems ?? 100)));
        const serialized = serializePayload(item ?? null, "item", limits.maxPayloadBytes);
        const row = storage.logAppend(hub, k, serialized, ts, maxItems);
        const entry: StateLogEntry<T> = {
          id: row.id,
          item: safeParseJson<T>(row.item, null as unknown as T),
          ts: row.ts,
        };
        if (opts?.topic) {
          publishToHub(hub, opts.topic, opts.event ?? "log.appended", entry);
        }
        return entry;
      },
      async getLog<T = unknown>(key: string, opts?: { limit?: number; hub?: string; shardKey?: string }) {
        const hub = resolveRoutingHub(opts);
        const k = validateStateKey(key);
        const limit = Math.max(1, Math.min(1000, Math.floor(opts?.limit ?? 100)));
        return storage.logGet(hub, k, limit).map((r) => ({
          id: r.id,
          item: safeParseJson<T>(r.item, null as unknown as T),
          ts: r.ts,
        }));
      },
    },
    async scheduleJob(input) {
      const hub = resolveRoutingHub(input.opts);
      const name = validateJobName(input.name);
      const serialized = serializePayload(input.payload ?? null, "payload", limits.maxPayloadBytes);
      const now = Date.now();
      const id = input.id ?? input.opts?.id ?? randomUUID();
      const maxAttempts = Math.max(1, Math.min(10, Math.floor(input.opts?.maxAttempts ?? 3)));
      const backoffMs = Math.max(100, Math.min(600_000, Math.floor(input.opts?.backoffMs ?? 1000)));
      const runAt =
        input.runAt !== undefined
          ? Math.floor(input.runAt)
          : input.delayMs !== undefined
            ? now + Math.max(0, Math.floor(input.delayMs))
            : now;
      const stored = storage.jobUpsert({
        hub,
        id,
        name,
        payload: serialized,
        runAt,
        status: "scheduled",
        attempts: 0,
        maxAttempts,
        backoffMs,
        intervalMs: input.intervalMs ?? null,
        cron: input.cron ?? null,
        webhookUrl: input.opts?.webhookUrl ?? null,
        webhookHeaders: input.opts?.webhookHeaders ? JSON.stringify(input.opts.webhookHeaders) : null,
        lastError: null,
        createdAt: now,
        updatedAt: now,
      });
      return rowToJob(stored);
    },
    async cancelJob(id, opts) {
      const hub = resolveRoutingHub(opts);
      return { canceled: storage.jobCancel(hub, id, Date.now()) };
    },
    queues: {
      async send(queueName, msgBody, opts) {
        const queue = validateQueueName(queueName);
        const hub = opts?.hub
          ? validateHub(opts.hub)
          : opts?.shardKey
            ? resolveHubName({ shardKey: opts.shardKey, maxShards: limits.maxShards })
            : `queue:${queue}`;
        const now = Date.now();
        const serialized = serializePayload(msgBody ?? null, "body", limits.maxPayloadBytes);
        const idem = typeof opts?.idempotencyKey === "string" && opts.idempotencyKey.trim() ? opts.idempotencyKey.trim() : null;
        if (idem) {
          const existingId = storage.queueFindByIdempotencyKey(hub, queue, idem);
          if (existingId) return { id: existingId, deduplicated: true };
        }
        const id = randomUUID();
        const delayMs = typeof opts?.delaySeconds === "number" && Number.isFinite(opts.delaySeconds) ? Math.max(0, opts.delaySeconds) * 1000 : 0;
        storage.queueInsert({
          hub,
          id,
          queue,
          body: serialized,
          status: "pending",
          attempts: 0,
          maxRetries: Math.max(1, Math.min(MAX_QUEUE_RETRIES, Math.floor(opts?.maxRetries ?? DEFAULT_QUEUE_MAX_RETRIES))),
          availableAt: now + Math.floor(delayMs),
          lockedUntil: null,
          idempotencyKey: idem,
          webhookUrl: opts?.webhookUrl ?? null,
          lastError: null,
          createdAt: now,
          updatedAt: now,
        });
        return { id, deduplicated: false };
      },
      async sendBatch(queueName, items, opts) {
        const ids: string[] = [];
        let deduplicated = 0;
        for (const item of items) {
          const r = await liveBridge.queues.send(queueName, item.body, {
            ...opts,
            delaySeconds: item.delaySeconds,
            idempotencyKey: item.idempotencyKey,
            webhookUrl: opts?.webhookUrl,
          });
          ids.push(r.id);
          if (r.deduplicated) deduplicated += 1;
        }
        return { ids, deduplicated };
      },
    },
    workflows: {
      async create(name, opts) {
        const validName = validateWorkflowName(name);
        const id = opts?.id ? validateWorkflowId(opts.id) : randomUUID();
        const hub = `wf:${id}`;
        const now = Date.now();
        const row: StoredWorkflowRow = {
          hub,
          id,
          name: validName,
          status: "queued",
          params: serializePayload(opts?.params ?? null, "params", limits.maxPayloadBytes),
          output: null,
          error: null,
          wakeAt: now,
          waitingEventType: null,
          waitingStepName: null,
          waitingTimeoutAt: null,
          createdAt: now,
          updatedAt: now,
          completedAt: null,
        };
        storage.workflowCreate(row);
        return rowToWorkflowStatus(row);
      },
      async get<Params = unknown, Output = unknown>(id: string) {
        const validId = validateWorkflowId(id);
        const hub = `wf:${validId}`;
        const row = storage.workflowGet(hub, validId);
        if (!row) return null;
        const steps: WorkflowStepTrace[] = storage.workflowGetSteps(hub, validId).map((s) => ({
          name: s.stepName,
          kind: s.kind,
          status: s.status,
          attempts: s.attempts,
          error: s.error,
          startedAt: s.startedAt,
          completedAt: s.completedAt,
          durationMs: s.durationMs,
          ...(s.output !== null ? { output: safeParseJson(s.output, null) } : {}),
        }));
        return {
          ...rowToWorkflowStatus(row),
          params: safeParseJson<Params>(row.params, null as unknown as Params),
          steps,
        } as WorkflowInstanceDetail<Params, Output>;
      },
      async sendEvent(id, event) {
        const validId = validateWorkflowId(id);
        const hub = `wf:${validId}`;
        const row = storage.workflowGet(hub, validId);
        if (!row || row.status === "complete" || row.status === "errored" || row.status === "terminated") {
          return { accepted: false };
        }
        const now = Date.now();
        storage.workflowInsertEvent(
          hub,
          validId,
          event.type,
          serializePayload(event.payload ?? null, "event payload", limits.maxPayloadBytes),
          now,
        );
        return { accepted: true };
      },
    },
    storage: {
      async getUrl(storageId, opts) {
        const meta = storage.storageGetMetadata(storageId);
        if (!meta) return null;
        if (meta.access === "public") {
          const cleanBase = projectApiBaseUrl.replace(/\/+$/, "");
          return `${cleanBase}/storage/files/${encodeURIComponent(meta.storageId)}`;
        }
        return generateSignedDownloadUrl(meta.storageId, opts?.expiresInSeconds, projectApiBaseUrl).url;
      },
      async getMetadata(storageId): Promise<StorageFileMetadata | null> {
        return storage.storageGetMetadata(storageId);
      },
      async list(opts) {
        return storage.storageListFiles(opts);
      },
      async generateUploadUrl(opts) {
        return generateSignedUploadUrl(opts ?? {}, projectApiBaseUrl);
      },
      async delete(storageId) {
        return storage.storageDeleteFile(storageId);
      },
      async store(data, opts) {
        const bytes = await dataToUint8Array(data);
        const inferredContentType =
          opts?.contentType ??
          (typeof Blob !== "undefined" && data instanceof Blob && data.type
            ? data.type
            : typeof data === "string"
              ? "text/plain; charset=utf-8"
              : "application/octet-stream");
        return storage.storagePutFile({
          bytes,
          contentType: inferredContentType,
          access: opts?.access,
          metadata: opts?.metadata,
          maxStorageBytes,
        });
      },
      async get(storageId) {
        return storage.storageGetFile(storageId);
      },
      async createMultipartUpload(opts) {
        const used = storage.storageTotalBytes();
        if (used >= maxStorageBytes) {
          throw new DurangoLiveError(
            "limit_exceeded",
            `Project storage quota exceeded (${used} bytes >= max ${maxStorageBytes} bytes).`,
            { status: 429 },
          );
        }
        return storage.storageCreateMultipart({
          contentType: opts.contentType,
          access: opts.access,
          metadata: opts.metadata,
          expiresAt: Date.now() + 24 * 60 * 60 * 1000,
        });
      },
      async uploadPart(uploadId, partNumber, data) {
        const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
        return storage.storageUploadPart(uploadId, partNumber, bytes, maxStorageBytes);
      },
      async completeMultipartUpload(uploadId, parts) {
        return storage.storageCompleteMultipart(uploadId, parts, maxStorageBytes);
      },
      async abortMultipartUpload(uploadId) {
        return storage.storageAbortMultipart(uploadId);
      },
    },
    async dispatchExternal(workflowId: string, stepName: string, opts: WorkflowExternalStepOptions) {
      return dispatchExternalWorkflowStep(
        workflowId,
        {
          stepName,
          url: opts.url,
          payload: opts.payload,
          headers: opts.headers,
          timeoutMs: opts.timeoutMs,
          maxRetries: opts.maxRetries,
        },
        projectApiBaseUrl,
      );
    },
  };

  let backend: BackendRuntime | null = null;
  let startupCacheStatus: DevStartupCacheStatus | undefined;
  if (options.functionsDir !== false) {
    const resolvedFnDir = resolveFunctionsDir(
      cwd,
      typeof options.functionsDir === "string" ? options.functionsDir : undefined,
    );
    if (resolvedFnDir) {
      const fingerprint = computeFunctionsDirFingerprint(resolvedFnDir, cwd, options.moduleAliases);
      const memCacheKey = `${resolvedFnDir}\0${fingerprint.aliasesKey}`;
      const useDiskCache = shouldUseDiskStartupCache(cwd, resolvedFnDir, rawDbPath);
      const cacheRoot = join(cwd, ".andromedus", DEV_STARTUP_CACHE_DIR_NAME);

      if (options.reset) {
        clearDevStartupCache(resolvedFnDir);
      }

      backend = createBackendRuntime({
        cwd,
        sessionIdentity: { projectId: credentials.projectId, signingSecret: credentials.signingSecret },
        functionsDir: resolvedFnDir,
        storage,
        env: options.functionEnv ?? process.env,
        liveBridge,
        watch: options.watchFunctions ?? false,
        onReload: (info) => {
          devStartupMemoryCache.delete(memCacheKey);
          options.onFunctionsReload?.(info);
        },
        fetch: fetchImpl,
        moduleAliases: options.moduleAliases,
      });

      // 1. Fast path: in-memory content-hash hit (skips codegen, transpilation, staging, and dynamic imports)
      const memCached = devStartupMemoryCache.get(memCacheKey);
      if (memCached && memCached.contentHash === fingerprint.contentHash && fingerprint.hasGeneratedFiles) {
        backend.registerModulesInMemory(memCached.registration);
        if (options.watchFunctions) {
          backend.startWatching();
        }
        startupCacheStatus = "memory";
      } else {
        // 2. Cold-restart fast path: on-disk pre-staged content-hash cache (skips codegen & transpilation)
        const diskCached =
          useDiskCache && !options.reset
            ? await tryLoadFromDiskStartupCache(cacheRoot, resolvedFnDir, fingerprint)
            : null;
        if (diskCached) {
          backend.registerModulesInMemory(diskCached);
          if (options.watchFunctions) {
            backend.startWatching();
          }
          setDevStartupMemoryCache(memCacheKey, {
            contentHash: fingerprint.contentHash,
            fileListHash: fingerprint.fileListHash,
            registration: diskCached,
          });
          startupCacheStatus = "disk";
        } else {
          // 3. Full build on cache miss (still skips codegen when file set is unchanged and _generated exists)
          const prevFileListHash =
            memCached?.fileListHash ??
            (useDiskCache ? readPersistedStartupCache(cacheRoot)?.fileListHash : undefined);
          if (!fingerprint.hasGeneratedFiles || prevFileListHash !== fingerprint.fileListHash) {
            runCodegen(resolvedFnDir);
          }

          const loaded = await stageAndLoadFunctions({
            cwd,
            functionsDir: resolvedFnDir,
            revision: ++nextStartupStageRevision,
            moduleAliases: options.moduleAliases,
          });

          // The startup fingerprint covers only functionsDir. Restage projects
          // with shared imports so edits and dependency watches survive restarts.
          // Compute workers import the exact staged modules in a fresh thread.
          if (loaded.errors.length === 0 && !loaded.sharedFiles.size && !loaded.computeTargets.size) {
            const registration = buildInMemoryRegistrationFromLoaded(loaded);
            backend.registerModulesInMemory(registration);
            if (options.watchFunctions) {
              backend.startWatching();
            }
            setDevStartupMemoryCache(memCacheKey, {
              contentHash: fingerprint.contentHash,
              fileListHash: fingerprint.fileListHash,
              registration,
            });
            if (useDiskCache) {
              persistStartupCache(cwd, cacheRoot, resolvedFnDir, fingerprint, loaded);
            }
          } else {
            backend.applyLoaded(loaded);
          }
          startupCacheStatus = "miss";
        }
      }
    }
  }

  const compute = backend ? createDevCompute(backend, storage, credentials.project, Math.min(limits.maxPayloadBytes, 512 * 1024)) : null;
  const reactivity: ReactivityEngine = backend ? backend.reactivity : new ReactivityEngine();

  const effectiveUser = (conn: ConnectedSocket): { user: LiveUser | null; expired: boolean } => {
    if (!conn.user) return { user: null, expired: false };
    if (conn.expiresAt !== null && Date.now() >= conn.expiresAt) {
      return { user: null, expired: true };
    }
    return { user: conn.user, expired: false };
  };

  const maySubscribe = (topic: string, user: LiveUser | null) => {
    if (!topic.startsWith(SUBSCRIPTION_TOPIC_PREFIX)) return defaultTopicAllowed(topic, user);
    const sub = reactivity.getSubscription(topic.slice(SUBSCRIPTION_TOPIC_PREFIX.length));
    return Boolean(sub && (!sub.principal || sub.principal === queryPrincipal(user)));
  };

  // -------------------------------------------------------------------------
  // Local dev mutation idempotency receipts & reactive `watchQuery` fanout
  // -------------------------------------------------------------------------

  interface MutationReceipt {
    fingerprint: string;
    value: unknown;
    invalidatedTables: string[];
    commitSeq: number;
    deltaCount: number;
    invalidationCount: number;
  }

  const MAX_MUTATION_RECEIPTS = 2_000;
  const mutationReceipts = new Map<string, MutationReceipt>();

  const executeMutationWithIdempotency = async (
    fnPath: string,
    fnArgs: unknown,
    opts: { user: LiveUser | null; allowInternal: boolean; idempotencyKey?: string },
  ): Promise<{
    value: unknown;
    invalidatedTables: string[];
    commitSeq: number;
    deltaCount: number;
    invalidationCount: number;
    deduplicated: boolean;
  }> => {
    if (!backend) {
      throw new DurangoLiveError("not_found", "No backend functions loaded.", { status: 404 });
    }
    let receiptKey: string | undefined;
    let fingerprint: string | undefined;
    if (opts.idempotencyKey !== undefined) {
      if (
        typeof opts.idempotencyKey !== "string" ||
        opts.idempotencyKey.trim().length === 0 ||
        opts.idempotencyKey.length > 256
      ) {
        throw new DurangoLiveError("invalid", "idempotencyKey must be a non-empty string (max 256 chars).");
      }
      receiptKey = createHash("sha256")
        .update(JSON.stringify([opts.allowInternal, opts.user?.id ?? null, opts.idempotencyKey]))
        .digest("hex");
      fingerprint = createHash("sha256")
        .update(JSON.stringify([fnPath, canonicalizeArgsKey(fnArgs ?? {})]))
        .digest("hex");
      const existing = mutationReceipts.get(receiptKey);
      if (existing) {
        if (existing.fingerprint !== fingerprint) {
          throw new DurangoLiveError(
            "conflict",
            "Idempotency key already used with different function path or arguments.",
            { status: 409 },
          );
        }
        return {
          value: existing.value,
          invalidatedTables: existing.invalidatedTables,
          commitSeq: existing.commitSeq,
          deltaCount: existing.deltaCount,
          invalidationCount: existing.invalidationCount,
          deduplicated: true,
        };
      }
    }

    const result = await backend.runMutation(fnPath, fnArgs, {
      user: opts.user,
      allowInternal: opts.allowInternal,
    });

    if (receiptKey && fingerprint) {
      mutationReceipts.set(receiptKey, {
        fingerprint,
        value: result.value,
        invalidatedTables: result.invalidatedTables,
        commitSeq: result.commitSeq,
        deltaCount: result.deltaCount,
        invalidationCount: result.invalidationCount,
      });
      if (mutationReceipts.size > MAX_MUTATION_RECEIPTS) {
        const oldest = mutationReceipts.keys().next().value;
        if (oldest !== undefined) mutationReceipts.delete(oldest);
      }
    }

    return {
      value: result.value,
      invalidatedTables: result.invalidatedTables,
      commitSeq: result.commitSeq,
      deltaCount: result.deltaCount,
      invalidationCount: result.invalidationCount,
      deduplicated: false,
    };
  };

  const sendQueryError = (
    ws: DevSocketTransport,
    subId: string,
    code: string,
    message: string,
    details?: unknown,
  ): void => {
    const frame: ServerLiveMessage & { details?: unknown } = {
      type: "query_error",
      subId,
      code,
      message,
      ...(details !== undefined ? { details } : {}),
    };
    sendWs(ws, frame);
  };

  const evaluateWatchedQuerySub = async (
    conn: ConnectedSocket,
    sub: LocalQuerySub,
    forceSend: boolean,
  ): Promise<void> => {
    if (!backend) {
      sendQueryError(conn.ws, sub.subId, "not_found", "No backend functions loaded.");
      return;
    }
    if (!connections.has(conn) || conn.querySubs.get(sub.subId) !== sub) return;

    const { user, expired } = effectiveUser(conn);
    if (expired) {
      conn.querySubs.delete(sub.subId);
      sendQueryError(conn.ws, sub.subId, "unauthorized", "Authentication token expired.");
      return;
    }

    try {
      const result = await backend.runQuery(sub.path, sub.args, { user, allowInternal: false });
      if (!connections.has(conn) || conn.querySubs.get(sub.subId) !== sub) return;
      sub.tables = new Set(result.tables);
      const nextValue = result.value === undefined ? null : result.value;
      const nextJson = JSON.stringify(nextValue);
      if (forceSend || nextJson !== sub.lastValueJson) {
        sub.lastValueJson = nextJson;
        sub.version += 1;
        sendWs(conn.ws, {
          type: "query_data",
          subId: sub.subId,
          value: nextValue,
          version: sub.version,
        });
      }
    } catch (err) {
      if (!connections.has(conn) || conn.querySubs.get(sub.subId) !== sub) return;
      sub.lastValueJson = null;
      const norm = normalizeFunctionError(err);
      sendQueryError(conn.ws, sub.subId, norm.code, norm.message, norm.details);
    }
  };

  let watchPushInFlight: Promise<void> | null = null;
  let queuedWatchTables: Set<string> | null | undefined = undefined;

  const pushWatchedQueries = async (changedTables: Set<string> | null): Promise<void> => {
    if (!backend) return;

    if (queuedWatchTables === undefined) {
      queuedWatchTables = changedTables === null ? null : new Set(changedTables);
    } else if (queuedWatchTables !== null) {
      if (changedTables === null) {
        queuedWatchTables = null;
      } else {
        for (const t of changedTables) queuedWatchTables.add(t);
      }
    }

    if (watchPushInFlight) {
      await watchPushInFlight;
      return;
    }

    const drain = async () => {
      while (queuedWatchTables !== undefined) {
        const batch = queuedWatchTables;
        queuedWatchTables = undefined;

        const targets: Array<{ conn: ConnectedSocket; sub: LocalQuerySub }> = [];
        for (const conn of connections) {
          if (conn.querySubs.size === 0) continue;
          for (const sub of conn.querySubs.values()) {
            if (batch === null) {
              targets.push({ conn, sub });
              continue;
            }
            for (const table of batch) {
              if (sub.tables.has(table)) {
                targets.push({ conn, sub });
                break;
              }
            }
          }
        }

        for (const { conn, sub } of targets) {
          await evaluateWatchedQuerySub(conn, sub, false);
        }
      }
    };

    watchPushInFlight = drain().finally(() => {
      watchPushInFlight = null;
    });
    await watchPushInFlight;
  };

  pushWatchedQueriesFn = pushWatchedQueries;

  const subscribeWatchedQuery = async (
    conn: ConnectedSocket,
    subId: string,
    path: string,
    args: Record<string, unknown>,
  ): Promise<void> => {
    if (!backend) {
      sendQueryError(conn.ws, subId, "not_found", "No backend functions loaded.");
      return;
    }

    const alreadyExists = conn.querySubs.has(subId);
    if (!alreadyExists && conn.topics.length + conn.querySubs.size >= limits.maxTopicsPerSocket) {
      sendQueryError(
        conn.ws,
        subId,
        "limit_exceeded",
        `Too many active subscriptions (max ${limits.maxTopicsPerSocket}).`,
      );
      return;
    }

    const { user, expired } = effectiveUser(conn);
    if (expired) {
      sendQueryError(conn.ws, subId, "unauthorized", "Authentication token expired.");
      return;
    }

    try {
      serializePayload(args, "arguments", limits.maxPayloadBytes);
    } catch (err) {
      const norm = normalizeFunctionError(err);
      sendQueryError(conn.ws, subId, norm.code, norm.message, norm.details);
      return;
    }

    const gen = (conn.querySubGen.get(subId) ?? 0) + 1;
    conn.querySubGen.set(subId, gen);

    try {
      const result = await backend.runQuery(path, args, { user, allowInternal: false });
      if (!connections.has(conn) || conn.querySubGen.get(subId) !== gen) return;
      const value = result.value === undefined ? null : result.value;
      const sub: LocalQuerySub = {
        subId,
        path,
        args,
        tables: new Set(result.tables),
        version: 1,
        lastValueJson: JSON.stringify(value),
        generation: gen,
      };
      conn.querySubs.set(subId, sub);
      sendWs(conn.ws, {
        type: "query_data",
        subId,
        value,
        version: sub.version,
      });
    } catch (err) {
      if (!connections.has(conn) || conn.querySubGen.get(subId) !== gen) return;
      conn.querySubs.delete(subId);
      const norm = normalizeFunctionError(err);
      sendQueryError(conn.ws, subId, norm.code, norm.message, norm.details);
    }
  };

  const handleWsRpc = async (
    conn: ConnectedSocket,
    msg: Extract<ClientLiveMessage, { type: "rpc_req" }>,
  ): Promise<void> => {
    const rawId = typeof msg.id === "string" ? msg.id : "";
    const id = rawId.trim();
    const kind = msg.kind;
    const rawPath = typeof msg.path === "string" ? msg.path : "";
    const path = rawPath.trim();

    if (
      !id ||
      rawId.length > 64 ||
      (kind !== "query" && kind !== "mutation" && kind !== "action") ||
      !path ||
      rawPath.length > 256
    ) {
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId.slice(0, 64),
        ok: false,
        code: "invalid",
        message: "rpc_req requires valid id, kind (query|mutation|action), and path.",
        status: 400,
      });
      return;
    }

    if (
      msg.args !== undefined &&
      (typeof msg.args !== "object" || msg.args === null || Array.isArray(msg.args))
    ) {
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId,
        ok: false,
        code: "invalid",
        message: "rpc_req args must be a plain object.",
        status: 400,
      });
      return;
    }

    const args = (msg.args as Record<string, unknown> | undefined) ?? {};
    const { user, expired } = effectiveUser(conn);
    if (expired) {
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId,
        ok: false,
        code: "unauthorized",
        message: "Authentication token expired.",
        status: 401,
      });
      return;
    }

    if (msg.expectedSubject !== undefined && msg.expectedSubject !== (user?.id ?? null)) {
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId,
        ok: false,
        code: "unauthorized",
        message: "Queued function belongs to a different session.",
        status: 401,
      });
      return;
    }

    if (!backend) {
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId,
        ok: false,
        code: "not_found",
        message: "No backend functions loaded.",
        status: 404,
      });
      return;
    }

    if (msg.expectedVersion !== undefined && msg.expectedVersion !== backend.getManifest().version) {
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId,
        ok: false,
        code: "conflict",
        message: "Deployment changed. Reload functions.",
        status: 409,
      });
      return;
    }

    if (msg.idempotencyKey !== undefined && kind !== "mutation") {
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId,
        ok: false,
        code: "invalid",
        message: "Only mutations accept idempotency keys.",
        status: 400,
      });
      return;
    }

    try {
      if (kind === "query") {
        const result = await backend.runQuery(path, args, { user, allowInternal: false });
        if (!connections.has(conn)) return;
        sendWs(conn.ws, {
          type: "rpc_res",
          id: rawId,
          ok: true,
          value: result.value === undefined ? null : result.value,
          tables: result.tables,
          ...(result.reactivity !== undefined ? { reactivity: result.reactivity } : {}),
        });
        return;
      }

      if (kind === "mutation") {
        const result = await executeMutationWithIdempotency(path, args, {
          user,
          allowInternal: false,
          ...(msg.idempotencyKey !== undefined ? { idempotencyKey: msg.idempotencyKey } : {}),
        });
        if (!connections.has(conn)) return;
        sendWs(conn.ws, {
          type: "rpc_res",
          id: rawId,
          ok: true,
          value: result.value === undefined ? null : result.value,
          commitSeq: result.commitSeq,
          ...(result.deduplicated ? { deduplicated: true } : {}),
        });
        return;
      }

      const result = await backend.runAction(path, args, { user, allowInternal: false, hub: conn.hub });
      if (!connections.has(conn)) return;
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId,
        ok: true,
        value: result.value === undefined ? null : result.value,
      });
    } catch (err) {
      if (!connections.has(conn)) return;
      const norm = normalizeFunctionError(err);
      sendWs(conn.ws, {
        type: "rpc_res",
        id: rawId,
        ok: false,
        code: norm.code,
        message: norm.message,
        status: norm.status,
        ...(norm.details !== undefined ? { details: norm.details } : {}),
      });
    }
  };

  const rooms = new Map<string, Set<ConnectedSocket>>();
  const roomKey = (conn: ConnectedSocket, topic: string) => conn.hub + "/" + topic;
  function leaveRoom(conn: ConnectedSocket, topic: string) {
    conn.streamKeys?.delete(topic);
    const key = roomKey(conn, topic);
    const members = rooms.get(key);
    if (members) streams.reset(conn, members, true);
    if (members?.delete(conn) && members.size === 0) rooms.delete(key);
  }
  const streams = new StreamRelay<ConnectedSocket>({
    now: Date.now,
    members: (conn, topic) => rooms.get(roomKey(conn, topic)),
    identity: (conn, topic) => {
      const { user } = effectiveUser(conn);
      if (user && conn.topics.includes(topic) && maySubscribe(topic, user)) return user.id;
    },
    deliver: (conn, bytes) => conn.ws.send(bytes),
    charge: () => {},
  });
  const maxFrameBytes = options.maxPayloadBytes ?? 64 * 1024;
  const handleWsMessage = (conn: ConnectedSocket, raw: string | Uint8Array): void => {
    const byteLength = typeof raw === "string" ? textEncoder.encode(raw).byteLength : raw.byteLength;
    if (byteLength > maxFrameBytes) {
      sendWs(conn.ws, {
        type: "error",
        code: "payload_too_large",
        message: `Frame (${byteLength} bytes) exceeds the ${maxFrameBytes} byte limit.`,
      });
      return;
    }

    if (typeof raw !== "string" && raw[0] === STREAM_FRAME) {
      const error = streams.accept(conn, raw);
      if (error === "close") conn.ws.close(1008, "Stream rate exceeded");
      else if (error) sendWs(conn.ws, { type: "error", code: error, message: "Stream update rejected: " + error });
      return;
    }
    const text = typeof raw === "string" ? raw : textDecoder.decode(raw);
    if (text === "ping") {
      conn.ws.send("pong");
      return;
    }

    let msg: ClientLiveMessage;
    try {
      msg = JSON.parse(text) as ClientLiveMessage;
    } catch {
      sendWs(conn.ws, { type: "error", code: "invalid", message: "Invalid JSON frame." });
      return;
    }

    if (msg.type === "ping") {
      sendWs(conn.ws, { type: "pong", ts: Date.now() });
      return;
    }

    if (msg.type === "auth") {
      if (typeof msg.token !== "string" || msg.token.trim().length === 0) {
        sendWs(conn.ws, {
          type: "auth_error",
          code: "invalid",
          message: "auth message requires a non-empty token string.",
        });
        return;
      }
      try {
        const verified = verifyLocalHs256Jwt(msg.token, credentials.signingSecret);
        conn.user = verified.user;
        conn.expiresAt = verified.expiresAt;

        const revokedTopics: string[] = [];
        const presenceChanged: string[] = [];
        const keptTopics: string[] = [];
        for (const topic of conn.topics) {
          if (maySubscribe(topic, conn.user)) {
            keptTopics.push(topic);
          } else {
            revokedTopics.push(topic);
            if (topic in conn.presence) {
              delete conn.presence[topic];
              presenceChanged.push(topic);
            }
          }
        }
        conn.topics = keptTopics;

        for (const topic of revokedTopics) {
          leaveRoom(conn, topic);
          sendWs(conn.ws, { type: "unsubscribed", topic, reason: "unauthorized" });
        }
        for (const topic of presenceChanged) {
          broadcastPresence(conn.hub, topic);
        }

        for (const topic of keptTopics) {
          if (topic.startsWith(STREAM_PREFIX)) streams.reset(conn, rooms.get(roomKey(conn, topic)), false);
        }
        sendWs(conn.ws, {
          type: "auth_ok",
          user: verified.user,
          expiresAt: verified.expiresAt,
        });

        // Re-evaluate active watched queries under the updated user principal
        for (const sub of [...conn.querySubs.values()]) {
          void evaluateWatchedQuerySub(conn, sub, false);
        }
      } catch (err) {
        const code = err instanceof DurangoLiveError ? err.code : "unauthorized";
        const message = err instanceof Error ? err.message : "Authentication failed.";
        sendWs(conn.ws, { type: "auth_error", code, message });
      }
      return;
    }

    if (msg.type === "subscribe") {
      let topic: string;
      try {
        topic = validateTopic(msg.topic);
      } catch (err) {
        sendWs(conn.ws, {
          type: "error",
          code: "invalid",
          message: err instanceof Error ? err.message : "Invalid topic.",
          topic: msg.topic,
        });
        return;
      }

      const { user, expired } = effectiveUser(conn);
      if (!maySubscribe(topic, user)) {
        sendWs(conn.ws, {
          type: "error",
          code: expired ? "unauthorized" : "forbidden",
          message: expired
            ? `Authentication token expired; send an auth message to refresh before subscribing to ${topic}.`
            : `Not authorized for topic ${topic}.`,
          topic,
        });
        return;
      }

      const streamKey = validStreamKey(msg.streamKey);
      if (!conn.topics.includes(topic)) {
        if (conn.topics.length >= limits.maxTopicsPerSocket) {
          sendWs(conn.ws, {
            type: "error",
            code: "limit_exceeded",
            message: `Too many topic subscriptions (max ${limits.maxTopicsPerSocket}).`,
            topic,
          });
          return;
        }
        if (topic.startsWith(STREAM_PREFIX)) {
          const key = roomKey(conn, topic);
          const members = rooms.get(key) ?? new Set<ConnectedSocket>();
          if (members.size >= STREAM_ROOM) {
            const previous = streamKey && user && [...members].find(peer =>
              peer.user?.id === user.id && peer.streamKeys?.get(topic) === streamKey);
            if (!previous) {
              sendWs(conn.ws, { type: "error", code: "limit_exceeded", message: "Stream room full.", topic });
              return;
            }
            leaveRoom(previous, topic);
            previous.topics = previous.topics.filter(t => t !== topic);
            sendWs(previous.ws, { type: "unsubscribed", topic, reason: "replaced" });
          }
          members.add(conn);
          rooms.set(key, members);
        }
        conn.topics.push(topic);
      }
      if (topic.startsWith(STREAM_PREFIX)) {
        if (streamKey) (conn.streamKeys ??= new Map()).set(topic, streamKey);
        else conn.streamKeys?.delete(topic);
      }
      if (topic.startsWith(SUBSCRIPTION_TOPIC_PREFIX)) {
        reactivity.touch(topic.slice(SUBSCRIPTION_TOPIC_PREFIX.length));
      }

      // Local function data lives in one database even when app sockets are sharded.
      const replayHub = topic.startsWith("__fn:") ? DEFAULT_HUB : conn.hub;
      const latest = storage.latestSeq(replayHub, topic);
      if (typeof msg.since === "number" && Number.isFinite(msg.since) && msg.since >= 0 && latest > msg.since) {
        const earliest = storage.earliestSeq(replayHub, topic);
        if (earliest === null || msg.since < earliest - 1) {
          sendWs(conn.ws, { type: "resync", topic, seq: latest });
        } else {
          const missed = storage.getEventsSince(replayHub, topic, msg.since);
          for (const row of missed) {
            sendWs(conn.ws, {
              type: "event",
              topic,
              seq: row.seq,
              kind: row.kind,
              event: row.event,
              payload: safeParseJson(row.payload, null),
              ts: row.createdAt,
            });
          }
        }
      }

      sendWs(conn.ws, {
        type: "subscribed",
        ...(topic.startsWith(STREAM_PREFIX) ? { streamVersion: streams.negotiate(conn, topic, msg.streamVersion, msg.streamPairs) } : {}),
        topic,
        seq: latest,
        peers: peersForTopic(conn.hub, topic),
      });
      return;
    }

    if (msg.type === "unsubscribe") {
      const topic = msg.topic;
      if (typeof topic !== "string") return;
      leaveRoom(conn, topic);
      const hadPresence = topic in conn.presence;
      conn.topics = conn.topics.filter((t) => t !== topic);
      if (hadPresence) {
        delete conn.presence[topic];
      }
      sendWs(conn.ws, { type: "unsubscribed", topic });
      if (hadPresence) {
        broadcastPresence(conn.hub, topic);
      }
      return;
    }

    if (msg.type === "presence") {
      if (typeof msg.topic === "string" && msg.topic.startsWith(STREAM_PREFIX)) {
        sendWs(conn.ws, { type: "error", code: "invalid", message: "Use binary stream updates for this topic.", topic: msg.topic });
        return;
      }
      let topic: string;
      try {
        topic = validateTopic(msg.topic);
      } catch (err) {
        sendWs(conn.ws, {
          type: "error",
          code: "invalid",
          message: err instanceof Error ? err.message : "Invalid topic.",
          topic: msg.topic,
        });
        return;
      }

      if (!conn.topics.includes(topic)) {
        const { user, expired } = effectiveUser(conn);
        if (!maySubscribe(topic, user)) {
          sendWs(conn.ws, {
            type: "error",
            code: expired ? "unauthorized" : "forbidden",
            message: expired
              ? "Authentication token expired; send an auth message to refresh."
              : `Not authorized for topic ${topic}.`,
            topic,
          });
          return;
        }
        if (conn.topics.length >= limits.maxTopicsPerSocket) {
          sendWs(conn.ws, {
            type: "error",
            code: "limit_exceeded",
            message: `Too many topic subscriptions (max ${limits.maxTopicsPerSocket}).`,
            topic,
          });
          return;
        }
        conn.topics.push(topic);
      }
      if (topic.startsWith(SUBSCRIPTION_TOPIC_PREFIX)) {
        reactivity.touch(topic.slice(SUBSCRIPTION_TOPIC_PREFIX.length));
      }

      const data = msg.data && typeof msg.data === "object" && !Array.isArray(msg.data) ? msg.data : {};
      try {
        serializePayload(data, "presence data", Math.min(512, limits.maxPayloadBytes));
      } catch (err) {
        sendWs(conn.ws, {
          type: "error",
          code: err instanceof DurangoLiveError ? err.code : "invalid",
          message: err instanceof Error ? err.message : "Invalid presence data.",
          topic,
        });
        return;
      }

      conn.presence[topic] = { data, updatedAt: Date.now() };
      broadcastPresence(conn.hub, topic);
      return;
    }

    if (msg.type === "query_subscribe") {
      const subId = typeof msg.subId === "string" ? msg.subId.trim() : "";
      const path = typeof msg.path === "string" ? msg.path.trim() : "";
      if (!subId || subId.length > 64 || !path || path.length > 256) {
        sendQueryError(conn.ws, subId || "", "invalid", "query_subscribe requires valid subId and path.");
        return;
      }
      if (
        msg.args !== undefined &&
        (typeof msg.args !== "object" || msg.args === null || Array.isArray(msg.args))
      ) {
        sendQueryError(conn.ws, subId, "invalid", "query_subscribe args must be a plain object.");
        return;
      }
      const args = (msg.args as Record<string, unknown> | undefined) ?? {};
      void subscribeWatchedQuery(conn, subId, path, args);
      return;
    }

    if (msg.type === "query_unsubscribe") {
      const subId = typeof msg.subId === "string" ? msg.subId.trim() : "";
      if (!subId) return;
      conn.querySubGen.set(subId, (conn.querySubGen.get(subId) ?? 0) + 1);
      conn.querySubs.delete(subId);
      return;
    }

    if (msg.type === "rpc_req") {
      void handleWsRpc(conn, msg);
      return;
    }

    sendWs(conn.ws, { type: "error", code: "invalid", message: "Unknown Live message type." });
  };

  // -------------------------------------------------------------------------
  // Due job & webhook queue background runner
  // -------------------------------------------------------------------------

  let workInFlight = false;

  const dispatchSignedWebhook = async (
    webhookUrl: string,
    eventType: "job.execute" | "queue.batch",
    payload: Record<string, unknown>,
    extraHeaders?: Record<string, string> | null,
  ): Promise<Response> => {
    const body = JSON.stringify(payload);
    const timestampSec = Math.floor(Date.now() / 1000);
    const signature = await signWebhookPayload({
      secret: credentials.signingSecret,
      timestamp: timestampSec,
      rawBody: body,
    });
    const headers: Record<string, string> = {
      ...(extraHeaders ?? {}),
      "content-type": "application/json",
      "x-andromedus-event": eventType,
      "x-andromedus-project": credentials.project,
      "x-durango-live-event": eventType,
      "x-durango-live-project": credentials.project,
      [WEBHOOK_SIGNATURE_HEADER]: signature,
      [WEBHOOK_TIMESTAMP_HEADER]: String(timestampSec),
      [LEGACY_WEBHOOK_SIGNATURE_HEADER]: signature,
      [LEGACY_WEBHOOK_TIMESTAMP_HEADER]: String(timestampSec),
    };
    return fetchImpl(webhookUrl, { method: "POST", headers, body });
  };

  const nextRecurringTime = (job: ScheduledJob, afterMs: number): number | null => {
    if (job.cron) return nextCronTime(job.cron, afterMs);
    if (job.intervalMs !== null) return afterMs + Math.max(MIN_EVERY_INTERVAL_MS, job.intervalMs);
    return null;
  };

  const runDueWork = async (atMs?: number): Promise<{ jobsRan: number; queuesRan: number }> => {
    // Tests may advance the scheduler independently of authentication or global time.
    if (atMs !== undefined && !Number.isSafeInteger(atMs)) throw new Error("Expected an epoch timestamp in milliseconds.");
    const workTime = () => atMs ?? Date.now();
    if (workInFlight) return { jobsRan: 0, queuesRan: 0 };
    workInFlight = true;
    let jobsRan = 0;
    let queuesRan = 0;
    try {
      const now = workTime();
      storage.jobResetStaleRunning(now - STALE_RUNNING_MS, now);
      const dueJobs = storage.jobListDue(now, 10);
      const hubsTouched = new Set<string>();

      for (const row of dueJobs) {
        const attempt = row.attempts + 1;
        const startTs = workTime();
        storage.jobUpdate(row.hub, row.id, { status: "running", attempts: attempt, updatedAt: startTs });
        jobsRan += 1;
        hubsTouched.add(row.hub);

        const job = rowToJob({ ...row, status: "running", attempts: attempt, updatedAt: startTs });
        const customHeaders = row.webhookHeaders
          ? safeParseJson<Record<string, string> | null>(row.webhookHeaders, null)
          : null;

        try {
          if (job.webhookUrl) {
            const res = await dispatchSignedWebhook(
              job.webhookUrl,
              "job.execute",
              {
                type: "job.execute",
                projectId: credentials.projectId,
                projectSlug: credentials.project,
                hub: row.hub,
                job,
                attempt,
                timestamp: startTs,
              },
              customHeaders,
            );
            if (!res.ok) {
              throw new Error(`Job webhook returned HTTP ${res.status}.`);
            }
          } else if (
            backend &&
            job.payload &&
            typeof job.payload === "object" &&
            (job.payload as Record<string, unknown>).__andromedusFn === true &&
            typeof (job.payload as Record<string, unknown>).path === "string"
          ) {
            const fnPayload = job.payload as { path: string; args?: Record<string, unknown> };
            await backend.runScheduledFunction(fnPayload.path, fnPayload.args ?? {});
          }

          const finishTs = workTime();
          const current = storage.jobGet(row.hub, row.id);
          if (!current || current.status === "canceled") continue;
          const nextAt = nextRecurringTime(job, finishTs);
          if (nextAt !== null) {
            storage.jobUpdate(row.hub, row.id, {
              status: "scheduled",
              runAt: nextAt,
              attempts: 0,
              lastError: null,
              updatedAt: finishTs,
            });
          } else {
            storage.jobUpdate(row.hub, row.id, {
              status: "completed",
              lastError: null,
              updatedAt: finishTs,
            });
          }
        } catch (err) {
          const finishTs = workTime();
          const message = err instanceof Error ? err.message : String(err);
          const current = storage.jobGet(row.hub, row.id);
          if (!current || current.status === "canceled") continue;
          if (attempt < job.maxAttempts) {
            const delay = Math.min(MAX_BACKOFF_MS, job.backoffMs * 2 ** (attempt - 1));
            storage.jobUpdate(row.hub, row.id, {
              status: "scheduled",
              runAt: finishTs + delay,
              lastError: message,
              updatedAt: finishTs,
            });
          } else {
            const nextAt = nextRecurringTime(job, finishTs);
            if (nextAt !== null) {
              storage.jobUpdate(row.hub, row.id, {
                status: "scheduled",
                runAt: nextAt,
                attempts: 0,
                lastError: message,
                updatedAt: finishTs,
              });
            } else {
              storage.jobUpdate(row.hub, row.id, {
                status: "failed",
                lastError: message,
                updatedAt: finishTs,
              });
            }
          }
        }
      }

      for (const hub of hubsTouched) {
        storage.jobPruneFinished(hub, RETAINED_FINISHED_JOBS);
      }

      // Process webhook-backed due queue messages
      storage.queueReleaseExpiredLocks(workTime());
      const dueQueueMsgs = storage.queueListDueWithWebhook(workTime(), 20);
      const grouped = new Map<string, StoredQueueMessageRow[]>();
      for (const msg of dueQueueMsgs) {
        const key = `${msg.hub}\0${msg.queue}\0${msg.webhookUrl}`;
        const list = grouped.get(key) ?? [];
        list.push(msg);
        grouped.set(key, list);
      }

      for (const batchRows of grouped.values()) {
        const first = batchRows[0]!;
        const webhookUrl = first.webhookUrl!;
        const lockTs = workTime();
        const lockedUntil = lockTs + DEFAULT_QUEUE_VISIBILITY_TIMEOUT_MS;
        const claimed: Array<StoredQueueMessageRow & { nextAttempts: number }> = [];

        for (const row of batchRows) {
          const nextAttempts = row.attempts + 1;
          if (storage.queueClaimMessage(row.hub, row.id, nextAttempts, lockedUntil, lockTs)) {
            claimed.push({ ...row, nextAttempts });
          }
        }
        if (claimed.length === 0) continue;
        queuesRan += claimed.length;

        const decisions = new Map<string, { action: "ack" | "retry"; delaySeconds?: number }>();
        let batchDecision: { action: "ack" | "retry"; delaySeconds?: number } | null = null;
        let threw = false;
        let thrownError: string | null = null;

        try {
          const res = await dispatchSignedWebhook(webhookUrl, "queue.batch", {
            type: "queue.batch",
            projectId: credentials.projectId,
            projectSlug: credentials.project,
            hub: first.hub,
            queue: first.queue,
            messages: claimed.map((r) => ({
              id: r.id,
              body: safeParseJson(r.body, null),
              attempts: r.nextAttempts,
              timestamp: new Date(r.createdAt).toISOString(),
            })),
            timestamp: lockTs,
          });
          if (!res.ok) {
            throw new Error(`Queue webhook returned HTTP ${res.status}.`);
          }
          const ct = res.headers.get("content-type") ?? "";
          if (ct.includes("application/json")) {
            const parsed = (await res.json().catch(() => null)) as {
              ackAll?: boolean;
              retryAll?: boolean | { delaySeconds?: number };
              ackIds?: string[];
              retryIds?: Array<string | { id: string; delaySeconds?: number }>;
            } | null;
            if (parsed && typeof parsed === "object") {
              if (parsed.ackAll === true) batchDecision = { action: "ack" };
              if (parsed.retryAll === true) batchDecision = { action: "retry" };
              else if (parsed.retryAll && typeof parsed.retryAll === "object") {
                batchDecision = { action: "retry", delaySeconds: parsed.retryAll.delaySeconds };
              }
              if (Array.isArray(parsed.ackIds)) {
                for (const id of parsed.ackIds) decisions.set(id, { action: "ack" });
              }
              if (Array.isArray(parsed.retryIds)) {
                for (const item of parsed.retryIds) {
                  if (typeof item === "string") decisions.set(item, { action: "retry" });
                  else if (item && typeof item === "object" && typeof item.id === "string") {
                    decisions.set(item.id, { action: "retry", delaySeconds: item.delaySeconds });
                  }
                }
              }
            }
          }
        } catch (err) {
          threw = true;
          thrownError = err instanceof Error ? err.message : String(err);
        }

        const finishTs = workTime();
        for (const row of claimed) {
          const ind = decisions.get(row.id);
          const action = ind ? ind.action : batchDecision ? batchDecision.action : threw ? "retry" : "ack";
          const explicitDelay =
            ind?.action === "retry"
              ? ind.delaySeconds
              : batchDecision?.action === "retry"
                ? batchDecision.delaySeconds
                : undefined;

          if (action === "ack") {
            storage.queueAckMessage(row.hub, row.id);
          } else {
            const errorText = thrownError ?? row.lastError ?? "Message explicitly retried.";
            if (row.nextAttempts >= row.maxRetries) {
              storage.queueMoveToDlq(row, row.nextAttempts, errorText, finishTs);
            } else {
              const delayMs =
                typeof explicitDelay === "number" && Number.isFinite(explicitDelay)
                  ? Math.max(0, Math.min(MAX_QUEUE_RETRY_DELAY_SECONDS, explicitDelay)) * 1000
                  : Math.min(
                      MAX_QUEUE_RETRY_DELAY_SECONDS * 1000,
                      DEFAULT_QUEUE_RETRY_DELAY_SECONDS * 1000 * 2 ** (row.nextAttempts - 1),
                    );
              storage.queueRetryMessage(row.hub, row.id, finishTs + Math.floor(delayMs), errorText, finishTs);
            }
          }
        }
      }
      if (backend) {
        jobsRan += await backend.runDueCrons(workTime());
      }
    } finally {
      workInFlight = false;
    }
    return { jobsRan, queuesRan };
  };

  // -------------------------------------------------------------------------
  // Route parser
  // -------------------------------------------------------------------------

  const parseRoute = (pathname: string): { slug: string; subpath: string } | null => {
    const match = /^\/v1\/projects\/([^/]+)(\/.*)?$/.exec(pathname);
    if (match) {
      const slug = safeDecodeURIComponent(match[1]!).trim().toLowerCase();
      const subpath = match[2] && match[2].length > 0 ? match[2] : "/";
      return { slug, subpath };
    }
    return null;
  };

  // -------------------------------------------------------------------------
  // HTTP request handler
  // -------------------------------------------------------------------------

  const handleNormalizedHttp = async (
    method: string,
    url: URL,
    getHdr: (name: string) => string | null,
    getAllHeaders: () => Headers,
    readText: (limit?: number) => Promise<string>,
    readBytes: () => Promise<Uint8Array>,
    res: HttpResponseSink,
  ): Promise<void> => {
    const cors = buildCorsHeaders(getHdr("origin"), allowedOrigins);

    if (method === "OPTIONS") {
      res.send(204, cors);
      return;
    }

    if (url.pathname === "/healthz" && method === "GET") {
      sendJson(
        res,
        200,
        {
          ok: true,
          service: "andromedus-dev",
          mode: "local",
          project: credentials.project,
          ts: Date.now(),
        },
        cors,
      );
      return;
    }

    const route = parseRoute(url.pathname);
    if (!route) {
      sendJson(res, 404, { error: "not_found", message: "Route not found." }, cors);
      return;
    }

    if (route.slug !== credentials.project.toLowerCase()) {
      sendJson(
        res,
        404,
        { error: "not_found", message: `Project ${JSON.stringify(route.slug)} not found (local project is ${JSON.stringify(credentials.project)}).` },
        cors,
      );
      return;
    }

    if (route.subpath === "/ws" && method === "GET") {
      sendJson(
        res,
        426,
        { error: "upgrade_required", message: "Connect to /ws with a WebSocket upgrade." },
        { ...cors, upgrade: "websocket" },
      );
      return;
    }

    // -----------------------------------------------------------------------
    // Phase 2: Public HTTP actions (`ALL /v1/projects/:slug/http/*`)
    // -----------------------------------------------------------------------
    if (route.subpath === "/http" || route.subpath.startsWith("/http/")) {
      if (!backend) {
        sendJson(res, 404, { error: "not_found", message: "No backend HTTP actions loaded." }, cors);
        return;
      }
      const httpPath = route.subpath.slice("/http".length) || "/";
      let user: LiveUser | null = null;
      const bearer = extractBearer(getHdr("authorization") ?? undefined);
      if (bearer && !constantTimeStringEqual(bearer, credentials.secretKey)) {
        try {
          user = verifyLocalHs256Jwt(bearer, credentials.signingSecret).user;
        } catch {
          // Ignore non-Andromedus bearer tokens so third-party webhooks work freely.
        }
      }
      const reqHeaders = getAllHeaders();
      const targetUrl = new URL(httpPath + url.search, url.origin);
      const hasBody = method !== "GET" && method !== "HEAD";
      const bodyBytes = hasBody ? await readBytes() : undefined;
      const webReq = new Request(targetUrl.toString(), {
        method,
        headers: reqHeaders,
        ...(hasBody && bodyBytes && bodyBytes.byteLength > 0 ? { body: Buffer.from(bodyBytes) } : {}),
      });
      const actionRes = await backend.runHttpAction(httpPath, webReq, { user });
      const outHeaders: Record<string, string> = { ...cors };
      actionRes.headers.forEach((value, key) => {
        outHeaders[key.toLowerCase()] = value;
      });
      const resBytes = new Uint8Array(await actionRes.arrayBuffer());
      outHeaders["content-length"] = String(resBytes.byteLength);
      res.send(actionRes.status, outHeaders, resBytes);
      return;
    }

    // -----------------------------------------------------------------------
    // Phase 2: Public/Client or Secret-key RPC (`/fn/query`, `/fn/mutation`, `/fn/action`)
    // -----------------------------------------------------------------------
    if (
      method === "POST" &&
      (route.subpath === "/fn/query" ||
        route.subpath === "/fn/mutation" ||
        route.subpath === "/fn/action" ||
        route.subpath === "/fn/compute")
    ) {
      const explicitSecretHdr =
        getHdr("x-andromedus-key") ?? getHdr("x-durango-live-key");
      const explicitPubHdr =
        getHdr("x-andromedus-publishable-key") ??
        getHdr("x-durango-publishable-key") ??
        url.searchParams.get("publishableKey")?.trim() ??
        null;
      const bearer = extractBearer(getHdr("authorization") ?? undefined);

      let allowInternal = false;
      let authenticated = false;
      let user: LiveUser | null = null;

      if (explicitSecretHdr) {
        if (!constantTimeStringEqual(explicitSecretHdr, credentials.secretKey)) {
          sendJson(res, 401, { error: "unauthorized", message: "Invalid secret key." }, cors);
          return;
        }
        allowInternal = true;
        authenticated = true;
      }

      if (explicitPubHdr) {
        if (!constantTimeStringEqual(explicitPubHdr, credentials.publishableKey)) {
          sendJson(res, 401, { error: "unauthorized", message: "Invalid publishable key." }, cors);
          return;
        }
        authenticated = true;
      }

      if (bearer) {
        if (constantTimeStringEqual(bearer, credentials.secretKey)) {
          allowInternal = true;
          authenticated = true;
        } else if (constantTimeStringEqual(bearer, credentials.publishableKey)) {
          authenticated = true;
        } else {
          try {
            user = verifyLocalHs256Jwt(bearer, credentials.signingSecret).user;
            authenticated = true;
          } catch (err) {
            const message = err instanceof Error ? err.message : "Invalid authentication token.";
            sendJson(res, 401, { error: "unauthorized", message }, cors);
            return;
          }
        }
      }

      if (!authenticated) {
        sendJson(
          res,
          401,
          { error: "unauthorized", message: "Valid publishable key, user token, or secret key required." },
          cors,
        );
        return;
      }

      if (!backend) {
        sendJson(res, 404, { error: "not_found", message: "No backend functions loaded." }, cors);
        return;
      }

      try {
        const maxBodyBytes = Math.max(limits.maxPayloadBytes * 2, 1024 * 1024);
        const body = parseJsonBodyText(await readText(), maxBodyBytes);
        if (route.subpath === "/fn/compute" && compute) {
          const value = await compute.call(body, allowInternal ? null : user?.id ?? null, allowInternal);
          sendJson(res, 200, { value }, cors);
          return;
        }
        const fnPath =
          typeof body.path === "string"
            ? body.path
            : typeof body.function === "string"
              ? body.function
              : "";
        if (!fnPath.trim()) {
          throw new DurangoLiveError("invalid", "Function RPC request requires a non-empty `path` string.");
        }
        const fnArgs = body.args ?? {};

        if (route.subpath === "/fn/query") {
          const result = await backend.runQuery(fnPath, fnArgs, { user, allowInternal });
          sendJson(
            res,
            200,
            { value: result.value, tables: result.tables, reactivity: result.reactivity },
            cors,
          );
          return;
        }
        if (route.subpath === "/fn/mutation") {
          const idempotencyKey = typeof body.idempotencyKey === "string" ? body.idempotencyKey : undefined;
          const result = await executeMutationWithIdempotency(fnPath, fnArgs, {
            user,
            allowInternal,
            ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
          });
          sendJson(
            res,
            200,
            {
              value: result.value,
              invalidatedTables: result.invalidatedTables,
              commitSeq: result.commitSeq,
              deltaCount: result.deltaCount,
              invalidationCount: result.invalidationCount,
              ...(result.deduplicated ? { deduplicated: true } : {}),
            },
            cors,
          );
          return;
        }
        const hub = resolveHubName({
          hub: typeof body.hub === "string" ? body.hub : url.searchParams.get("hub"),
          shardKey: typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey"),
          maxShards: limits.maxShards,
        });
        const result = await backend.runAction(fnPath, fnArgs, { user, allowInternal, hub });
        sendJson(res, 200, { value: result.value }, cors);
        return;
      } catch (err) {
        const norm = normalizeFunctionError(err);
        sendJson(
          res,
          norm.status,
          {
            error: norm.code,
            message: norm.message,
            ...(norm.details !== undefined ? { details: norm.details } : {}),
          },
          cors,
        );
        return;
      }
    }

    // -----------------------------------------------------------------------
    // Phase 4: Token-or-Secret routes (signed upload, signed/public download, workflow callbacks)
    // -----------------------------------------------------------------------
    const providedKey =
      extractBearer(getHdr("authorization") ?? undefined) ??
      getHdr("x-andromedus-key") ??
      getHdr("x-durango-live-key");
    const isSecretAuthed = Boolean(providedKey && constantTimeStringEqual(providedKey, credentials.secretKey));
    const reqProjectBaseUrl = `${url.origin}/v1/projects/${encodeURIComponent(credentials.project)}`;

    try {
      // POST /storage/upload (?token=... OR secret key + raw binary body)
      if (route.subpath === "/storage/upload" && method === "POST") {
        const uploadToken = url.searchParams.get("token")?.trim() || null;
        const headerContentType = getHdr("content-type");
        const bytes = await readBytes();

        let resolvedContentType = headerContentType?.trim() || "application/octet-stream";
        let resolvedAccess: StorageAccess =
          url.searchParams.get("access") === "public"
            ? "public"
            : url.searchParams.get("access") === "signed"
              ? "signed"
              : "private";
        let resolvedMetadata: Record<string, unknown> | undefined;
        let resolvedOwnerId: string | null = url.searchParams.get("ownerId")?.trim() || null;

        if (uploadToken) {
          const claims = verifyDevToken<{
            kind?: string;
            projectId?: string;
            contentType?: string;
            maxBytes?: number;
            access?: StorageAccess;
            metadata?: Record<string, unknown>;
            ownerId?: string;
          }>(uploadToken, credentials.signingSecret);
          if (claims.kind !== "upload" || claims.projectId !== credentials.projectId) {
            throw new DurangoLiveError("unauthorized", "Invalid upload token scope.", { status: 401 });
          }
          if (typeof claims.maxBytes === "number" && bytes.byteLength > claims.maxBytes) {
            throw new DurangoLiveError(
              "payload_too_large",
              `Upload size (${bytes.byteLength} bytes) exceeds signed upload limit (${claims.maxBytes} bytes).`,
              { status: 413 },
            );
          }
          if (claims.contentType) {
            if (
              headerContentType &&
              headerContentType.trim().length > 0 &&
              normalizeMediaType(headerContentType) !== normalizeMediaType(claims.contentType)
            ) {
              throw new DurangoLiveError(
                "invalid",
                `Upload Content-Type ${JSON.stringify(headerContentType)} does not match signed Content-Type ${JSON.stringify(claims.contentType)}.`,
              );
            }
            resolvedContentType = claims.contentType;
          }
          if (claims.access) resolvedAccess = claims.access;
          if (claims.metadata) resolvedMetadata = claims.metadata;
          if (claims.ownerId) resolvedOwnerId = claims.ownerId;
        } else if (!isSecretAuthed) {
          throw new DurangoLiveError("unauthorized", "Signed upload token or server API key required.", {
            status: 401,
          });
        } else {
          const raw = getHdr("x-andromedus-metadata");
          if (raw !== null) {
            const metadata = parseUploadMetadata(raw);
            if (!metadata) throw new DurangoLiveError("invalid", "Upload metadata must be a JSON object.");
            resolvedMetadata = metadata;
          }
        }

        const stored = storage.storagePutFile({
          bytes,
          contentType: resolvedContentType,
          access: resolvedAccess,
          metadata: resolvedMetadata,
          ownerId: resolvedOwnerId,
          maxStorageBytes,
        });
        sendJson(res, 200, stored, cors);
        return;
      }

      // GET /storage/files/:id (?token=... OR secret key OR public access)
      const publicStorageFileMatch = /^\/storage\/files\/([^/]+)$/.exec(route.subpath);
      if (publicStorageFileMatch && method === "GET") {
        const storageId = safeDecodeURIComponent(publicStorageFileMatch[1]!);
        const downloadToken = url.searchParams.get("token")?.trim() || null;

        let tokenVerified = false;
        if (downloadToken) {
          const claims = verifyDevToken<{
            kind?: string;
            projectId?: string;
            storageId?: string;
          }>(downloadToken, credentials.signingSecret);
          if (
            claims.kind !== "download" ||
            claims.projectId !== credentials.projectId ||
            claims.storageId !== storageId
          ) {
            throw new DurangoLiveError("unauthorized", "Download token does not match requested file.", {
              status: 401,
            });
          }
          tokenVerified = true;
        }

        const found = storage.storageGetFile(storageId);
        if (!found) {
          throw new DurangoLiveError("not_found", `Storage file ${JSON.stringify(storageId)} not found.`, {
            status: 404,
          });
        }

        if (!isSecretAuthed && !tokenVerified && found.metadata.access !== "public") {
          throw new DurangoLiveError("unauthorized", "Signed download token or server API key required.", {
            status: 401,
          });
        }

        res.send(200, { ...cors, ...storageDownloadHeaders(found.metadata) }, found.bytes);
        return;
      }

      // POST /workflows/:id/callback/:stepName (?token=... / X-Andromedus-Callback-Token / Bearer OR secret key)
      const wfCallbackMatch = /^\/workflows\/([^/]+)\/callback\/([^/]+)$/.exec(route.subpath);
      if (wfCallbackMatch && method === "POST") {
        const workflowId = safeDecodeURIComponent(wfCallbackMatch[1]!);
        const stepName = safeDecodeURIComponent(wfCallbackMatch[2]!);
        const maxBodyBytes = Math.max(limits.maxPayloadBytes * 2, 1024 * 1024);
        const cbBody = parseJsonBodyText(await readText(), maxBodyBytes);
        const callbackToken =
          url.searchParams.get("token")?.trim() ||
          getHdr("x-andromedus-callback-token") ||
          (typeof cbBody.token === "string" && cbBody.token.trim() ? cbBody.token.trim() : null) ||
          (!isSecretAuthed ? extractBearer(getHdr("authorization") ?? undefined) : null);

        const detail = completeWorkflowCallback(workflowId, stepName, {
          token: callbackToken,
          isSecretAuthed,
          ok: cbBody.ok !== false,
          output: cbBody.output,
          error: typeof cbBody.error === "string" ? cbBody.error : undefined,
          nonRetryable: Boolean(cbBody.nonRetryable),
        });
        sendJson(res, 200, detail, cors);
        return;
      }
    } catch (err) {
      if (err instanceof DurangoLiveError) {
        sendJson(
          res,
          err.status || 400,
          {
            error: err.code,
            message: err.message,
            ...(err.details !== undefined ? { details: err.details } : {}),
          },
          cors,
        );
        return;
      }
      const message = err instanceof Error ? err.message : "Request failed.";
      sendJson(res, 400, { error: "invalid", message }, cors);
      return;
    }

    // Server HTTP API authentication
    if (!isSecretAuthed) {
      sendJson(res, 401, { error: "unauthorized", message: "Valid server or admin API key required." }, cors);
      return;
    }

    try {
      const resolveFromQuery = () =>
        resolveHubName({
          hub: url.searchParams.get("hub"),
          shardKey: url.searchParams.get("shardKey"),
          maxShards: limits.maxShards,
        });

      const resolveFromBody = (body: Record<string, unknown>) =>
        resolveHubName({
          hub: typeof body.hub === "string" ? body.hub : url.searchParams.get("hub"),
          shardKey: typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey"),
          maxShards: limits.maxShards,
        });

      // GET /stats
      if (route.subpath === "/stats" && method === "GET") {
        const hub = resolveFromQuery();
        const topics: Record<string, number> = {};
        let connCount = 0;
        for (const conn of connections) {
          if (conn.hub !== hub) continue;
          connCount += 1;
          for (const t of conn.topics) {
            topics[t] = (topics[t] ?? 0) + 1;
          }
        }
        const now = Date.now();
        const stats: ProjectHubStats = {
          projectId: credentials.projectId,
          projectSlug: credentials.project,
          hub,
          connections: connCount,
          subscribedTopics: Object.keys(topics).length,
          topics,
          stateEntries: storage.kvCount(hub, now),
          pendingJobs: storage.jobCountPending(hub),
          pendingQueueMessages: storage.queueCountPending(hub),
          deadLetterMessages: storage.queueCountDlq(hub),
          activeWorkflows: storage.workflowCountActive(hub),
          limits: { ...limits },
        };
        sendJson(res, 200, stats, cors);
        return;
      }

      // GET /presence
      if (route.subpath === "/presence" && method === "GET") {
        const topic = validateTopic(url.searchParams.get("topic") ?? "");
        const hub = resolveFromQuery();
        sendJson(res, 200, { peers: peersForTopic(hub, topic) }, cors);
        return;
      }

      // Phase 2 secret-key GET routes: manifest, logs, schema, export
      if ((route.subpath === "/fn/manifest" || route.subpath === "/manifest") && method === "GET") {
        if (backend) {
          sendJson(res, 200, backend.getManifest(), cors);
          return;
        }
        const stored = storage.appGetManifest();
        sendJson(
          res,
          200,
          stored.manifest ?? {
            version: stored.version ?? "0",
            reloadedAt: stored.updatedAt ?? 0,
            functionsDir: null,
            hasSchema: storage.appGetSchema().snapshot !== null,
            tables: storage.appGetSchema().tables.map((t) => t.name),
            queries: [],
            mutations: [],
            actions: [],
            httpRoutes: [],
            crons: [],
            queues: [],
            workflows: [],
            errors: [],
          },
          cors,
        );
        return;
      }

      if (route.subpath === "/fn/logs" && method === "GET") {
        const limitRaw = url.searchParams.get("limit");
        const kindRaw = url.searchParams.get("kind");
        const pathRaw = url.searchParams.get("path");
        const errorsRaw = url.searchParams.get("errors");
        const statusRaw = url.searchParams.get("status");
        const levelRaw = url.searchParams.get("level");
        const onlyErrors =
          errorsRaw === "true" ||
          errorsRaw === "1" ||
          statusRaw === "error" ||
          levelRaw === "error";
        const filter: BackendLogsFilter = {
          ...(limitRaw && Number.isFinite(Number(limitRaw)) ? { limit: Number(limitRaw) } : {}),
          ...(kindRaw ? { kind: kindRaw as BackendLogsFilter["kind"] } : {}),
          ...(pathRaw ? { path: pathRaw } : {}),
          ...(onlyErrors ? { onlyErrors: true } : {}),
        };
        sendJson(res, 200, { logs: backend ? backend.getLogs(filter) : [] }, cors);
        return;
      }

      if (route.subpath === "/schema" && method === "GET") {
        sendJson(res, 200, storage.appGetSchema(), cors);
        return;
      }

      if (route.subpath === "/export" && method === "GET") {
        sendJson(res, 200, storage.exportSnapshot(), cors);
        return;
      }

      // Phase 3 secret-key GET routes: cdc/status, reactivity/stats
      if (route.subpath === "/cdc/status" && method === "GET") {
        reactivity.pruneExpired();
        const status = storage.appGetChangeLogStatus();
        sendJson(
          res,
          200,
          {
            latestSeq: status.latestSeq,
            cursors: status.cursors,
            reactivity: reactivity.getStats(),
          },
          cors,
        );
        return;
      }

      if (route.subpath === "/reactivity/stats" && method === "GET") {
        reactivity.pruneExpired();
        sendJson(res, 200, reactivity.getStats(), cors);
        return;
      }

      // Phase 4 secret-key GET routes: schema/history, snapshots, storage/files, storage/files/:id/metadata
      if (route.subpath === "/schema/history" && method === "GET") {
        const limitRaw = url.searchParams.get("limit");
        const limit = limitRaw && Number.isFinite(Number(limitRaw)) ? Number(limitRaw) : undefined;
        sendJson(res, 200, { history: storage.appGetSchemaHistory(limit) }, cors);
        return;
      }

      if (route.subpath === "/snapshots" && method === "GET") {
        const limitRaw = url.searchParams.get("limit");
        const limit = limitRaw && Number.isFinite(Number(limitRaw)) ? Number(limitRaw) : undefined;
        sendJson(res, 200, { snapshots: storage.appListSnapshots(limit) }, cors);
        return;
      }

      if (route.subpath === "/storage/files" && method === "GET") {
        const limitRaw = url.searchParams.get("limit");
        const limit = limitRaw && Number.isFinite(Number(limitRaw)) ? Number(limitRaw) : undefined;
        const prefix = url.searchParams.get("prefix") ?? undefined;
        sendJson(
          res,
          200,
          {
            files: storage.storageListFiles({ limit, prefix }),
            usedBytes: storage.storageTotalBytes(),
            maxStorageBytes,
          },
          cors,
        );
        return;
      }

      const storageMetaMatch = /^\/storage\/files\/([^/]+)\/metadata$/.exec(route.subpath);
      if (storageMetaMatch && method === "GET") {
        const storageId = safeDecodeURIComponent(storageMetaMatch[1]!);
        const meta = storage.storageGetMetadata(storageId);
        if (!meta) {
          throw new DurangoLiveError("not_found", `Storage file ${JSON.stringify(storageId)} not found.`, {
            status: 404,
          });
        }
        sendJson(res, 200, meta, cors);
        return;
      }

      // Phase 4 secret-key PUT route: multipart part upload
      const mpPartMatch = /^\/storage\/multipart\/([^/]+)\/part\/(\d+)$/.exec(route.subpath);
      if (mpPartMatch && method === "PUT") {
        const uploadId = safeDecodeURIComponent(mpPartMatch[1]!);
        const partNumber = Number(mpPartMatch[2]);
        const bytes = await readBytes();
        const partResult = storage.storageUploadPart(uploadId, partNumber, bytes, maxStorageBytes);
        sendJson(res, 200, { uploadId, ...partResult }, cors);
        return;
      }

      // Phase 4 secret-key DELETE routes: storage file & multipart abort
      const storageDeleteMatch = /^\/storage\/files\/([^/]+)$/.exec(route.subpath);
      if (storageDeleteMatch && method === "DELETE") {
        const storageId = safeDecodeURIComponent(storageDeleteMatch[1]!);
        const deleted = storage.storageDeleteFile(storageId);
        sendJson(res, 200, { deleted, storageId }, cors);
        return;
      }

      const mpAbortMatch = /^\/storage\/multipart\/([^/]+)$/.exec(route.subpath);
      if (mpAbortMatch && method === "DELETE") {
        const uploadId = safeDecodeURIComponent(mpAbortMatch[1]!);
        const aborted = storage.storageAbortMultipart(uploadId);
        sendJson(res, 200, { aborted, uploadId }, cors);
        return;
      }

      if (method !== "POST") {
        sendJson(res, 404, { error: "not_found", message: "Unknown Andromedus API route." }, cors);
        return;
      }

      // A valid 1 MiB document also needs space for the change envelope.
      const maxBodyBytes = route.subpath === "/docs/change"
        ? DOC_MAX_MESSAGE_BYTES : Math.max(limits.maxPayloadBytes * 2, 1024 * 1024);
      const body = parseJsonBodyText(await readText(maxBodyBytes), maxBodyBytes);

      // Phase 2 secret-key POST routes: manifest, schema/apply, db/query, db/mutate
      if (route.subpath === "/manifest") {
        const manifestObj =
          body.manifest && typeof body.manifest === "object" && !Array.isArray(body.manifest)
            ? (body.manifest as Record<string, unknown>)
            : body;
        const version = typeof body.version === "string" ? body.version : undefined;
        const saved = storage.appSetManifest(manifestObj, version);
        sendJson(res, 200, { ok: true, ...saved }, cors);
        return;
      }

      if (route.subpath === "/schema/apply") {
        const rawSnapshot =
          body.snapshot && typeof body.snapshot === "object" && !Array.isArray(body.snapshot)
            ? (body.snapshot as Record<string, unknown>)
            : body;
        if (!rawSnapshot.tables || typeof rawSnapshot.tables !== "object") {
          throw new DurangoLiveError("invalid", "schema/apply requires a valid SchemaSnapshot with a `tables` object or array.");
        }
        let tablesMap: SchemaSnapshot["tables"];
        if (Array.isArray(rawSnapshot.tables)) {
          tablesMap = {};
          for (const item of rawSnapshot.tables) {
            if (!item || typeof item !== "object" || typeof (item as { name?: unknown }).name !== "string") {
              throw new DurangoLiveError("invalid", "Every table entry in `tables` must be an object with a string `name`.");
            }
            const t = item as SchemaSnapshot["tables"][string];
            tablesMap[t.name] = {
              name: t.name,
              columns: Array.isArray(t.columns) ? t.columns : [],
              indexes: Array.isArray(t.indexes) ? t.indexes : [],
              searchIndexes: Array.isArray(t.searchIndexes) ? t.searchIndexes : [],
              vectorIndexes: Array.isArray(t.vectorIndexes) ? t.vectorIndexes : [],
            };
          }
        } else {
          tablesMap = rawSnapshot.tables as SchemaSnapshot["tables"];
        }
        const expectedVersion =
          body.expectedVersion !== undefined ? (body.expectedVersion as number) : undefined;
        const allowBreaking = Boolean(body.allowBreaking);
        const applied = storage.appApplySchema(
          {
            version: 1,
            tables: tablesMap,
          },
          {
            ...(expectedVersion !== undefined ? { expectedVersion } : {}),
            ...(allowBreaking ? { allowBreaking: true } : {}),
          },
        );
        sendJson(res, 200, applied, cors);
        return;
      }

      // Phase 4: Snapshots create & restore
      if (route.subpath === "/snapshots/create") {
        const label = typeof body.label === "string" ? body.label : undefined;
        sendJson(res, 200, storage.appCreateSnapshot(label), cors);
        return;
      }

      const snapshotRestoreMatch = /^\/snapshots\/([^/]+)\/restore$/.exec(route.subpath);
      if (snapshotRestoreMatch || route.subpath === "/snapshots/restore") {
        const snapshotId = snapshotRestoreMatch
          ? safeDecodeURIComponent(snapshotRestoreMatch[1]!)
          : typeof body.snapshotId === "string"
            ? body.snapshotId
            : "";
        const restored = storage.appRestoreSnapshot(snapshotId);

        reactivity.pruneExpired();
        const invalidatedTopics = new Set<string>();
        for (const table of restored.restoredTables) {
          for (const sub of reactivity.getSubscriptionsForTable(table)) {
            if (!invalidatedTopics.has(sub.subscriptionTopic)) {
              invalidatedTopics.add(sub.subscriptionTopic);
              invalidateInHub(DEFAULT_HUB, [sub.subscriptionTopic]);
            }
          }
        }
        if (restored.restoredTables.length > 0) {
          invalidateInHub(
            DEFAULT_HUB,
            restored.restoredTables.map((t) => `${TABLE_TOPIC_PREFIX}${t}`),
          );
          await pushWatchedQueries(new Set(restored.restoredTables));
        }

        sendJson(
          res,
          200,
          {
            ok: restored.ok,
            snapshotId: restored.snapshotId,
            restoredTables: restored.restoredTables,
            restoredRows: restored.restoredRows,
            schemaVersion: restored.schemaVersion,
          },
          cors,
        );
        return;
      }

      // Phase 4: Unified Full-Text & Vector Search
      if (route.subpath === "/db/search") {
        if (typeof body.table !== "string" || !body.table.trim()) {
          throw new DurangoLiveError("invalid", "db/search requires a non-empty `table` string.");
        }
        if (typeof body.indexName !== "string" || !body.indexName.trim()) {
          throw new DurangoLiveError("invalid", "db/search requires a non-empty `indexName` string.");
        }
        if (typeof body.query !== "string") {
          throw new DurangoLiveError("invalid", "db/search requires a `query` string.");
        }
        const searchRes = storage.appSearch(body.table.trim(), {
          indexName: body.indexName.trim(),
          ...(typeof body.searchField === "string" ? { searchField: body.searchField } : {}),
          query: body.query,
          ...(body.filter && typeof body.filter === "object" && !Array.isArray(body.filter)
            ? { filter: body.filter as Record<string, unknown> }
            : {}),
          ...(typeof body.limit === "number" ? { limit: body.limit } : {}),
        });
        sendJson(res, 200, searchRes, cors);
        return;
      }

      if (route.subpath === "/db/vector-search") {
        if (typeof body.table !== "string" || !body.table.trim()) {
          throw new DurangoLiveError("invalid", "db/vector-search requires a non-empty `table` string.");
        }
        if (typeof body.indexName !== "string" || !body.indexName.trim()) {
          throw new DurangoLiveError("invalid", "db/vector-search requires a non-empty `indexName` string.");
        }
        if (!Array.isArray(body.vector)) {
          throw new DurangoLiveError("invalid", "db/vector-search requires a numeric `vector` array.");
        }
        const hits = storage.appVectorSearch(body.table.trim(), {
          indexName: body.indexName.trim(),
          vector: body.vector as number[],
          ...(typeof body.limit === "number" ? { limit: body.limit } : {}),
          ...(body.filter && typeof body.filter === "object" && !Array.isArray(body.filter)
            ? { filter: body.filter as Record<string, unknown> }
            : {}),
          ...(typeof body.metric === "string" ? { metric: body.metric as VectorMetric } : {}),
          ...(typeof body.minScore === "number" ? { minScore: body.minScore } : {}),
        });
        sendJson(res, 200, { hits }, cors);
        return;
      }

      // Phase 4: Secret-key Storage POST routes
      if (route.subpath === "/storage/upload-url") {
        const result = generateSignedUploadUrl(
          {
            contentType: typeof body.contentType === "string" ? body.contentType : undefined,
            maxBytes: typeof body.maxBytes === "number" ? body.maxBytes : undefined,
            access: typeof body.access === "string" ? (body.access as StorageAccess) : undefined,
            metadata:
              body.metadata && typeof body.metadata === "object" && !Array.isArray(body.metadata)
                ? (body.metadata as Record<string, unknown>)
                : undefined,
            ownerId: typeof body.ownerId === "string" ? body.ownerId : undefined,
            expiresInSeconds:
              typeof body.expiresInSeconds === "number" ? body.expiresInSeconds : undefined,
          },
          reqProjectBaseUrl,
        );
        sendJson(res, 200, result, cors);
        return;
      }

      const storageUrlMatch = /^\/storage\/files\/([^/]+)\/url$/.exec(route.subpath);
      if (storageUrlMatch) {
        const storageId = safeDecodeURIComponent(storageUrlMatch[1]!);
        const result = generateSignedDownloadUrl(
          storageId,
          typeof body.expiresInSeconds === "number" ? body.expiresInSeconds : undefined,
          reqProjectBaseUrl,
        );
        sendJson(res, 200, result, cors);
        return;
      }

      if (route.subpath === "/storage/multipart/create") {
        const used = storage.storageTotalBytes();
        if (used >= maxStorageBytes) {
          throw new DurangoLiveError(
            "limit_exceeded",
            `Project storage quota exceeded (${used} bytes >= max ${maxStorageBytes} bytes).`,
            { status: 429 },
          );
        }
        const access: StorageAccess =
          body.access === "public" || body.access === "signed" || body.access === "private"
            ? body.access
            : "private";
        const created = storage.storageCreateMultipart({
          contentType: typeof body.contentType === "string" ? body.contentType : "application/octet-stream",
          access,
          metadata:
            body.metadata && typeof body.metadata === "object" && !Array.isArray(body.metadata)
              ? (body.metadata as Record<string, unknown>)
              : undefined,
          ownerId: typeof body.ownerId === "string" ? body.ownerId : null,
          expiresAt: Date.now() + 24 * 60 * 60 * 1000,
        });
        sendJson(res, 200, { ...created, access }, cors);
        return;
      }

      const mpCompleteMatch = /^\/storage\/multipart\/([^/]+)\/complete$/.exec(route.subpath);
      if (mpCompleteMatch) {
        const uploadId = safeDecodeURIComponent(mpCompleteMatch[1]!);
        const parts = Array.isArray(body.parts)
          ? (body.parts as Array<{ partNumber: number; etag: string }>)
          : [];
        const stored = storage.storageCompleteMultipart(uploadId, parts, maxStorageBytes);
        sendJson(res, 200, stored, cors);
        return;
      }

      // Phase 4: Heavy-compute workflow external dispatch
      const wfDispatchMatch = /^\/workflows\/([^/]+)\/dispatch-external$/.exec(route.subpath);
      if (wfDispatchMatch) {
        const workflowId = safeDecodeURIComponent(wfDispatchMatch[1]!);
        const dispatched = await dispatchExternalWorkflowStep(
          workflowId,
          {
            stepName: typeof body.stepName === "string" ? body.stepName : "",
            url: typeof body.url === "string" ? body.url : "",
            payload: body.payload,
            headers:
              body.headers && typeof body.headers === "object" && !Array.isArray(body.headers)
                ? (body.headers as Record<string, string>)
                : undefined,
            timeoutMs: typeof body.timeoutMs === "number" ? body.timeoutMs : undefined,
            maxRetries: typeof body.maxRetries === "number" ? body.maxRetries : undefined,
          },
          reqProjectBaseUrl,
        );
        sendJson(res, 200, dispatched, cors);
        return;
      }

      if (route.subpath === "/db/query") {
        if (typeof body.sql === "string") {
          const params = Array.isArray(body.params) ? body.params : [];
          const result = storage.appSqlQuery(body.sql, params);
          sendJson(res, 200, result, cors);
          return;
        }
        if (typeof body.table === "string") {
          const plan: AppQueryPlan = {
            ...(body.index && typeof body.index === "object" ? { index: body.index as AppQueryPlan["index"] } : {}),
            ...(body.filter && typeof body.filter === "object" ? { filter: body.filter as AppQueryPlan["filter"] } : {}),
            ...(body.where && typeof body.where === "object" ? { where: body.where as Record<string, unknown> } : {}),
            ...(body.order && typeof body.order === "object" ? { order: body.order as AppQueryPlan["order"] } : {}),
            ...(typeof body.limit === "number" ? { limit: body.limit } : {}),
            ...(typeof body.cursor === "string" || body.cursor === null ? { cursor: body.cursor } : {}),
          };
          const result = storage.appQuery(body.table, plan);
          sendJson(res, 200, result, cors);
          return;
        }
        throw new DurangoLiveError("invalid", "db/query requires either `sql` or `table`.");
      }

      if (route.subpath === "/db/mutate") {
        const hasStatements = Array.isArray(body.statements);
        if (typeof body.sql !== "string" && !hasStatements) {
          throw new DurangoLiveError("invalid", "db/mutate requires a `sql` string or `statements` array.");
        }
        const explicitChanges: RowChange[] | null =
          body.changes !== undefined ? validateRowChanges(body.changes) : null;

        let commitSeq = 0;
        let mutatedTables: string[] = [];
        let responsePayload: Record<string, unknown>;

        if (typeof body.sql === "string") {
          const params = Array.isArray(body.params) ? body.params : [];
          const sqlText = body.sql;
          const result = await storage.appRunInTransaction(() => {
            const mutated = storage.appSqlMutate(sqlText, params);
            if (explicitChanges && explicitChanges.length > 0) {
              commitSeq = storage.appRecordChanges(explicitChanges, { source: "db_mutate" }).commitSeq;
            } else {
              commitSeq = storage.appGetChangeLogStatus().latestSeq;
            }
            return mutated;
          });
          mutatedTables = result.mutatedTables;
          responsePayload = { ...result };
        } else {
          const statements = body.statements as Array<{ sql: string; params?: unknown[] }>;
          if (statements.length === 0) {
            throw new DurangoLiveError("invalid", "db/mutate requires a non-empty statements array.");
          }
          const stmtResults: Array<{ rows: Record<string, unknown>[]; tables: string[]; changes: number }> = [];
          const touched = new Set<string>();
          let totalChanges = 0;
          await storage.appRunInTransaction(() => {
            for (const stmt of statements) {
              if (!stmt || typeof stmt !== "object" || typeof stmt.sql !== "string") {
                throw new DurangoLiveError("invalid", "Every statement entry must have a `sql` string.");
              }
              const params = Array.isArray(stmt.params) ? stmt.params : [];
              const resItem = storage.appSqlMutate(stmt.sql, params);
              stmtResults.push({
                rows: resItem.rows,
                tables: resItem.mutatedTables,
                changes: resItem.changes,
              });
              totalChanges += resItem.changes;
              for (const t of resItem.mutatedTables) touched.add(t);
            }
            if (explicitChanges && explicitChanges.length > 0) {
              commitSeq = storage.appRecordChanges(explicitChanges, { source: "db_mutate" }).commitSeq;
            } else {
              commitSeq = storage.appGetChangeLogStatus().latestSeq;
            }
          });
          mutatedTables = [...touched].sort();
          responsePayload = {
            results: stmtResults,
            changes: totalChanges,
            mutatedTables,
            invalidatedTables: mutatedTables,
          };
        }

        // Dispatch fine-grained reactivity & legacy table invalidations
        reactivity.pruneExpired();
        let matchedSubscriptions = 0;
        let deltaCount = 0;
        let invalidationCount = 0;
        const alreadyInvalidatedTopics = new Set<string>();
        const coveredChangeTables = new Set<string>();

        if (explicitChanges && explicitChanges.length > 0) {
          for (const c of explicitChanges) coveredChangeTables.add(c.table);
          const plan = reactivity.matchChanges(explicitChanges, commitSeq);
          matchedSubscriptions += plan.matchedSubscriptionIds.length;
          deltaCount += plan.deltas.length;
          invalidationCount += plan.invalidations.length;
          for (const delta of plan.deltas) {
            publishToHub(DEFAULT_HUB, delta.topic, ROW_DIFF_EVENT, delta.payload);
          }
          for (const topic of plan.invalidations) {
            if (!alreadyInvalidatedTopics.has(topic)) {
              alreadyInvalidatedTopics.add(topic);
              invalidateInHub(DEFAULT_HUB, [topic]);
            }
          }
        }

        const extraInvalidateTables = Array.isArray(body.invalidateTables)
          ? (body.invalidateTables as unknown[]).filter((t): t is string => typeof t === "string" && t.trim().length > 0)
          : [];
        const allTouchedTables = new Set<string>([...mutatedTables, ...coveredChangeTables, ...extraInvalidateTables]);

        // Conservatively invalidate reactive subscriptions on tables mutated without explicit RowChange images
        for (const table of [...mutatedTables, ...extraInvalidateTables]) {
          if (coveredChangeTables.has(table)) continue;
          for (const sub of reactivity.getSubscriptionsForTable(table)) {
            if (!alreadyInvalidatedTopics.has(sub.subscriptionTopic)) {
              alreadyInvalidatedTopics.add(sub.subscriptionTopic);
              invalidateInHub(DEFAULT_HUB, [sub.subscriptionTopic]);
              invalidationCount += 1;
              matchedSubscriptions += 1;
            }
          }
        }

        const sortedTouchedTables = [...allTouchedTables].sort();
        if (sortedTouchedTables.length > 0) {
          invalidateInHub(
            DEFAULT_HUB,
            sortedTouchedTables.map((t) => `${TABLE_TOPIC_PREFIX}${t}`),
          );
          await pushWatchedQueries(allTouchedTables);
        }

        sendJson(
          res,
          200,
          {
            ...responsePayload,
            commitSeq,
            matchedSubscriptions,
            deltaCount,
            invalidationCount,
          },
          cors,
        );
        return;
      }

      // Phase 3 secret-key POST routes: cdc/ingest, reactivity/subscribe, reactivity/unsubscribe
      if (route.subpath === "/cdc/ingest") {
        const cdcResult = await ingestCdcChanges({
          storage,
          reactivity,
          liveBridge,
          input: {
            changes: body.changes,
            source: body.source,
            cursor: body.cursor,
            idempotencyKey: body.idempotencyKey,
          },
        });
        sendJson(res, 200, cdcResult, cors);
        return;
      }

      if (route.subpath === "/reactivity/subscribe") {
        const rawReadSet = Array.isArray(body.readSet)
          ? body.readSet
          : Array.isArray(body.dependencies)
            ? body.dependencies
            : null;
        if (!rawReadSet) {
          throw new DurangoLiveError("invalid", "reactivity/subscribe requires a `readSet` (or `dependencies`) array.");
        }
        const fnPath =
          typeof body.fnPath === "string" && body.fnPath.trim().length > 0
            ? body.fnPath.trim()
            : typeof body.functionName === "string" && body.functionName.trim().length > 0
              ? body.functionName.trim()
              : typeof body.subscriptionId === "string" && body.subscriptionId.trim().length > 0
                ? body.subscriptionId.trim()
                : "custom:query";
        const argsKey =
          typeof body.argsKey === "string"
            ? body.argsKey
            : typeof body.argsHash === "string"
              ? body.argsHash
              : canonicalizeArgsKey(body.args ?? {});

        const rawMode = body.mode;
        const validModes = new Set<ReactivityMode>([
          "row_single",
          "row_list",
          "row_first",
          "row_paginated",
          "invalidate",
        ]);
        let mode: ReactivityMode = "invalidate";
        if (rawMode !== undefined) {
          if (typeof rawMode !== "string" || !validModes.has(rawMode as ReactivityMode)) {
            throw new DurangoLiveError("invalid", `Invalid reactivity mode ${JSON.stringify(rawMode)}.`);
          }
          mode = rawMode as ReactivityMode;
        }

        let order: QueryOrder | undefined;
        if (body.order && typeof body.order === "object" && !Array.isArray(body.order)) {
          const o = body.order as { field?: unknown; direction?: unknown };
          if (
            typeof o.field === "string" &&
            (o.direction === "asc" || o.direction === "desc")
          ) {
            order = { field: o.field, direction: o.direction };
          }
        } else if (body.order === "asc" || body.order === "desc") {
          order = {
            field: typeof body.orderBy === "string" && body.orderBy.length > 0 ? body.orderBy : "_creationTime",
            direction: body.order,
          };
        }

        const input: RegisterSubscriptionInput = {
          fnPath,
          argsKey,
          readSet: rawReadSet as ReadDependency[],
          mode,
          ...(typeof body.table === "string" && body.table.trim() ? { table: body.table.trim() } : {}),
          ...(order !== undefined ? { order } : {}),
          ...(typeof body.limit === "number" && Number.isFinite(body.limit) ? { limit: Math.floor(body.limit) } : {}),
          ...(typeof body.resultCount === "number" && Number.isFinite(body.resultCount)
            ? { resultCount: Math.floor(body.resultCount) }
            : {}),
          ...(typeof body.isDone === "boolean" ? { isDone: body.isDone } : {}),
          ...(typeof body.firstRowId === "string" || body.firstRowId === null
            ? { firstRowId: body.firstRowId }
            : {}),
          ...(typeof body.ttlMs === "number" && Number.isFinite(body.ttlMs) && body.ttlMs > 0
            ? { ttlMs: Math.floor(body.ttlMs) }
            : {}),
        };
        const spec = reactivity.register(input);
        sendJson(res, 200, spec, cors);
        return;
      }

      if (route.subpath === "/reactivity/unsubscribe") {
        const subscriptionId = typeof body.subscriptionId === "string" ? body.subscriptionId.trim() : "";
        if (!subscriptionId) {
          throw new DurangoLiveError("invalid", "reactivity/unsubscribe requires a non-empty subscriptionId.");
        }
        const removed = reactivity.unregister(subscriptionId);
        sendJson(res, 200, { removed, subscriptionId }, cors);
        return;
      }

      // POST /docs/get|change|delete|list: live documents
      const documentAction = /^\/docs\/(get|change|delete|list)$/.exec(route.subpath)?.[1];
      if (documentAction) {
        sendJson(res, 200, docs.request(documentAction, body), cors);
        return;
      }

      // POST /tokens: client tokens granting topics (same contract as the hosted runtime)
      if (route.subpath === "/tokens") {
        sendJson(res, 200, mintLocalClientToken(body, credentials.signingSecret), cors);
        return;
      }

      // POST /publish
      if (route.subpath === "/publish") {
        const hub = resolveFromBody(body);
        const result = publishToHub(hub, body.topic as string, body.event as string, body.payload ?? null, {
          ephemeral: body.ephemeral === true,
        });
        sendJson(res, 200, result, cors);
        return;
      }

      // POST /publish/batch
      if (route.subpath === "/publish/batch") {
        const rawItems = body.items;
        if (!Array.isArray(rawItems) || rawItems.length === 0) {
          throw new DurangoLiveError("invalid", "publish/batch requires a non-empty items array.");
        }
        if (rawItems.length > 100) {
          throw new DurangoLiveError("invalid", "publish/batch accepts at most 100 items per request.");
        }
        const defaultEphemeral = body.ephemeral === true;
        const defaultHub = typeof body.hub === "string" ? body.hub : url.searchParams.get("hub");
        const defaultShardKey = typeof body.shardKey === "string" ? body.shardKey : url.searchParams.get("shardKey");
        const results: PublishResult[] = [];
        let delivered = 0;
        for (let i = 0; i < rawItems.length; i++) {
          const item = rawItems[i];
          if (!item || typeof item !== "object" || Array.isArray(item)) {
            throw new DurangoLiveError("invalid", `publish/batch item at index ${i} must be an object.`);
          }
          const rec = item as Record<string, unknown>;
          const itemHub = typeof rec.hub === "string" ? rec.hub : undefined;
          const itemShardKey = typeof rec.shardKey === "string" ? rec.shardKey : undefined;
          const hub = resolveHubName({
            hub: itemHub ?? (itemShardKey ? null : defaultHub),
            shardKey: itemShardKey ?? (itemHub ? null : defaultShardKey),
            maxShards: limits.maxShards,
          });
          const ephemeral = typeof rec.ephemeral === "boolean" ? rec.ephemeral : defaultEphemeral;
          const pub = publishToHub(hub, rec.topic as string, rec.event as string, rec.payload ?? null, { ephemeral });
          results.push(pub);
          delivered += pub.delivered;
        }
        sendJson(res, 200, { results, delivered }, cors);
        return;
      }

      // POST /invalidate
      if (route.subpath === "/invalidate") {
        const hub = resolveFromBody(body);
        const rawTopics = body.topics ?? (typeof body.topic === "string" ? [body.topic] : undefined);
        if (!Array.isArray(rawTopics) || rawTopics.length === 0) {
          throw new DurangoLiveError("invalid", "invalidate requires a non-empty topics array.");
        }
        const result = invalidateInHub(hub, rawTopics as string[]);
        sendJson(res, 200, result, cors);
        return;
      }

      // State endpoints
      if (route.subpath === "/state/get") {
        const hub = resolveFromBody(body);
        const key = validateStateKey(body.key);
        const row = storage.kvGet(hub, key, Date.now());
        const entry: LiveStateEntry | null = row
          ? {
              key: row.key,
              value: safeParseJson(row.value, null),
              version: row.version,
              expiresAt: row.expiresAt,
              updatedAt: row.updatedAt,
            }
          : null;
        sendJson(res, 200, { entry }, cors);
        return;
      }

      if (route.subpath === "/state/set") {
        const hub = resolveFromBody(body);
        const key = validateStateKey(body.key);
        let expectedVersion: number | undefined;
        if (body.expectedVersion !== undefined) {
          if (
            typeof body.expectedVersion !== "number" ||
            !Number.isInteger(body.expectedVersion) ||
            body.expectedVersion < 0
          ) {
            throw new DurangoLiveError("invalid", "expectedVersion must be a non-negative integer.");
          }
          expectedVersion = body.expectedVersion;
        }
        const now = Date.now();
        const serialized = serializePayload(body.value ?? null, "value", limits.maxPayloadBytes);
        const ttlMs = typeof body.ttlMs === "number" && body.ttlMs > 0 ? Math.floor(body.ttlMs) : null;
        const expiresAt = ttlMs !== null ? now + ttlMs : null;
        const row = storage.kvSet(hub, key, serialized, expiresAt, now, expectedVersion);
        const entry: LiveStateEntry = {
          key: row.key,
          value: safeParseJson(row.value, null),
          version: row.version,
          expiresAt: row.expiresAt,
          updatedAt: row.updatedAt,
        };
        if (typeof body.topic === "string" && body.topic) {
          publishToHub(hub, body.topic, typeof body.event === "string" ? body.event : "state.updated", entry);
        }
        sendJson(res, 200, { entry }, cors);
        return;
      }

      if (route.subpath === "/state/delete") {
        const hub = resolveFromBody(body);
        const key = validateStateKey(body.key);
        const deleted = storage.kvDelete(hub, key, Date.now());
        if (deleted && typeof body.topic === "string" && body.topic) {
          publishToHub(hub, body.topic, typeof body.event === "string" ? body.event : "state.deleted", { key });
        }
        sendJson(res, 200, { deleted }, cors);
        return;
      }

      if (route.subpath === "/state/increment") {
        const hub = resolveFromBody(body);
        const key = validateStateKey(body.key);
        const delta = body.delta === undefined ? 1 : body.delta;
        if (typeof delta !== "number" || !Number.isFinite(delta)) {
          throw new DurangoLiveError("invalid", "increment delta must be a finite number.");
        }
        const now = Date.now();
        const existing = storage.kvGet(hub, key, now);
        const existingVal = existing ? safeParseJson<unknown>(existing.value, 0) : 0;
        const base = typeof existingVal === "number" && Number.isFinite(existingVal) ? existingVal : 0;
        const next = base + delta;
        const ttlMs = typeof body.ttlMs === "number" && body.ttlMs > 0 ? Math.floor(body.ttlMs) : null;
        const row = storage.kvSet(hub, key, JSON.stringify(next), ttlMs !== null ? now + ttlMs : null, now);
        const entry: LiveStateEntry<number> = {
          key: row.key,
          value: next,
          version: row.version,
          expiresAt: row.expiresAt,
          updatedAt: row.updatedAt,
        };
        if (typeof body.topic === "string" && body.topic) {
          publishToHub(hub, body.topic, typeof body.event === "string" ? body.event : "state.updated", entry);
        }
        sendJson(res, 200, { entry }, cors);
        return;
      }

      if (route.subpath === "/state/rate-limit") {
        const hub = resolveFromBody(body);
        const key = validateStateKey(body.key);
        const limit = body.limit;
        const windowMs = body.windowMs;
        if (typeof limit !== "number" || !Number.isInteger(limit) || limit <= 0) {
          throw new DurangoLiveError("invalid", "rateLimit limit must be a positive integer.");
        }
        if (typeof windowMs !== "number" || !Number.isFinite(windowMs) || windowMs < 100) {
          throw new DurangoLiveError("invalid", "rateLimit windowMs must be at least 100ms.");
        }
        const now = Date.now();
        const rlKey = `__rl:${key}`;
        const existingRow = storage.kvGet(hub, rlKey, now);
        const parsed = existingRow ? safeParseJson<{ count?: unknown; resetAt?: unknown }>(existingRow.value, {}) : {};
        const current =
          typeof parsed.count === "number" && typeof parsed.resetAt === "number" && parsed.resetAt > now
            ? { count: parsed.count, resetAt: parsed.resetAt }
            : { count: 0, resetAt: now + Math.floor(windowMs) };

        let result: RateLimitResult;
        if (current.count >= limit) {
          result = { allowed: false, count: current.count, remaining: 0, resetAt: current.resetAt };
        } else {
          const nextCount = current.count + 1;
          storage.kvSet(hub, rlKey, JSON.stringify({ count: nextCount, resetAt: current.resetAt }), current.resetAt, now);
          result = {
            allowed: true,
            count: nextCount,
            remaining: Math.max(0, limit - nextCount),
            resetAt: current.resetAt,
          };
        }
        sendJson(res, 200, result, cors);
        return;
      }

      if (route.subpath === "/state/log/append") {
        const hub = resolveFromBody(body);
        const key = validateStateKey(body.key);
        const ts = Date.now();
        const maxItems = Math.max(
          1,
          Math.min(1000, Math.floor(typeof body.maxItems === "number" ? body.maxItems : 100)),
        );
        const serialized = serializePayload(body.item ?? null, "item", limits.maxPayloadBytes);
        const row = storage.logAppend(hub, key, serialized, ts, maxItems);
        const entry: StateLogEntry = { id: row.id, item: safeParseJson(row.item, null), ts: row.ts };
        if (typeof body.topic === "string" && body.topic) {
          publishToHub(hub, body.topic, typeof body.event === "string" ? body.event : "log.appended", entry);
        }
        sendJson(res, 200, entry, cors);
        return;
      }

      if (route.subpath === "/state/log/get") {
        const hub = resolveFromBody(body);
        const key = validateStateKey(body.key);
        const limit = Math.max(1, Math.min(1000, Math.floor(typeof body.limit === "number" ? body.limit : 100)));
        const rows = storage.logGet(hub, key, limit);
        const entries: StateLogEntry[] = rows.map((r) => ({
          id: r.id,
          item: safeParseJson(r.item, null),
          ts: r.ts,
        }));
        sendJson(res, 200, { entries }, cors);
        return;
      }

      if (route.subpath === "/state/list") {
        const hub = resolveFromBody(body);
        const prefix = typeof body.prefix === "string" ? body.prefix : "";
        const limit = Math.max(1, Math.min(500, Math.floor(typeof body.limit === "number" ? body.limit : 100)));
        const rows = storage.kvList(hub, prefix, limit, Date.now());
        const entries: LiveStateEntry[] = rows.map((r) => ({
          key: r.key,
          value: safeParseJson(r.value, null),
          version: r.version,
          expiresAt: r.expiresAt,
          updatedAt: r.updatedAt,
        }));
        sendJson(res, 200, { entries }, cors);
        return;
      }

      // Scheduled jobs endpoints
      if (route.subpath === "/jobs/schedule") {
        const hub = resolveFromBody(body);
        const name = validateJobName(body.name);
        const serialized = serializePayload(body.payload ?? null, "payload", limits.maxPayloadBytes);
        const webhookUrl = validateWebhookUrl(body.webhookUrl);
        const webhookHeaders =
          body.webhookHeaders && typeof body.webhookHeaders === "object" && !Array.isArray(body.webhookHeaders)
            ? JSON.stringify(body.webhookHeaders)
            : null;
        const now = Date.now();
        const id = typeof body.id === "string" && body.id.trim() ? body.id.trim() : randomUUID();
        const maxAttempts = Math.max(
          1,
          Math.min(10, Math.floor(typeof body.maxAttempts === "number" ? body.maxAttempts : 3)),
        );
        const backoffMs = Math.max(
          100,
          Math.min(600_000, Math.floor(typeof body.backoffMs === "number" ? body.backoffMs : 1000)),
        );
        const intervalMs =
          typeof body.intervalMs === "number" && Number.isFinite(body.intervalMs)
            ? Math.max(MIN_EVERY_INTERVAL_MS, Math.floor(body.intervalMs))
            : null;
        const cronExpr = typeof body.cron === "string" && body.cron.trim() ? body.cron.trim() : null;
        if (cronExpr) nextCronTime(cronExpr, now);

        let runAt: number;
        if (typeof body.runAt === "number" && Number.isFinite(body.runAt)) {
          runAt = Math.floor(body.runAt);
        } else if (typeof body.delayMs === "number" && Number.isFinite(body.delayMs) && body.delayMs >= 0) {
          runAt = now + Math.floor(body.delayMs);
        } else if (cronExpr) {
          runAt = nextCronTime(cronExpr, now);
        } else if (intervalMs !== null) {
          runAt = now + intervalMs;
        } else {
          runAt = now;
        }

        const existing = storage.jobGet(hub, id);
        if (!existing && storage.jobCountPending(hub) >= limits.maxPendingJobs) {
          throw new DurangoLiveError("limit_exceeded", `Too many pending jobs (max ${limits.maxPendingJobs}).`, {
            status: 429,
          });
        }

        const stored = storage.jobUpsert({
          hub,
          id,
          name,
          payload: serialized,
          runAt,
          status: "scheduled",
          attempts: 0,
          maxAttempts,
          backoffMs,
          intervalMs,
          cron: cronExpr,
          webhookUrl,
          webhookHeaders,
          lastError: null,
          createdAt: now,
          updatedAt: now,
        });
        sendJson(res, 200, { job: rowToJob(stored) }, cors);
        return;
      }

      if (route.subpath === "/jobs/cancel") {
        const hub = resolveFromBody(body);
        if (typeof body.id !== "string" || !body.id.trim()) {
          throw new DurangoLiveError("invalid", "cancel requires a job id.");
        }
        const canceled = storage.jobCancel(hub, body.id.trim(), Date.now());
        sendJson(res, 200, { canceled }, cors);
        return;
      }

      if (route.subpath === "/jobs/get") {
        const hub = resolveFromBody(body);
        if (typeof body.id !== "string" || !body.id.trim()) {
          throw new DurangoLiveError("invalid", "get requires a job id.");
        }
        const row = storage.jobGet(hub, body.id.trim());
        sendJson(res, 200, { job: row ? rowToJob(row) : null }, cors);
        return;
      }

      if (route.subpath === "/jobs/list") {
        const hub = resolveFromBody(body);
        const rows = storage.jobList(hub, {
          status: typeof body.status === "string" ? (body.status as JobStatus) : undefined,
          name: typeof body.name === "string" ? body.name : undefined,
          limit: typeof body.limit === "number" ? body.limit : undefined,
        });
        sendJson(res, 200, { jobs: rows.map(rowToJob) }, cors);
        return;
      }

      // Queue endpoints
      const resolveQueueHub = (queueName: string): string => {
        if (typeof body.hub === "string" && body.hub.trim()) {
          return validateHub(body.hub.trim());
        }
        if (typeof body.shardKey === "string" && body.shardKey.trim()) {
          return resolveHubName({ shardKey: body.shardKey, maxShards: limits.maxShards });
        }
        return `queue:${queueName}`;
      };

      const insertQueueMsg = (
        hub: string,
        queue: string,
        msgBody: unknown,
        opts: { delaySeconds?: number; idempotencyKey?: string; maxRetries?: number; webhookUrl?: string | null },
        now: number,
      ): { id: string; deduplicated: boolean } => {
        const serialized = serializePayload(msgBody ?? null, "body", limits.maxPayloadBytes);
        const webhookUrl = validateWebhookUrl(opts.webhookUrl);
        const delaySeconds =
          typeof opts.delaySeconds === "number" && Number.isFinite(opts.delaySeconds)
            ? Math.max(0, Math.min(MAX_QUEUE_RETRY_DELAY_SECONDS, opts.delaySeconds))
            : 0;
        const availableAt = now + Math.floor(delaySeconds * 1000);
        const idempotencyKey =
          typeof opts.idempotencyKey === "string" && opts.idempotencyKey.trim()
            ? opts.idempotencyKey.trim()
            : null;
        const maxRetries = Math.max(
          1,
          Math.min(
            MAX_QUEUE_RETRIES,
            Math.floor(typeof opts.maxRetries === "number" ? opts.maxRetries : DEFAULT_QUEUE_MAX_RETRIES),
          ),
        );

        if (idempotencyKey !== null) {
          const existingId = storage.queueFindByIdempotencyKey(hub, queue, idempotencyKey);
          if (existingId) {
            return { id: existingId, deduplicated: true };
          }
        }

        const id = randomUUID();
        storage.queueInsert({
          hub,
          id,
          queue,
          body: serialized,
          status: "pending",
          attempts: 0,
          maxRetries,
          availableAt,
          lockedUntil: null,
          idempotencyKey,
          webhookUrl,
          lastError: null,
          createdAt: now,
          updatedAt: now,
        });
        return { id, deduplicated: false };
      };

      if (route.subpath === "/queues/send") {
        const queue = validateQueueName(body.queue);
        const hub = resolveQueueHub(queue);
        const result = insertQueueMsg(
          hub,
          queue,
          body.body ?? null,
          {
            delaySeconds: typeof body.delaySeconds === "number" ? body.delaySeconds : undefined,
            idempotencyKey: typeof body.idempotencyKey === "string" ? body.idempotencyKey : undefined,
            maxRetries: typeof body.maxRetries === "number" ? body.maxRetries : undefined,
            webhookUrl: typeof body.webhookUrl === "string" ? body.webhookUrl : null,
          },
          Date.now(),
        );
        sendJson(res, 200, result, cors);
        return;
      }

      if (route.subpath === "/queues/send-batch") {
        const queue = validateQueueName(body.queue);
        const hub = resolveQueueHub(queue);
        if (!Array.isArray(body.items)) {
          throw new DurangoLiveError("invalid", "sendBatch items must be an array.");
        }
        if (body.items.length > MAX_QUEUE_BATCH_SIZE) {
          throw new DurangoLiveError("invalid", `sendBatch accepts at most ${MAX_QUEUE_BATCH_SIZE} messages.`);
        }
        const batchWebhook = validateWebhookUrl(body.webhookUrl);
        const now = Date.now();
        const ids: string[] = [];
        let deduplicated = 0;
        for (const item of body.items as Array<Record<string, unknown>>) {
          const result = insertQueueMsg(
            hub,
            queue,
            item.body ?? null,
            {
              delaySeconds: typeof item.delaySeconds === "number" ? item.delaySeconds : undefined,
              idempotencyKey: typeof item.idempotencyKey === "string" ? item.idempotencyKey : undefined,
              maxRetries: typeof body.maxRetries === "number" ? body.maxRetries : undefined,
              webhookUrl: typeof item.webhookUrl === "string" ? item.webhookUrl : batchWebhook,
            },
            now,
          );
          ids.push(result.id);
          if (result.deduplicated) deduplicated += 1;
        }
        sendJson(res, 200, { ids, deduplicated }, cors);
        return;
      }

      if (route.subpath === "/queues/stats") {
        const queue = validateQueueName(body.queue);
        const hub = resolveQueueHub(queue);
        sendJson(res, 200, storage.queueStats(hub, queue, Date.now()), cors);
        return;
      }

      if (route.subpath === "/queues/dlq/list") {
        const queue = validateQueueName(body.queue);
        const hub = resolveQueueHub(queue);
        const limit = Math.max(1, Math.min(200, Math.floor(typeof body.limit === "number" ? body.limit : 50)));
        const rows = storage.queueListDlq(hub, queue, limit);
        const messages: DeadLetterMessage[] = rows.map((r) => ({
          id: r.id,
          queue: r.queue,
          body: safeParseJson(r.body, null),
          attempts: r.attempts,
          lastError: r.lastError,
          webhookUrl: r.webhookUrl,
          originalCreatedAt: r.originalCreatedAt,
          deadLetteredAt: r.deadLetteredAt,
        }));
        sendJson(res, 200, { messages }, cors);
        return;
      }

      if (route.subpath === "/queues/dlq/replay") {
        const queue = validateQueueName(body.queue);
        const hub = resolveQueueHub(queue);
        if (typeof body.id !== "string" || !body.id.trim()) {
          throw new DurangoLiveError("invalid", "replay requires a dead-letter message id.");
        }
        const replayed = storage.queueReplayDlq(hub, queue, body.id.trim(), Date.now(), DEFAULT_QUEUE_MAX_RETRIES);
        sendJson(res, 200, { replayed }, cors);
        return;
      }

      if (route.subpath === "/queues/dlq/replay-all") {
        const queue = validateQueueName(body.queue);
        const hub = resolveQueueHub(queue);
        const limit = Math.max(1, Math.min(500, Math.floor(typeof body.limit === "number" ? body.limit : 100)));
        const replayed = storage.queueReplayAllDlq(hub, queue, limit, Date.now(), DEFAULT_QUEUE_MAX_RETRIES);
        sendJson(res, 200, { replayed }, cors);
        return;
      }

      if (route.subpath === "/queues/dlq/purge") {
        const queue = validateQueueName(body.queue);
        const hub = resolveQueueHub(queue);
        const purged = storage.queuePurgeDlq(hub, queue);
        sendJson(res, 200, { purged }, cors);
        return;
      }

      // Workflow endpoints
      if (route.subpath === "/workflows/create") {
        const name = validateWorkflowName(body.name);
        const id =
          typeof body.id === "string" && body.id.trim() ? validateWorkflowId(body.id.trim()) : randomUUID();
        const hub = `wf:${id}`;
        const serializedParams = serializePayload(body.params ?? null, "params", limits.maxPayloadBytes);
        if (storage.workflowGet(hub, id)) {
          throw new DurangoLiveError("conflict", `Workflow instance ${JSON.stringify(id)} already exists.`, {
            status: 409,
          });
        }
        const now = Date.now();
        const row: StoredWorkflowRow = {
          hub,
          id,
          name,
          status: "queued",
          params: serializedParams,
          output: null,
          error: null,
          wakeAt: now,
          waitingEventType: null,
          waitingStepName: null,
          waitingTimeoutAt: null,
          createdAt: now,
          updatedAt: now,
          completedAt: null,
        };
        storage.workflowCreate(row);
        const status = rowToWorkflowStatus(row);
        try {
          publishToHub(hub, `workflow:${id}`, "workflow.updated", status);
        } catch {
          // Best-effort
        }
        sendJson(res, 200, status, cors);
        return;
      }

      if (route.subpath === "/workflows/get") {
        const id = validateWorkflowId(body.id);
        const hub = `wf:${id}`;
        const row = storage.workflowGet(hub, id);
        if (!row) {
          sendJson(res, 200, { instance: null }, cors);
          return;
        }
        const steps: WorkflowStepTrace[] = storage.workflowGetSteps(hub, id).map((s) => {
          const trace: WorkflowStepTrace = {
            name: s.stepName,
            kind: s.kind,
            status: s.status,
            attempts: s.attempts,
            error: s.error,
            startedAt: s.startedAt,
            completedAt: s.completedAt,
            durationMs: s.durationMs,
          };
          if (s.output !== null) trace.output = safeParseJson(s.output, null);
          return trace;
        });
        const detail: WorkflowInstanceDetail = {
          ...rowToWorkflowStatus(row),
          params: safeParseJson(row.params, null),
          steps,
        };
        sendJson(res, 200, { instance: detail }, cors);
        return;
      }

      if (route.subpath === "/workflows/event") {
        const id = validateWorkflowId(body.id);
        const hub = `wf:${id}`;
        const eventType = typeof body.type === "string" ? body.type.trim() : "";
        if (!eventType) {
          throw new DurangoLiveError("invalid", "sendEvent requires a non-empty event type.");
        }
        const serialized = serializePayload(body.payload ?? null, "event payload", limits.maxPayloadBytes);
        const row = storage.workflowGet(hub, id);
        if (!row || row.status === "complete" || row.status === "errored" || row.status === "terminated") {
          sendJson(res, 200, { accepted: false }, cors);
          return;
        }
        const now = Date.now();
        storage.workflowInsertEvent(hub, id, eventType, serialized, now);
        if (row.status === "waiting" && row.waitingEventType === eventType) {
          storage.workflowUpdate(hub, id, {
            status: "queued",
            wakeAt: now,
            waitingEventType: null,
            waitingStepName: null,
            waitingTimeoutAt: null,
            updatedAt: now,
          });
          const updated = storage.workflowGet(hub, id);
          if (updated) {
            try {
              publishToHub(hub, `workflow:${id}`, "workflow.updated", rowToWorkflowStatus(updated));
            } catch {
              // Best-effort
            }
          }
        }
        sendJson(res, 200, { accepted: true }, cors);
        return;
      }

      if (route.subpath === "/workflows/pause") {
        const id = validateWorkflowId(body.id);
        const hub = `wf:${id}`;
        const row = storage.workflowGet(hub, id);
        if (!row) {
          throw new DurangoLiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, {
            status: 404,
          });
        }
        if (row.status === "complete" || row.status === "errored" || row.status === "terminated") {
          throw new DurangoLiveError(
            "conflict",
            `Cannot pause workflow instance in ${JSON.stringify(row.status)} state.`,
            { status: 409 },
          );
        }
        if (row.status !== "paused") {
          storage.workflowUpdate(hub, id, { status: "paused", updatedAt: Date.now() });
        }
        const updated = storage.workflowGet(hub, id)!;
        const status = rowToWorkflowStatus(updated);
        try {
          publishToHub(hub, `workflow:${id}`, "workflow.updated", status);
        } catch {
          // Best-effort
        }
        sendJson(res, 200, status, cors);
        return;
      }

      if (route.subpath === "/workflows/resume") {
        const id = validateWorkflowId(body.id);
        const hub = `wf:${id}`;
        const row = storage.workflowGet(hub, id);
        if (!row) {
          throw new DurangoLiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, {
            status: 404,
          });
        }
        if (row.status === "complete" || row.status === "errored" || row.status === "terminated") {
          throw new DurangoLiveError(
            "conflict",
            `Cannot resume workflow instance in ${JSON.stringify(row.status)} state.`,
            { status: 409 },
          );
        }
        if (row.status === "paused") {
          const now = Date.now();
          if (row.waitingEventType !== null) {
            const hasPending = storage.workflowHasUnconsumedEvent(hub, id, row.waitingEventType);
            if (hasPending || (row.waitingTimeoutAt !== null && row.waitingTimeoutAt <= now)) {
              storage.workflowUpdate(hub, id, {
                status: "queued",
                wakeAt: now,
                waitingEventType: null,
                waitingStepName: null,
                waitingTimeoutAt: null,
                updatedAt: now,
              });
            } else {
              storage.workflowUpdate(hub, id, {
                status: "waiting",
                wakeAt: row.waitingTimeoutAt,
                updatedAt: now,
              });
            }
          } else if (row.wakeAt !== null && row.wakeAt > now) {
            storage.workflowUpdate(hub, id, { status: "sleeping", updatedAt: now });
          } else {
            storage.workflowUpdate(hub, id, { status: "queued", wakeAt: now, updatedAt: now });
          }
        }
        const updated = storage.workflowGet(hub, id)!;
        const status = rowToWorkflowStatus(updated);
        try {
          publishToHub(hub, `workflow:${id}`, "workflow.updated", status);
        } catch {
          // Best-effort
        }
        sendJson(res, 200, status, cors);
        return;
      }

      if (route.subpath === "/workflows/terminate") {
        const id = validateWorkflowId(body.id);
        const hub = `wf:${id}`;
        const row = storage.workflowGet(hub, id);
        if (!row) {
          throw new DurangoLiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, {
            status: 404,
          });
        }
        if (row.status !== "complete" && row.status !== "errored" && row.status !== "terminated") {
          const now = Date.now();
          storage.workflowUpdate(hub, id, {
            status: "terminated",
            wakeAt: null,
            waitingEventType: null,
            waitingStepName: null,
            waitingTimeoutAt: null,
            completedAt: now,
            updatedAt: now,
          });
        }
        const updated = storage.workflowGet(hub, id)!;
        const status = rowToWorkflowStatus(updated);
        try {
          publishToHub(hub, `workflow:${id}`, "workflow.updated", status);
        } catch {
          // Best-effort
        }
        sendJson(res, 200, status, cors);
        return;
      }

      sendJson(res, 404, { error: "not_found", message: "Unknown Andromedus API route." }, cors);
    } catch (err) {
      if (err instanceof DurangoLiveError) {
        sendJson(
          res,
          err.status || 400,
          {
            error: err.code,
            message: err.message,
            ...(err.details !== undefined ? { details: err.details } : {}),
          },
          cors,
        );
        return;
      }
      const message = err instanceof Error ? err.message : "Internal Andromedus dev server error.";
      sendJson(res, 400, { error: "invalid", message }, cors);
    }
  };

  // -------------------------------------------------------------------------
  // WebSocket upgrade validation & connection registration (Node + Bun)
  // -------------------------------------------------------------------------

  const validateWsUpgrade = (
    url: URL,
    getHdr: (name: string) => string | null,
  ):
    | { ok: true; hub: string; user: LiveUser | null; expiresAt: number | null; document?: DocAdmission }
    | { ok: false; status: number; body: Record<string, unknown> } => {
    const origin = getHdr("origin");
    if (origin && !isAllowedDevOrigin(origin, allowedOrigins)) {
      return {
        ok: false,
        status: 403,
        body: { error: "forbidden", message: "WebSocket origin not allowed." },
      };
    }

    let route: { slug: string; subpath: string } | null;
    try {
      route = parseRoute(url.pathname);
    } catch (err) {
      return {
        ok: false,
        status: 400,
        body: {
          error: "invalid",
          message: err instanceof Error ? err.message : "Malformed request URL.",
        },
      };
    }

    if (!route || (route.subpath !== "/ws" && route.subpath !== "/docs/ws")) {
      return { ok: false, status: 404, body: { error: "not_found", message: "WebSocket route not found." } };
    }

    if (route.slug !== credentials.project.toLowerCase()) {
      return {
        ok: false,
        status: 404,
        body: { error: "not_found", message: `Project ${JSON.stringify(route.slug)} not found.` },
      };
    }

    if (connections.size >= limits.maxConnectionsPerProject) {
      return { ok: false, status: 429, body: { error: "limit_exceeded", message: "Too many local connections." } };
    }

    let publishableKey =
      url.searchParams.get("publishableKey")?.trim() ||
      url.searchParams.get("pk")?.trim() ||
      getHdr("x-andromedus-publishable-key") ||
      getHdr("x-durango-publishable-key");
    let token = url.searchParams.get("token")?.trim() || extractBearer(getHdr("authorization") ?? undefined);
    const offeredProtocols = parseWebSocketProtocols(getHdr("sec-websocket-protocol") ?? undefined);

    for (const proto of offeredProtocols) {
      if (proto.startsWith(WS_SUBPROTOCOL_PK_PREFIX)) {
        const value = proto.slice(WS_SUBPROTOCOL_PK_PREFIX.length).trim();
        if (value && !publishableKey) publishableKey = value;
      } else if (proto.startsWith(ALT_WS_SUBPROTOCOL_PK_PREFIX)) {
        const value = proto.slice(ALT_WS_SUBPROTOCOL_PK_PREFIX.length).trim();
        if (value && !publishableKey) publishableKey = value;
      } else if (proto.startsWith(WS_SUBPROTOCOL_AUTH_PREFIX)) {
        const value = proto.slice(WS_SUBPROTOCOL_AUTH_PREFIX.length).trim();
        if (value && !token) token = value;
      } else if (proto.startsWith(ALT_WS_SUBPROTOCOL_AUTH_PREFIX)) {
        const value = proto.slice(ALT_WS_SUBPROTOCOL_AUTH_PREFIX.length).trim();
        if (value && !token) token = value;
      }
    }

    let hasValidKey = false;
    if (publishableKey) {
      if (!constantTimeStringEqual(publishableKey, credentials.publishableKey)) {
        return { ok: false, status: 401, body: { error: "unauthorized", message: "Invalid publishable key." } };
      }
      hasValidKey = true;
    }

    let user: LiveUser | null = null;
    let expiresAt: number | null = null;
    if (token) {
      try {
        const verified = verifyLocalHs256Jwt(token, credentials.signingSecret);
        user = verified.user;
        expiresAt = verified.expiresAt;
        hasValidKey = true;
      } catch (err) {
        const message = err instanceof Error ? err.message : "Invalid authentication token.";
        if (route.subpath === "/docs/ws")
          return { ok: true, hub: "", user, expiresAt, document: { code: DOC_CLOSE.unauthorized, reason: message } };
        return { ok: false, status: 401, body: { error: "unauthorized", message } };
      }
    }

    if (credentials.publishableKey && !hasValidKey) {
      return {
        ok: false,
        status: 401,
        body: { error: "unauthorized", message: "Valid publishable key or auth token required." },
      };
    }

    if (route.subpath === "/docs/ws") return { ok: true, hub: "", user, expiresAt, document: docs.admit(url, user) };

    let hub: string;
    try {
      hub = resolveHubName({
        hub: url.searchParams.get("hub"),
        shardKey: url.searchParams.get("shardKey"),
        maxShards: limits.maxShards,
      });
    } catch (err) {
      const status = err instanceof DurangoLiveError ? err.status : 400;
      const code = err instanceof DurangoLiveError ? err.code : "invalid";
      const message = err instanceof Error ? err.message : "Invalid hub or shard parameters.";
      return { ok: false, status, body: { error: code, message } };
    }

    return { ok: true, hub, user, expiresAt };
  };

  const registerConnection = (
    transport: DevSocketTransport,
    info: { hub: string; user: LiveUser | null; expiresAt: number | null; document?: DocAdmission },
  ): {
    onMessage: (data: string | Uint8Array) => void;
    onClose: () => void;
  } => {
    if (info.document) {
      if ("access" in info.document) return docs.open(transport, { ...info.document.access, expiresAt: info.expiresAt });
      transport.close(info.document.code, info.document.reason);
      return { onMessage: () => {}, onClose: () => {} };
    }
    const conn: ConnectedSocket = {
      ws: transport,
      connId: randomUUID(),
      hub: info.hub,
      user: info.user,
      expiresAt: info.expiresAt,
      topics: [],
      presence: {},
      querySubs: new Map(),
      querySubGen: new Map(),
    };
    connections.add(conn);

    sendWs(transport, {
      type: "hello",
      connId: conn.connId,
      project: credentials.project,
      hub: conn.hub,
      user: conn.user,
      expiresAt: conn.expiresAt,
      serverTime: Date.now(),
      rpc: true,
    });

    let closedOnce = false;
    return {
      onMessage: (data) => handleWsMessage(conn, data),
      onClose: () => {
        if (closedOnce) return;
        closedOnce = true;
        connections.delete(conn);
        for (const topic of conn.topics) leaveRoom(conn, topic);
        conn.querySubs.clear();
        conn.querySubGen.clear();
        const topicsWithPresence = Object.keys(conn.presence);
        conn.presence = {};
        conn.topics = [];
        for (const topic of topicsWithPresence) {
          broadcastPresence(conn.hub, topic);
        }
      },
    };
  };

  // -------------------------------------------------------------------------
  // Start server (Bun native WebSocket server under Bun; node:http + dev-ws under Node)
  // -------------------------------------------------------------------------

  interface BunServerWsLike {
    getBufferedAmount?(): number;
    data: {
      hub: string;
      user: LiveUser | null;
      expiresAt: number | null;
      document?: DocAdmission;
      onMessage?: (data: string | Uint8Array) => void;
      onClose?: () => void;
    };
    send(data: string | Uint8Array): void;
    close(code?: number, reason?: string): void;
  }

  interface BunServerLike {
    port: number;
    stop(closeActiveConnections?: boolean): void;
    upgrade(req: Request, opts?: { data?: unknown }): boolean;
  }

  type BunServeFn = (opts: {
    hostname: string;
    port: number;
    fetch: (req: Request, server: BunServerLike) => Response | undefined | Promise<Response | undefined>;
    websocket: {
      open(ws: BunServerWsLike): void;
      message(ws: BunServerWsLike, message: string | Buffer | Uint8Array): void;
      close(ws: BunServerWsLike): void;
    };
  }) => BunServerLike;

  const bunServe = (globalThis as { Bun?: { serve?: BunServeFn } }).Bun?.serve;

  let boundPort: number;
  let nodeServer: HttpServer | null = null;
  let bunServer: BunServerLike | null = null;

  if (typeof bunServe === "function") {
    const startBunWithFallback = (): BunServerLike => {
      let attempt = 0;
      while (true) {
        const port = requestedPort === 0 ? 0 : requestedPort + attempt;
        try {
          return bunServe({
            hostname: host,
            port,
            async fetch(req, srv) {
              const cors = buildCorsHeaders(req.headers.get("origin"), allowedOrigins);
              const url = parseSafeRequestUrl(req.url, `${host}:${requestedPort}`);
              if (!url) {
                return new Response(
                  JSON.stringify({ error: "invalid", message: "Malformed request URL." }),
                  {
                    status: 400,
                    headers: { ...cors, "content-type": "application/json" },
                  },
                );
              }
              if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
                const validated = validateWsUpgrade(url, (n) => req.headers.get(n));
                if (!validated.ok) {
                  return new Response(JSON.stringify(validated.body), {
                    status: validated.status,
                    headers: { ...cors, "content-type": "application/json" },
                  });
                }
                const upgraded = srv.upgrade(req, {
                  data: {
                    hub: validated.hub,
                    user: validated.user,
                    expiresAt: validated.expiresAt,
                    document: validated.document,
                  },
                });
                if (upgraded) return undefined;
                return new Response(JSON.stringify({ error: "invalid", message: "WebSocket upgrade failed." }), {
                  status: 400,
                  headers: { ...cors, "content-type": "application/json" },
                });
              }

              let response: Response | null = null;
              const sink: HttpResponseSink = {
                send(status, headers, body) {
                  response = new Response(body !== undefined ? (typeof body === "string" ? body : Buffer.from(body)) : null, {
                    status,
                    headers,
                  });
                },
              };
              try {
                await handleNormalizedHttp(
                  req.method.toUpperCase(),
                  url,
                  (n) => req.headers.get(n),
                  () => new Headers(req.headers),
                  () => req.text(),
                  async () => new Uint8Array(await req.arrayBuffer()),
                  sink,
                );
              } catch (err) {
                const norm = normalizeFunctionError(err);
                sendJson(
                  sink,
                  norm.status,
                  {
                    error: norm.code,
                    message: norm.message,
                    ...(norm.details !== undefined ? { details: norm.details } : {}),
                  },
                  cors,
                );
              }
              return response ?? new Response(null, { status: 204 });
            },
            websocket: {
              open(bws) {
                const registered = registerConnection(
                  {
                    send: (data) => {
                      if (typeof data !== "string" && (bws.getBufferedAmount?.() ?? 0) > 65536) return false;
                      return bws.send(data);
                    },
                    close: (code, reason) => bws.close(code, reason),
                  },
                  {
                    hub: bws.data.hub,
                    user: bws.data.user,
                    expiresAt: bws.data.expiresAt,
                    document: bws.data.document,
                  },
                );
                bws.data.onMessage = registered.onMessage;
                bws.data.onClose = registered.onClose;
              },
              message(bws, message) {
                bws.data.onMessage?.(typeof message === "string" ? message : new Uint8Array(message));
              },
              close(bws) {
                bws.data.onClose?.();
              },
            },
          });
        } catch (err) {
          const code = (err as { code?: string })?.code;
          const isInUse =
            code === "EADDRINUSE" ||
            (err instanceof Error && /address already in use|EADDRINUSE|port .* in use/i.test(err.message));
          if (isInUse && !strictPort && requestedPort !== 0 && attempt < MAX_PORT_FALLBACK_ATTEMPTS) {
            attempt += 1;
            continue;
          }
          throw err;
        }
      }
    };

    bunServer = startBunWithFallback();
    boundPort = bunServer.port;
  } else {
    const server = createServer((req, res: ServerResponse) => {
      const sink: HttpResponseSink = {
        send(status, headers, body) {
          res.writeHead(status, headers);
          res.end(body);
        },
      };
      const cors = buildCorsHeaders(getHeader(req, "origin"), allowedOrigins);
      const url = parseSafeRequestUrl(req.url, req.headers.host ?? `${host}:${requestedPort}`);
      if (!url) {
        sendJson(sink, 400, { error: "invalid", message: "Malformed request URL." }, cors);
        return;
      }
      const maxBodyBytes = Math.max(limits.maxPayloadBytes * 2, 1024 * 1024);
      const maxBinaryBodyBytes = Math.min(Math.max(maxStorageBytes, 50 * 1024 * 1024), 100 * 1024 * 1024);
      const buildNodeHeaders = (): Headers => {
        const hdrs = new Headers();
        for (const [k, v] of Object.entries(req.headers)) {
          if (v === undefined) continue;
          if (Array.isArray(v)) {
            for (const item of v) hdrs.append(k, item);
          } else {
            hdrs.set(k, v);
          }
        }
        return hdrs;
      };
      void handleNormalizedHttp(
        (req.method ?? "GET").toUpperCase(),
        url,
        (name) => getHeader(req, name),
        buildNodeHeaders,
        (limit = maxBodyBytes) => readNodeRequestText(req, limit),
        () => readNodeRequestBytes(req, maxBinaryBodyBytes),
        sink,
      ).catch((err) => {
        if (!res.headersSent) {
          const norm = normalizeFunctionError(err);
          sendJson(
            sink,
            norm.status,
            {
              error: norm.code,
              message: norm.message,
              ...(norm.details !== undefined ? { details: norm.details } : {}),
            },
            cors,
          );
        }
      });
    });

    server.on("upgrade", (req: IncomingMessage, socket: Duplex, head: Buffer) => {
      try {
        const url = parseSafeRequestUrl(req.url, req.headers.host ?? `${host}:${requestedPort}`);
        if (!url) {
          rejectWebSocketUpgrade(socket, 400, { error: "invalid", message: "Malformed request URL." });
          return;
        }
        const validated = validateWsUpgrade(url, (name) => getHeader(req, name));
        if (!validated.ok) {
          rejectWebSocketUpgrade(socket, validated.status, validated.body);
          return;
        }

        const ws = upgradeWebSocket(req, socket, head, {
          maxFrameBytes: Math.max(limits.maxPayloadBytes * 2, 4 * 1024 * 1024),
          selectProtocol: (offered) => (offered.includes(WS_SUBPROTOCOL_V1) ? WS_SUBPROTOCOL_V1 : null),
        });
        if (!ws) return;

        const registered = registerConnection(ws, validated);
        ws.onMessage(registered.onMessage);
        ws.onClose(registered.onClose);
      } catch (err) {
        rejectWebSocketUpgrade(socket, 400, {
          error: "invalid",
          message: err instanceof Error ? err.message : "Malformed WebSocket upgrade request.",
        });
      }
    });

    nodeServer = server;
    boundPort = await listenWithFallback(server, host, requestedPort, strictPort);
  }

  compute?.recover();
  const tickIntervalMs = options.tickIntervalMs ?? 250;
  let tickTimer: ReturnType<typeof setInterval> | null = null;
  if (tickIntervalMs > 0 && Number.isFinite(tickIntervalMs)) {
    tickTimer = setInterval(() => {
      void runDueWork().catch(() => {
        // Ignore background tick errors
      });
    }, tickIntervalMs);
    tickTimer.unref?.();
  }

  let closed = false;
  const close = async (): Promise<void> => {
    if (closed) return;
    closed = true;
    if (tickTimer) {
      clearInterval(tickTimer);
      tickTimer = null;
    }
    for (const conn of [...connections]) {
      conn.ws.close(1001, "server_shutdown");
    }
    connections.clear();
    docs.close();
    await compute?.close();
    if (bunServer) {
      bunServer.stop(true);
    }
    if (nodeServer) {
      await new Promise<void>((resolveClose) => {
        nodeServer!.close(() => resolveClose());
      });
    }
    backend?.close();
    storage.close();
  };

  const displayHost = host === "0.0.0.0" ? "127.0.0.1" : host;
  const baseUrl = `http://${displayHost}:${boundPort}`;
  projectApiBaseUrl = `${baseUrl}/v1/projects/${encodeURIComponent(credentials.project)}`;
  const wsUrl = `ws://${displayHost}:${boundPort}/v1/projects/${encodeURIComponent(credentials.project)}/ws`;

  return {
    url: baseUrl,
    wsUrl,
    host,
    port: boundPort,
    project: credentials.project,
    credentials,
    dbPath: storage.path,
    storageBackend: storage.backend,
    server: nodeServer,
    backend,
    ...(startupCacheStatus !== undefined ? { startupCacheStatus } : {}),
    runDueWork,
    close,
  };
}
