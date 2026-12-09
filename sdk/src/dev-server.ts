// Full zero-account local Andromedus HTTP + WebSocket dev server (`andromedus dev`).
// Implements the exact `api.andromedus.dev` wire protocol using zero runtime dependencies.

import { createHmac, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage, type Server as HttpServer, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { basename, isAbsolute, join, resolve } from "node:path";
import type { Duplex } from "node:stream";
import { resolveFunctionsDir, runCodegen } from "./codegen.js";
import {
  createBackendRuntime,
  ingestCdcChanges,
  validateRowChanges,
  type BackendLiveBridge,
  type BackendLogsFilter,
  type BackendReloadInfo,
  type BackendRuntime,
} from "./dev-functions.js";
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
import type { SchemaSnapshot } from "./schema.js";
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
  /** Max JSON payload size in bytes (default 256 KiB). */
  maxPayloadBytes?: number;
  /** Max topic subscriptions per WebSocket (default 256). */
  maxTopicsPerSocket?: number;
  /** Max shards for `shardKey` hashing (default 16). */
  maxShards?: number;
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
}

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
  /** Execute any due scheduled jobs and webhook-backed queue messages immediately. */
  runDueWork(): Promise<{ jobsRan: number; queuesRan: number }>;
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
  if (existsSync(targetPath)) {
    const existing = readFileSync(targetPath, "utf8").replace(/\r\n/g, "\n");
    const blockRe = new RegExp(`${ENV_BLOCK_START}[\\s\\S]*?${ENV_BLOCK_END}`, "m");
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

function buildCorsHeaders(origin: string | null): Record<string, string> {
  const headers: Record<string, string> = {
    "access-control-allow-origin": origin ?? "*",
    "access-control-allow-methods": "GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS",
    "access-control-allow-headers":
      "Authorization, Content-Type, X-Andromedus-Key, X-Andromedus-Publishable-Key, X-Durango-Live-Key, X-Durango-Publishable-Key",
    "access-control-max-age": "86400",
    "cache-control": "no-store",
  };
  if (origin) {
    headers["vary"] = "Origin";
  }
  return headers;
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
  send(data: string): void;
  close(code?: number, reason?: string): void;
}

interface ConnectedSocket {
  ws: DevSocketTransport;
  connId: string;
  hub: string;
  user: LiveUser | null;
  expiresAt: number | null;
  topics: string[];
  presence: Record<string, { data: Record<string, unknown>; updatedAt: number }>;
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

  const limits: LiveProjectLimits = {
    maxConnectionsPerProject: 1_000,
    monthlyEvents: 100_000_000,
    maxPayloadBytes: options.maxPayloadBytes ?? 256 * 1024,
    maxTopicsPerSocket: options.maxTopicsPerSocket ?? 256,
    maxRingEventsPerTopic: options.maxRingEventsPerTopic ?? 250,
    maxPendingJobs: 2_500,
    maxShards: options.maxShards ?? 16,
  };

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
      if (conn.hub !== hub || !conn.topics.includes(topic)) continue;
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

  const publishToHub = (hub: string, topic: string, event: string, payload: unknown): PublishResult => {
    validateTopic(topic);
    if (typeof event !== "string" || !event.trim()) {
      throw new DurangoLiveError("invalid", "publish requires a non-empty event name.");
    }
    const cleanEvent = event.trim();
    const ts = Date.now();
    const serialized = serializePayload(payload ?? null, "payload", limits.maxPayloadBytes);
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
  // Phase 2: Backend functions runtime (auto-detected or explicitly configured)
  // -------------------------------------------------------------------------

  const resolveRoutingHub = (opts?: { hub?: string; shardKey?: string }): string =>
    resolveHubName({
      hub: opts?.hub ?? null,
      shardKey: opts?.shardKey ?? null,
      maxShards: limits.maxShards,
    });

  const liveBridge: BackendLiveBridge = {
    async publish(topic, input, opts) {
      const hub = resolveRoutingHub(opts);
      return publishToHub(hub, topic, input.event, input.payload ?? null);
    },
    async invalidate(topics, opts) {
      const hub = resolveRoutingHub(opts);
      const list = Array.isArray(topics) ? topics : [topics];
      return invalidateInHub(hub, list);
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
  };

  let backend: BackendRuntime | null = null;
  if (options.functionsDir !== false) {
    const resolvedFnDir = resolveFunctionsDir(
      cwd,
      typeof options.functionsDir === "string" ? options.functionsDir : undefined,
    );
    if (resolvedFnDir) {
      runCodegen(resolvedFnDir);
      backend = createBackendRuntime({
        cwd,
        functionsDir: resolvedFnDir,
        storage,
        env: options.functionEnv ?? process.env,
        liveBridge,
        watch: options.watchFunctions ?? false,
        onReload: options.onFunctionsReload,
        fetch: fetchImpl,
        moduleAliases: options.moduleAliases,
      });
      await backend.load();
    }
  }

  const reactivity: ReactivityEngine = backend ? backend.reactivity : new ReactivityEngine();

  const effectiveUser = (conn: ConnectedSocket): { user: LiveUser | null; expired: boolean } => {
    if (!conn.user) return { user: null, expired: false };
    if (conn.expiresAt !== null && Date.now() >= conn.expiresAt) {
      return { user: null, expired: true };
    }
    return { user: conn.user, expired: false };
  };

  const handleWsMessage = (conn: ConnectedSocket, raw: string | Uint8Array): void => {
    const byteLength = typeof raw === "string" ? textEncoder.encode(raw).byteLength : raw.byteLength;
    if (byteLength > limits.maxPayloadBytes) {
      sendWs(conn.ws, {
        type: "error",
        code: "payload_too_large",
        message: `Frame (${byteLength} bytes) exceeds the ${limits.maxPayloadBytes} byte limit.`,
      });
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
          if (defaultTopicAllowed(topic, conn.user)) {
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
          sendWs(conn.ws, { type: "unsubscribed", topic, reason: "unauthorized" });
        }
        for (const topic of presenceChanged) {
          broadcastPresence(conn.hub, topic);
        }

        sendWs(conn.ws, {
          type: "auth_ok",
          user: verified.user,
          expiresAt: verified.expiresAt,
        });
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
      if (!defaultTopicAllowed(topic, user)) {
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
        conn.topics.push(topic);
      }
      if (topic.startsWith(SUBSCRIPTION_TOPIC_PREFIX)) {
        reactivity.touch(topic.slice(SUBSCRIPTION_TOPIC_PREFIX.length));
      }

      const latest = storage.latestSeq(conn.hub, topic);
      if (typeof msg.since === "number" && Number.isFinite(msg.since) && msg.since > 0 && latest > msg.since) {
        const earliest = storage.earliestSeq(conn.hub, topic);
        if (earliest !== null && msg.since < earliest - 1) {
          sendWs(conn.ws, { type: "resync", topic, seq: latest });
        } else {
          const missed = storage.getEventsSince(conn.hub, topic, msg.since);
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
        topic,
        seq: latest,
        peers: peersForTopic(conn.hub, topic),
      });
      return;
    }

    if (msg.type === "unsubscribe") {
      const topic = msg.topic;
      if (typeof topic !== "string") return;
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
        if (!defaultTopicAllowed(topic, user)) {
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
        serializePayload(data, "presence data", limits.maxPayloadBytes);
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

  const runDueWork = async (): Promise<{ jobsRan: number; queuesRan: number }> => {
    if (workInFlight) return { jobsRan: 0, queuesRan: 0 };
    workInFlight = true;
    let jobsRan = 0;
    let queuesRan = 0;
    try {
      const now = Date.now();
      storage.jobResetStaleRunning(now - STALE_RUNNING_MS, now);
      const dueJobs = storage.jobListDue(now, 10);
      const hubsTouched = new Set<string>();

      for (const row of dueJobs) {
        const attempt = row.attempts + 1;
        const startTs = Date.now();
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

          const finishTs = Date.now();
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
          const finishTs = Date.now();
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
      storage.queueReleaseExpiredLocks(Date.now());
      const dueQueueMsgs = storage.queueListDueWithWebhook(Date.now(), 20);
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
        const lockTs = Date.now();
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

        const finishTs = Date.now();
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
        jobsRan += await backend.runDueCrons(Date.now());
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
      const slug = decodeURIComponent(match[1]!).trim().toLowerCase();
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
    readText: () => Promise<string>,
    readBytes: () => Promise<Uint8Array>,
    res: HttpResponseSink,
  ): Promise<void> => {
    const cors = buildCorsHeaders(getHdr("origin"));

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
        route.subpath === "/fn/action")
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
          const result = await backend.runMutation(fnPath, fnArgs, { user, allowInternal });
          sendJson(
            res,
            200,
            {
              value: result.value,
              invalidatedTables: result.invalidatedTables,
              commitSeq: result.commitSeq,
              deltaCount: result.deltaCount,
              invalidationCount: result.invalidationCount,
            },
            cors,
          );
          return;
        }
        const result = await backend.runAction(fnPath, fnArgs, { user, allowInternal });
        sendJson(res, 200, { value: result.value }, cors);
        return;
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
        const message = err instanceof Error ? err.message : "Backend function execution failed.";
        sendJson(res, 500, { error: "internal", message }, cors);
        return;
      }
    }

    // Server HTTP API authentication
    const providedKey =
      extractBearer(getHdr("authorization") ?? undefined) ??
      getHdr("x-andromedus-key") ??
      getHdr("x-durango-live-key");
    if (!providedKey || !constantTimeStringEqual(providedKey, credentials.secretKey)) {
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

      if (method !== "POST") {
        sendJson(res, 404, { error: "not_found", message: "Unknown Andromedus API route." }, cors);
        return;
      }

      const maxBodyBytes = Math.max(limits.maxPayloadBytes * 2, 1024 * 1024);
      const body = parseJsonBodyText(await readText(), maxBodyBytes);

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
        const applied = storage.appApplySchema({
          version: 1,
          tables: tablesMap,
        });
        sendJson(res, 200, applied, cors);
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

      // POST /publish
      if (route.subpath === "/publish") {
        const hub = resolveFromBody(body);
        const result = publishToHub(hub, body.topic as string, body.event as string, body.payload ?? null);
        sendJson(res, 200, result, cors);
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
        sendJson(res, err.status || 400, { error: err.code, message: err.message }, cors);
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
    | { ok: true; hub: string; user: LiveUser | null; expiresAt: number | null }
    | { ok: false; status: number; body: Record<string, unknown> } => {
    const route = parseRoute(url.pathname);

    if (!route || route.subpath !== "/ws") {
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
      getHdr("x-andromedus-publishable-key") ||
      getHdr("x-durango-publishable-key");
    let token = url.searchParams.get("token")?.trim() || extractBearer(getHdr("authorization") ?? undefined);
    const offeredProtocols = parseWebSocketProtocols(getHdr("sec-websocket-protocol") ?? undefined);

    for (const proto of offeredProtocols) {
      if (proto.startsWith(WS_SUBPROTOCOL_PK_PREFIX)) {
        const value = proto.slice(WS_SUBPROTOCOL_PK_PREFIX.length).trim();
        if (value && !publishableKey) publishableKey = value;
      } else if (proto.startsWith(WS_SUBPROTOCOL_AUTH_PREFIX)) {
        const value = proto.slice(WS_SUBPROTOCOL_AUTH_PREFIX.length).trim();
        if (value && !token) token = value;
      }
    }

    if (publishableKey && !constantTimeStringEqual(publishableKey, credentials.publishableKey)) {
      return { ok: false, status: 401, body: { error: "unauthorized", message: "Invalid publishable key." } };
    }

    let user: LiveUser | null = null;
    let expiresAt: number | null = null;
    if (token) {
      try {
        const verified = verifyLocalHs256Jwt(token, credentials.signingSecret);
        user = verified.user;
        expiresAt = verified.expiresAt;
      } catch (err) {
        const message = err instanceof Error ? err.message : "Invalid authentication token.";
        return { ok: false, status: 401, body: { error: "unauthorized", message } };
      }
    }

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
    info: { hub: string; user: LiveUser | null; expiresAt: number | null },
  ): {
    conn: ConnectedSocket;
    onMessage: (data: string | Uint8Array) => void;
    onClose: () => void;
  } => {
    const conn: ConnectedSocket = {
      ws: transport,
      connId: randomUUID(),
      hub: info.hub,
      user: info.user,
      expiresAt: info.expiresAt,
      topics: [],
      presence: {},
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
    });

    let closedOnce = false;
    return {
      conn,
      onMessage: (data) => handleWsMessage(conn, data),
      onClose: () => {
        if (closedOnce) return;
        closedOnce = true;
        connections.delete(conn);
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
    data: {
      hub: string;
      user: LiveUser | null;
      expiresAt: number | null;
      onMessage?: (data: string | Uint8Array) => void;
      onClose?: () => void;
    };
    send(data: string): void;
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
              const url = new URL(req.url);
              if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
                const validated = validateWsUpgrade(url, (n) => req.headers.get(n));
                if (!validated.ok) {
                  return new Response(JSON.stringify(validated.body), {
                    status: validated.status,
                    headers: { ...buildCorsHeaders(req.headers.get("origin")), "content-type": "application/json" },
                  });
                }
                const upgraded = srv.upgrade(req, {
                  data: {
                    hub: validated.hub,
                    user: validated.user,
                    expiresAt: validated.expiresAt,
                  },
                });
                if (upgraded) return undefined;
                return new Response(JSON.stringify({ error: "invalid", message: "WebSocket upgrade failed." }), {
                  status: 400,
                  headers: { "content-type": "application/json" },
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
                const cors = buildCorsHeaders(req.headers.get("origin"));
                sendJson(
                  sink,
                  500,
                  { error: "internal", message: err instanceof Error ? err.message : "Internal server error." },
                  cors,
                );
              }
              return response ?? new Response(null, { status: 204 });
            },
            websocket: {
              open(bws) {
                const registered = registerConnection(
                  {
                    send: (data) => bws.send(data),
                    close: (code, reason) => bws.close(code, reason),
                  },
                  {
                    hub: bws.data.hub,
                    user: bws.data.user,
                    expiresAt: bws.data.expiresAt,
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
      const url = new URL(req.url ?? "/", `http://${req.headers.host ?? `${host}:${requestedPort}`}`);
      const maxBodyBytes = Math.max(limits.maxPayloadBytes * 2, 1024 * 1024);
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
        () => readNodeRequestText(req, maxBodyBytes),
        () => readNodeRequestBytes(req, maxBodyBytes),
        sink,
      ).catch((err) => {
        if (!res.headersSent) {
          sendJson(
            sink,
            500,
            { error: "internal", message: err instanceof Error ? err.message : "Internal server error." },
            buildCorsHeaders(getHeader(req, "origin")),
          );
        }
      });
    });

    server.on("upgrade", (req: IncomingMessage, socket: Duplex, head: Buffer) => {
      const url = new URL(req.url ?? "/", `http://${req.headers.host ?? `${host}:${requestedPort}`}`);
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
    });

    nodeServer = server;
    boundPort = await listenWithFallback(server, host, requestedPort, strictPort);
  }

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
    runDueWork,
    close,
  };
}
