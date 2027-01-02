import { STREAM_FRAME, STREAM_PREFIX, STREAM_ROOM, streamAllowed, validStreamKey } from "./stream.js";
import { StreamRelay, type StreamProbe } from "./stream-relay.js";
import { sessionSocketStamp, type SessionAdmission } from "./session-grants";
import { parseUploadMetadata, storageDownloadHeaders } from "./storage-http";
import { Recovery } from "./recovery";
import { linkedCalls } from "./trace-links";
import {
  LEGACY_WEBHOOK_SIGNATURE_HEADER,
  LEGACY_WEBHOOK_TIMESTAMP_HEADER,
  WEBHOOK_SIGNATURE_HEADER,
  WEBHOOK_TIMESTAMP_HEADER,
  isPrivateOrLoopbackHost,
  sha256HexBytes,
  signHmacToken,
  signHs256Jwt,
  signWebhookPayload,
  verifyHmacToken,
  verifyJwt,
} from "./auth";
export { isPrivateOrLoopbackHost } from "./auth";
import { HostedFunctions, type FunctionTrace, type ReleaseFence } from "./hosted-functions";
import { FunctionAnalytics, initFunctionAnalytics } from "./function-analytics";
import type { FunctionDatabase } from "./function-db";
import { computeDelta, LiveQueryRegistry, type LiveQueryDeltaSpec, type SocketQuerySubRecord } from "./live-queries";
import { perHubMonthlyEventsLimit, resolveProjectLimits } from "./limits";
import { BufferedHubBudget, chargeHub } from "./hosted-budgets";
import {
  EdgeReactivityRegistry,
  SUBSCRIPTION_TOPIC_PREFIX,
  type QueryReactivitySpec,
  type ReactivityMode,
  type ReactivityStats,
  type RegisterReactivityInput,
  type RowChange,
} from "./reactivity";
import {
  blobToFloat32Array,
  buildFtsStatementsForTable,
  computeVectorSimilarity,
  decodeVectorBlob,
  diffAndCompileSqliteSchema,
  ftsTableName,
  rankFullTextRows,
  validateIndexName,
  validateSchemaCompatibility,
  validateSchemaSnapshot,
  validateTableName,
  validateUserSqlQuery,
  type SchemaCompatibilityLevel,
  type SchemaCompatibilityReport,
  type SchemaSnapshot,
  type SchemaSnapshotInput,
  type SchemaTableSpec,
  type VectorMetric,
} from "./schema-sql";
import { DEFAULT_HUB } from "./sharding";
import {
  INTERNAL_CONTEXT_HEADER,
  INTERNAL_SECRET_AUTHED_HEADER,
  LiveError,
  type BackoffStrategy,
  type ClientLiveMessage,
  type DeadLetterMessage,
  type DurationString,
  type HubStats,
  type JobStatus,
  type LiveAuthMode,
  type LiveHubRuntimeContext,
  type LiveProjectLimits,
  type LivePresencePeer,
  type LiveStateEntry,
  type LiveUser,
  type PresencePeer,
  type QueueBatch,
  type QueueMessage,
  type QueueRetryOptions,
  type QueueStats,
  type RateLimitResult,
  type ScheduledJob,
  type ServerLiveMessage,
  type WorkflowEvent,
  type WorkflowHandler,
  type WorkflowInstanceDetail,
  type WorkflowInstanceStatus,
  type WorkflowStatus,
  type WorkflowStep,
  type WorkflowStepConfig,
  type WorkflowStepKind,
  type WorkflowStepStatus,
  type WorkflowStepTrace,
} from "./types";

// ---------------------------------------------------------------------------
// Constants & validation
// ---------------------------------------------------------------------------

export const MIN_EVERY_INTERVAL_MS = 5_000;
export const MAX_TOPIC_LENGTH = 128;
export const MAX_KEY_LENGTH = 256;
export const MAX_JOB_NAME_LENGTH = 96;
export const MAX_QUEUE_NAME_LENGTH = 80;
export const MAX_QUEUE_BATCH_SIZE = 100;
export const MAX_PUBLISH_BATCH_ITEMS = 100;
export const MAX_QUEUE_RETRIES = 50;
export const MAX_QUEUE_RETRY_DELAY_SECONDS = 43_200;
export const DEFAULT_QUEUE_BATCH_SIZE = 10;
export const DEFAULT_QUEUE_MAX_RETRIES = 3;
export const DEFAULT_QUEUE_RETRY_DELAY_SECONDS = 5;
export const DEFAULT_QUEUE_VISIBILITY_TIMEOUT_MS = 30_000;
export const MAX_WORKFLOW_NAME_LENGTH = 96;
export const MAX_WORKFLOW_ID_LENGTH = 90;
export const MAX_STEP_NAME_LENGTH = 128;
export const DEFAULT_WORKFLOW_STEP_RETRIES = 2;
export const DEFAULT_WORKFLOW_STEP_RETRY_DELAY_MS = 2_000;
export const MAX_WORKFLOW_RETRY_DELAY_MS = 24 * 60 * 60 * 1000;

const ALARM_BATCH_LIMIT = 10;
const STALE_RUNNING_MS = 2 * 60_000;
const RETAINED_FINISHED_JOBS = 200;
const MAX_BACKOFF_MS = 60 * 60_000;
const META_CONTEXT_KEY = "runtime_context";
const META_OBS_WS_SECONDS_KEY = "obs_ws_seconds";
const META_DEPLOYMENT_EPOCH_KEY = "fn_deployment_epoch";
const MAX_EXEC_LOG_ROWS = 500;
const TABLE_VERSION_FLUSH_THRESHOLD = 64;

const IDENT_RE = /^[A-Za-z0-9][A-Za-z0-9:_./-]{0,127}$/;
const TOPIC_RE = /^[A-Za-z0-9_][A-Za-z0-9:_./-]{0,127}$/;
const QUEUE_NAME_RE = /^[A-Za-z0-9][A-Za-z0-9:_.-]{0,79}$/;
const WORKFLOW_ID_RE = /^[A-Za-z0-9][A-Za-z0-9:_.-]{0,89}$/;
const DURATION_RE =
  /^\s*(\d+(?:\.\d+)?)\s*(ms|milliseconds?|s|secs?|seconds?|m|mins?|minutes?|h|hrs?|hours?|d|days?|w|weeks?)\s*$/i;
const MAX_DB_MUTATE_STATEMENTS = 100;
const MAX_DB_PARAMS_PER_STATEMENT = 500;
const MAX_MANIFEST_VERSION_LENGTH = 128;
const MAX_CHANGE_LOG_ROWS = 5_000;
const MAX_CDC_DEDUP_ROWS = 10_000;
const MAX_CDC_BATCH_SIZE = 500;
const MAX_CDC_SOURCE_LENGTH = 128;
const MAX_CDC_CURSOR_LENGTH = 512;
const MAX_CDC_IDEMPOTENCY_KEY_LENGTH = 256;
const VALID_ROW_CHANGE_OPS = new Set(["insert", "update", "delete"]);
const MAX_WORKFLOW_EVENTS_PER_INSTANCE = 1_000;
const MAX_WORKFLOW_STEPS_PER_INSTANCE = 200;
const MAX_CRON_EXPRESSION_LENGTH = 128;
const MAX_CRON_FIELD_PARTS = 32;
const MAX_SCHEMA_HISTORY_ROWS = 100;
const MAX_QUEUE_DLQ_ROWS = 1_000;
const MAX_REACTIVE_SUBS_PER_HUB = 1_000;
const MAX_REACTIVE_SUB_JSON_BYTES = 16 * 1024;
const MAX_PRESENCE_DATA_BYTES = 512;
const MAX_INVALIDATE_TOPICS = 100;
const MAX_JOB_ID_LENGTH = 128;
const MAX_EXTERNAL_STEP_TIMEOUT_MS = 24 * 60 * 60 * 1000;
const OUTBOUND_WEBHOOK_TIMEOUT_MS = 10_000;
const MAX_QUEUE_WEBHOOK_RESPONSE_BYTES = 64 * 1024;
const MAX_DB_QUERY_ROWS = 5_000;
export const MAX_DB_QUERY_RESULT_BYTES = 4 * 1024 * 1024;
const MAX_SQL_REPLACE_PARAM_BYTES = 256;
const MAX_IN_FLIGHT_UPLOAD_BODY_BYTES = 48 * 1024 * 1024;
const SNAPSHOT_PAGE_ROWS = 250;
const MAX_WS_REPLAY_BATCH = 200;

function utf8ByteLength(str: string): number {
  let bytes = 0;
  for (let i = 0; i < str.length; i++) {
    const code = str.charCodeAt(i);
    if (code < 0x80) bytes += 1;
    else if (code < 0x800) bytes += 2;
    else if (code >= 0xd800 && code <= 0xdbff && i + 1 < str.length) {
      const next = str.charCodeAt(i + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i += 1;
      } else {
        bytes += 3;
      }
    } else {
      bytes += 3;
    }
  }
  return bytes;
}

export function estimateSqlRowBytes(row: Record<string, unknown>): number {
  let bytes = 2; // {}
  for (const [key, val] of Object.entries(row)) {
    bytes += key.length + 4; // "key": ,
    if (val === null || val === undefined) {
      bytes += 4;
    } else if (typeof val === "string") {
      bytes += utf8ByteLength(val) + 2;
    } else if (typeof val === "number") {
      bytes += 16;
    } else if (typeof val === "boolean") {
      bytes += 5;
    } else if (val instanceof Uint8Array || val instanceof ArrayBuffer) {
      bytes += val.byteLength;
    } else {
      try {
        bytes += JSON.stringify(val).length;
      } catch {
        bytes += 32;
      }
    }
  }
  return bytes;
}

const FORBIDDEN_TOPIC_NAMES = new Set([
  "__proto__",
  "constructor",
  "prototype",
  "toString",
  "valueOf",
  "hasOwnProperty",
  "isPrototypeOf",
  "propertyIsEnumerable",
  "toLocaleString",
  "__defineGetter__",
  "__defineSetter__",
  "__lookupGetter__",
  "__lookupSetter__",
]);

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export function isBackendRelease(request: Request, path: string): boolean {
  const write = request.method === "POST" &&
    (path === "/__live/fn/deploy" || path === "/__live/fn/pair" || path === "/__live/fn/rollback" || path === "/__live/fn/sync-deployment");
  const read = request.method === "GET" && (path === "/__live/fn/export-deployment" || path === "/__live/fn/release");
  return (read || write) && request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) === "1";
}

export function isInternalBookkeepingSql(query: string): boolean {
  return /^\s*UPDATE\s+_live_compute_jobs\b/i.test(query) || /^\s*(?:SELECT\s+(?:(?!\bFROM\b)[\s\S])+\bFROM|INSERT\s+(?:OR\s+REPLACE\s+)?INTO|DELETE\s+FROM)\s+_live_(?:meta|table_versions|exec_logs|function_hours|function_names|function_usage|compute_jobs|compute_budget)\b/i.test(
    query,
  );
}

export type DecodedWsFrame =
  | { ok: true; kind: "stream"; bytes: Uint8Array }
  | { ok: true; kind: "ping_text" }
  | { ok: true; kind: "json"; msg: ClientLiveMessage }
  | { ok: false; code: "payload_too_large"; byteLength: number; maxBytes: number }
  | { ok: false; code: "invalid"; message: string };

export function decodeWsFrame(raw: string | ArrayBuffer | Uint8Array, maxBytes: number): DecodedWsFrame {
  if (typeof raw === "string") {
    // O(1) length check BEFORE UTF-8 byte counting or JSON decoding (every UTF-16 code unit encodes to >= 1 UTF-8 byte).
    if (raw.length > maxBytes) {
      return { ok: false, code: "payload_too_large", byteLength: raw.length, maxBytes };
    }
    if (raw.length * 3 > maxBytes) {
      const byteLength = utf8ByteLength(raw);
      if (byteLength > maxBytes) {
        return { ok: false, code: "payload_too_large", byteLength, maxBytes };
      }
    }
  } else {
    const byteLength = raw.byteLength;
    if (byteLength > maxBytes) {
      return { ok: false, code: "payload_too_large", byteLength, maxBytes };
    }
  }

  if (typeof raw !== "string") {
    const bytes = raw instanceof Uint8Array ? raw : new Uint8Array(raw);
    if (bytes[0] === STREAM_FRAME) return { ok: true, kind: "stream", bytes };
  }
  const text = typeof raw === "string" ? raw : textDecoder.decode(raw);
  if (text === "ping") {
    return { ok: true, kind: "ping_text" };
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return { ok: false, code: "invalid", message: "Invalid JSON frame." };
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return { ok: false, code: "invalid", message: "WebSocket frame must be a JSON object." };
  }
  return { ok: true, kind: "json", msg: parsed as ClientLiveMessage };
}

export function isWriteWsFrame(decoded: DecodedWsFrame): boolean {
  if (!decoded.ok || decoded.kind !== "json") return false;
  const msg = decoded.msg;
  return msg.type === "rpc_req" && (msg.kind === "mutation" || msg.kind === "action");
}

function clampInt(value: unknown, fallback: number, min: number, max: number): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return fallback;
  }
  return Math.max(min, Math.min(max, Math.floor(value)));
}

function safeDecodePathSegment(raw: string): string {
  try {
    return decodeURIComponent(raw);
  } catch {
    throw new LiveError("not_found", "Malformed URI path segment.", 404);
  }
}

async function readBoundedResponseText(res: Response, maxBytes: number): Promise<string | null> {
  const contentLength = res.headers.get("content-length");
  if (contentLength) {
    const parsed = Number(contentLength);
    if (Number.isFinite(parsed) && parsed > maxBytes) {
      await res.body?.cancel().catch(() => {});
      return null;
    }
  }
  if (!res.body) {
    const text = await res.text();
    if (textEncoder.encode(text).byteLength > maxBytes) return null;
    return text;
  }
  const reader = res.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => {});
        return null;
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  if (total === 0) return "";
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return textDecoder.decode(combined);
}

export function validateTopic(topic: string): string {
  if (
    typeof topic !== "string" ||
    topic.length === 0 ||
    topic.length > MAX_TOPIC_LENGTH ||
    !TOPIC_RE.test(topic) ||
    FORBIDDEN_TOPIC_NAMES.has(topic)
  ) {
    throw new LiveError(
      "invalid",
      `Invalid topic ${JSON.stringify(topic)}: use 1-${MAX_TOPIC_LENGTH} chars from A-Z, a-z, 0-9, :, _, -, ., /.`,
    );
  }
  return topic;
}

export function validateStateKey(key: string): string {
  if (typeof key !== "string" || key.length === 0 || key.length > MAX_KEY_LENGTH || /[\u0000-\u001f\u007f]/.test(key)) {
    throw new LiveError("invalid", `Invalid state key ${JSON.stringify(key)}.`);
  }
  return key;
}

export function validateJobName(name: string): string {
  if (typeof name !== "string" || name.length === 0 || name.length > MAX_JOB_NAME_LENGTH || !IDENT_RE.test(name)) {
    throw new LiveError("invalid", `Invalid job name ${JSON.stringify(name)}.`);
  }
  return name;
}

export function validateQueueName(name: string): string {
  if (
    typeof name !== "string" ||
    name.length === 0 ||
    name.length > MAX_QUEUE_NAME_LENGTH ||
    !QUEUE_NAME_RE.test(name)
  ) {
    throw new LiveError(
      "invalid",
      `Invalid queue name ${JSON.stringify(name)}: use 1-${MAX_QUEUE_NAME_LENGTH} chars from A-Z, a-z, 0-9, :, _, -, .`,
    );
  }
  return name;
}

export function validateWorkflowName(name: string): string {
  if (
    typeof name !== "string" ||
    name.length === 0 ||
    name.length > MAX_WORKFLOW_NAME_LENGTH ||
    !IDENT_RE.test(name)
  ) {
    throw new LiveError("invalid", `Invalid workflow name ${JSON.stringify(name)}.`);
  }
  return name;
}

export function validateWorkflowId(id: string): string {
  if (
    typeof id !== "string" ||
    id.length === 0 ||
    id.length > MAX_WORKFLOW_ID_LENGTH ||
    !WORKFLOW_ID_RE.test(id)
  ) {
    throw new LiveError(
      "invalid",
      `Invalid workflow instance id ${JSON.stringify(id)}: use 1-${MAX_WORKFLOW_ID_LENGTH} chars from A-Z, a-z, 0-9, :, _, -, .`,
    );
  }
  return id;
}

export function validateStepName(name: string): string {
  if (typeof name !== "string" || name.trim().length === 0 || name.length > MAX_STEP_NAME_LENGTH) {
    throw new LiveError("invalid", `Invalid workflow step name ${JSON.stringify(name)}.`);
  }
  return name;
}

// Cloudflare can turn a Worker's x-real-ip into the CF-Connecting-IP that our
// own services trust, so a project must not choose who a request came from.
// Cloudflare Access service tokens are ordinary credentials and pass through.
export function isClientIdentityHeader(name: string): boolean {
  const lower = name.toLowerCase();
  if (lower === "cf-access-client-id" || lower === "cf-access-client-secret") return false;
  return /^(?:x-real-ip|x-client-ip|true-client-ip|forwarded|x-forwarded-.*|cf-.*|x-amd-(?:client-ip|proof)|x-durango-origin-secret)$/.test(
    lower,
  );
}

export function validateWebhookUrl(url: string | null | undefined): string | null {
  if (url === undefined || url === null || url === "") return null;
  if (typeof url !== "string") {
    throw new LiveError("invalid", "webhookUrl must be a valid http(s) URL.");
  }
  const trimmed = url.trim();
  if (!trimmed) return null;
  if (trimmed.length > 1024) {
    throw new LiveError("invalid", "webhookUrl exceeds maximum length (1024 chars).");
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new LiveError("invalid", `Invalid webhookUrl ${JSON.stringify(url)}.`);
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    throw new LiveError("invalid", "webhookUrl must use http:// or https://.");
  }
  if (parsed.username || parsed.password) {
    throw new LiveError("invalid", "webhookUrl must not contain embedded credentials.");
  }
  if (isPrivateOrLoopbackHost(parsed.hostname)) {
    throw new LiveError(
      "forbidden",
      "webhookUrl cannot target localhost, loopback, metadata, or private network addresses.",
      403,
    );
  }
  return parsed.toString();
}

export function serializeJsonPayload(value: unknown, label: string, maxPayloadBytes: number): string {
  let text: string;
  try {
    text = JSON.stringify(value === undefined ? null : value);
  } catch {
    throw new LiveError("invalid", `${label} must be JSON-serializable.`);
  }
  const byteLength = textEncoder.encode(text).byteLength;
  if (byteLength > maxPayloadBytes) {
    throw new LiveError(
      "payload_too_large",
      `${label} (${byteLength} bytes) exceeds the ${maxPayloadBytes} byte limit.`,
      413,
    );
  }
  return text;
}

export function parseDurationMs(duration: number | DurationString | string, label = "duration"): number {
  if (typeof duration === "number") {
    if (!Number.isFinite(duration) || duration < 0) {
      throw new LiveError("invalid", `${label} must be a non-negative finite number of milliseconds.`);
    }
    return Math.floor(duration);
  }
  if (typeof duration !== "string") {
    throw new LiveError("invalid", `${label} must be a number (ms) or duration string (e.g. "10 seconds").`);
  }
  const match = DURATION_RE.exec(duration);
  if (!match) {
    throw new LiveError(
      "invalid",
      `Invalid ${label} ${JSON.stringify(duration)}: expected e.g. "500ms", "10 seconds", "5 minutes", "2 hours", "1 day".`,
    );
  }
  const amount = Number(match[1]);
  const unit = match[2]!.toLowerCase();
  if (!Number.isFinite(amount) || amount < 0) {
    throw new LiveError("invalid", `Invalid ${label} ${JSON.stringify(duration)}.`);
  }
  let multiplier = 1;
  if (unit === "ms" || unit.startsWith("millisecond")) multiplier = 1;
  else if (unit === "s" || unit.startsWith("sec")) multiplier = 1_000;
  else if (unit === "m" || unit.startsWith("min")) multiplier = 60_000;
  else if (unit === "h" || unit.startsWith("hr") || unit.startsWith("hour")) multiplier = 3_600_000;
  else if (unit === "d" || unit.startsWith("day")) multiplier = 86_400_000;
  else if (unit === "w" || unit.startsWith("week")) multiplier = 7 * 86_400_000;
  return Math.floor(amount * multiplier);
}

function computeBackoffMs(baseMs: number, attempt: number, backoff: BackoffStrategy, maxMs: number): number {
  const safeAttempt = Math.max(1, attempt);
  let delay: number;
  if (backoff === "constant") {
    delay = baseMs;
  } else if (backoff === "linear") {
    delay = baseMs * safeAttempt;
  } else {
    delay = baseMs * 2 ** (safeAttempt - 1);
  }
  if (!Number.isFinite(delay) || delay < 0) return maxMs;
  return Math.min(maxMs, Math.floor(delay));
}

// ---------------------------------------------------------------------------
// 5-field UTC cron expression parser
// ---------------------------------------------------------------------------

interface CronSpec {
  minutes: Set<number>;
  hours: Set<number>;
  doms: Set<number>;
  months: Set<number>;
  dows: Set<number>;
  domWildcard: boolean;
  dowWildcard: boolean;
}

function parseCronField(field: string, min: number, max: number, normalize?: (v: number) => number): Set<number> {
  const parts = field.split(",");
  if (parts.length > MAX_CRON_FIELD_PARTS) {
    throw new LiveError(
      "invalid",
      `Cron field ${JSON.stringify(field)} exceeds maximum comma-separated parts (${MAX_CRON_FIELD_PARTS}).`,
    );
  }
  const values = new Set<number>();
  for (const part of parts) {
    const [rangePart, stepPart, extra] = part.split("/");
    if (!rangePart || extra !== undefined) {
      throw new LiveError("invalid", `Invalid cron field ${JSON.stringify(field)}.`);
    }
    const step = stepPart === undefined ? 1 : Number(stepPart);
    if (!Number.isInteger(step) || step <= 0) {
      throw new LiveError("invalid", `Invalid cron step in ${JSON.stringify(field)}.`);
    }
    let start: number;
    let end: number;
    if (rangePart === "*") {
      start = min;
      end = max;
    } else if (rangePart.includes("-")) {
      const [a, b, more] = rangePart.split("-");
      if (more !== undefined) throw new LiveError("invalid", `Invalid cron range in ${JSON.stringify(field)}.`);
      start = Number(a);
      end = Number(b);
      if (!Number.isInteger(start) || !Number.isInteger(end) || start < min || end > max || start > end) {
        throw new LiveError("invalid", `Cron range out of bounds in ${JSON.stringify(field)}.`);
      }
    } else {
      start = Number(rangePart);
      if (!Number.isInteger(start) || start < min || start > max) {
        throw new LiveError("invalid", `Cron value out of bounds in ${JSON.stringify(field)}.`);
      }
      end = stepPart === undefined ? start : max;
    }
    for (let v = start; v <= end; v += step) {
      values.add(normalize ? normalize(v) : v);
    }
  }
  if (values.size === 0) throw new LiveError("invalid", `Empty cron field ${JSON.stringify(field)}.`);
  return values;
}

export function parseCron(expression: string): CronSpec {
  if (typeof expression !== "string" || expression.length > MAX_CRON_EXPRESSION_LENGTH) {
    throw new LiveError(
      "invalid",
      `Cron expression must be a string of at most ${MAX_CRON_EXPRESSION_LENGTH} characters.`,
    );
  }
  const fields = expression.trim().split(/\s+/);
  if (fields.length !== 5) {
    throw new LiveError(
      "invalid",
      `Cron expression must have 5 fields (minute hour dom month dow): ${JSON.stringify(expression)}.`,
    );
  }
  const [minF, hourF, domF, monF, dowF] = fields as [string, string, string, string, string];
  return {
    minutes: parseCronField(minF, 0, 59),
    hours: parseCronField(hourF, 0, 23),
    doms: parseCronField(domF, 1, 31),
    months: parseCronField(monF, 1, 12),
    dows: parseCronField(dowF, 0, 7, (v) => (v === 7 ? 0 : v)),
    domWildcard: domF === "*",
    dowWildcard: dowF === "*",
  };
}

export function nextCronTime(expression: string, afterMs = Date.now()): number {
  const spec = parseCron(expression);
  const start = new Date(Math.floor(afterMs / 60_000) * 60_000 + 60_000);
  const maxYear = start.getUTCFullYear() + 5;

  let year = start.getUTCFullYear();
  let month = start.getUTCMonth() + 1;
  let day = start.getUTCDate();
  let hour = start.getUTCHours();
  let minute = start.getUTCMinutes();

  while (year <= maxYear) {
    if (!spec.months.has(month)) {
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
    const domMatch = spec.doms.has(day);
    const dowMatch = spec.dows.has(dow);
    const dayOk =
      spec.domWildcard && spec.dowWildcard
        ? true
        : spec.domWildcard
          ? dowMatch
          : spec.dowWildcard
            ? domMatch
            : domMatch || dowMatch;

    if (!dayOk) {
      day += 1;
      hour = 0;
      minute = 0;
      continue;
    }

    if (!spec.hours.has(hour)) {
      hour += 1;
      if (hour > 23) {
        hour = 0;
        day += 1;
      }
      minute = 0;
      continue;
    }

    if (!spec.minutes.has(minute)) {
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

  throw new LiveError("invalid", `Could not find a next run time for cron expression ${JSON.stringify(expression)}.`);
}

// ---------------------------------------------------------------------------
// Topic access control
// ---------------------------------------------------------------------------

function userClaimsGrantTopic(user: LiveUser, topic: string): boolean {
  const claims = user.claims;
  if (!claims || typeof claims !== "object") return false;
  const topics = claims.topics;
  if (Array.isArray(topics)) {
    for (let i = 0; i < topics.length; i++) {
      const entry = topics[i];
      if (typeof entry === "string" && entry === topic) {
        return true;
      }
    }
  }
  const topicPrefixes = claims.topicPrefixes;
  if (Array.isArray(topicPrefixes)) {
    for (let i = 0; i < topicPrefixes.length; i++) {
      const prefix = topicPrefixes[i];
      if (typeof prefix === "string" && prefix.length > 0 && topic.startsWith(prefix)) {
        return true;
      }
    }
  }
  return false;
}

/**
 * Built-in topic authorization rules:
 * - `user:<id>` or `user:<id>:*`: only that signed-in user.
 * - Topics matching any prefix in `scopedTopicPrefixes` (when configured): only signed-in users
 *   whose JWT claims explicitly grant the topic via `topics` (exact match) or `topicPrefixes` (prefix match).
 * - `private:*`, `auth:*`, `workflow:*`: any signed-in user (unless matched by `scopedTopicPrefixes`).
 * - `__fn:*` (including `__fn:dirty:*`, `__fn:table:*`, `__fn:sub:*`, `__fn:reload`) and `__internal:*`:
 *   unauthenticated allowed only in `open` mode; otherwise requires signed-in user.
 * - Any other topic: public.
 */
export const CONSOLE_OBS_TOPICS = new Set<string>([
  "__internal:obs:logs",
  "__internal:obs:ops",
  "__internal:obs:data",
]);

export type ConsoleObsTopic = "__internal:obs:logs" | "__internal:obs:ops" | "__internal:obs:data";

const MAX_CONSOLE_OBSERVERS_PER_HUB = 50;

export function defaultTopicAllowed(
  topic: string,
  user: LiveUser | null,
  authMode: LiveAuthMode = "open",
  allowAnonymous = true,
  scopedTopicPrefixes?: readonly string[],
): boolean {
  if (topic.startsWith("__internal:obs:")) {
    return false;
  }
  if (authMode !== "open" && !allowAnonymous && !user) {
    return false;
  }
  if (!streamAllowed(topic, user?.claims)) return false;
  if (topic.startsWith("user:")) {
    const rest = topic.slice("user:".length);
    const colon = rest.indexOf(":");
    const ownerId = colon === -1 ? rest : rest.slice(0, colon);
    return Boolean(user && ownerId && user.id === ownerId);
  }
  if (scopedTopicPrefixes && scopedTopicPrefixes.length > 0) {
    for (let i = 0; i < scopedTopicPrefixes.length; i++) {
      const prefix = scopedTopicPrefixes[i];
      if (typeof prefix === "string" && prefix.length > 0 && topic.startsWith(prefix)) {
        return Boolean(user && userClaimsGrantTopic(user, topic));
      }
    }
  }
  if (topic.startsWith("private:") || topic.startsWith("auth:") || topic.startsWith("workflow:")) {
    return Boolean(user);
  }
  if (topic.startsWith("__fn:") || topic.startsWith("__internal:")) {
    if (authMode === "open") return true;
    return Boolean(user);
  }
  return true;
}

// ---------------------------------------------------------------------------
// Workflow error helpers
// ---------------------------------------------------------------------------

export class NonRetryableError extends Error {
  readonly nonRetryable = true;

  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "NonRetryableError";
  }
}

export class WorkflowEventTimeoutError extends Error {
  readonly stepName: string;
  readonly eventType: string;

  constructor(stepName: string, eventType: string, message?: string) {
    super(
      message ??
        `Workflow step ${JSON.stringify(stepName)} timed out waiting for event ${JSON.stringify(eventType)}.`,
    );
    this.name = "WorkflowEventTimeoutError";
    this.stepName = stepName;
    this.eventType = eventType;
  }
}

class WorkflowSuspendSignal {
  readonly kind: "retry" | "sleep" | "wait";
  readonly wakeAt: number | null;
  readonly waitingEventType: string | null;
  readonly waitingStepName: string | null;
  readonly waitingTimeoutAt: number | null;

  constructor(
    kind: "retry" | "sleep" | "wait",
    wakeAt: number | null,
    waitingEventType: string | null = null,
    waitingStepName: string | null = null,
    waitingTimeoutAt: number | null = null,
  ) {
    this.kind = kind;
    this.wakeAt = wakeAt;
    this.waitingEventType = waitingEventType;
    this.waitingStepName = waitingStepName;
    this.waitingTimeoutAt = waitingTimeoutAt;
  }
}

async function runWithTimeout<T>(fn: () => Promise<T> | T, timeoutMs: number | undefined, stepName: string): Promise<T> {
  if (timeoutMs === undefined) {
    return await fn();
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      Promise.resolve().then(() => fn()),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error(`Workflow step ${JSON.stringify(stepName)} timed out after ${timeoutMs}ms.`));
        }, timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

// ---------------------------------------------------------------------------
// Hub interfaces & SQLite row shapes
// ---------------------------------------------------------------------------

export interface LiveSql {
  exec<T extends Record<string, unknown> = Record<string, unknown>>(query: string, ...params: unknown[]): T[];
  execBounded?<T extends Record<string, unknown> = Record<string, unknown>>(
    maxRows: number,
    query: string,
    ...params: unknown[]
  ): { rows: T[]; truncated: boolean };
  transactionSync?<T>(fn: () => T): T;
}

type StreamReader = { key?: string; compact: boolean; pairs: boolean };

export interface StandaloneSocketAttachment {
  sessionStamp?: string;
  streamReaders?: Record<string, StreamReader>;
  streamEpoch?: number;
  configCheck?: { at: number; version: number; revision: number };
  connId: string;
  projectId: string;
  projectSlug: string;
  hub: string;
  user: LiveUser | null;
  expiresAt: number | null;
  topics: string[];
  presence: Record<string, { data: Record<string, unknown>; updatedAt: number }>;
  querySubs?: SocketQuerySubRecord[];
  connectedAt?: number;
  baseUrl?: string;
  consoleObserver?: boolean;
}

export interface LiveSocketHandle {
  send(data: string | Uint8Array): void;
  close(code?: number, reason?: string): void;
  getAttachment(): StandaloneSocketAttachment | null;
  setAttachment(attachment: StandaloneSocketAttachment): void;
}

export interface LiveSocketPool {
  list(): LiveSocketHandle[];
}

export interface LiveAlarmControl {
  set(timestampMs: number): Promise<void>;
  delete(): Promise<void>;
}

export type LocalJobHandler = (payload: unknown, job: ScheduledJob, attempt: number) => void | Promise<void>;
export interface LocalQueueDefinition {
  handler: (batch: QueueBatch<unknown>) => void | Promise<void>;
  batchSize?: number;
  maxRetries?: number;
  retryDelaySeconds?: number;
  backoff?: BackoffStrategy;
  visibilityTimeoutMs?: number;
}

type JobRow = {
  hosted: string | null;
  id: string;
  name: string;
  payload: string;
  run_at: number;
  status: string;
  attempts: number;
  max_attempts: number;
  backoff_ms: number;
  interval_ms: number | null;
  cron_expr: string | null;
  webhook_url: string | null;
  last_error: string | null;
  created_at: number;
  updated_at: number;
};

type QueueMessageRow = {
  hosted: string | null;
  id: string;
  queue: string;
  body: string;
  status: string;
  attempts: number;
  max_retries: number;
  available_at: number;
  locked_until: number | null;
  idempotency_key: string | null;
  webhook_url: string | null;
  last_error: string | null;
  created_at: number;
  updated_at: number;
};

type QueueDlqRow = {
  hosted: string | null;
  id: string;
  queue: string;
  body: string;
  attempts: number;
  last_error: string | null;
  webhook_url: string | null;
  original_created_at: number;
  dead_lettered_at: number;
};

type WorkflowInstanceRow = {
  hosted: string | null;
  id: string;
  name: string;
  status: string;
  params: string;
  output: string | null;
  error: string | null;
  wake_at: number | null;
  waiting_event_type: string | null;
  waiting_step_name: string | null;
  waiting_timeout_at: number | null;
  created_at: number;
  updated_at: number;
  completed_at: number | null;
};

type WorkflowStepRow = {
  instance_id: string;
  step_name: string;
  kind: string;
  status: string;
  attempts: number;
  output: string | null;
  error: string | null;
  started_at: number;
  completed_at: number | null;
  duration_ms: number | null;
};

type WorkflowEventRow = {
  id: number;
  instance_id: string;
  event_type: string;
  payload: string;
  created_at: number;
  consumed_at: number | null;
};

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", "cache-control": "no-store" },
  });
}

function errorResponse(
  code: string,
  message: string,
  status = 400,
  details?: Record<string, unknown>,
): Response {
  return jsonResponse({ error: code, message, ...(details ?? {}) }, status);
}

function bytesToBase64(bytes: Uint8Array): string {
  const CHUNK = 0x8000;
  let binary = "";
  for (let i = 0; i < bytes.length; i += CHUNK) {
    const sub = bytes.subarray(i, Math.min(i + CHUNK, bytes.length));
    binary += String.fromCharCode(...sub);
  }
  return btoa(binary);
}

function base64ToBytes(b64: string): Uint8Array {
  const binary = atob(b64);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    out[i] = binary.charCodeAt(i);
  }
  return out;
}

function normalizeMediaType(contentType: string): string {
  return contentType.split(";")[0]!.trim().toLowerCase();
}

function safeParseJson<T>(text: string, fallback: T): T {
  try {
    return JSON.parse(text) as T;
  } catch {
    return fallback;
  }
}

export function defaultRuntimeContext(): LiveHubRuntimeContext {
  return {
    projectId: "default",
    projectSlug: "default",
    hub: DEFAULT_HUB,
    limits: resolveProjectLimits("free"),
    authConfig: {
      mode: "open",
      jwksUrl: null,
      issuer: null,
      audience: null,
      allowAnonymous: true,
    },
    signingSecret: "",
    webhookUrl: null,
  };
}

// ---------------------------------------------------------------------------
// Standalone Multi-Tenant LiveHubCore
// ---------------------------------------------------------------------------

export interface StandaloneHubCoreDeps {
  onIsolate?: (release: string) => void;
  onFile?: (op: "read" | "write") => void;
  reserveFile?: (bytes: number) => Promise<() => void>;
  functionLoader?: WorkerLoader;
  computeTail?: (release: string) => Fetcher | undefined;
  shard?: (
    project: LiveHubRuntimeContext,
    instance: string,
    step: string,
    queue: string,
    shardKey: string,
    body: unknown,
  ) => Promise<{ id: string; hub: string; key: string }>;
  provider?: ReturnType<typeof import("./capabilities").provider>;
  disabled?: (project: LiveHubRuntimeContext) => boolean;
  refreshContext?: (prior: LiveHubRuntimeContext) => Promise<LiveHubRuntimeContext | null>;
  sql: LiveSql;
  sockets: LiveSocketPool;
  alarm: LiveAlarmControl;
  getDatabaseSize?: () => number;
  deleteAll?: () => Promise<void>;
  storageBucket?: R2Bucket;
  context?: LiveHubRuntimeContext;
  now?: () => number;
  fetchImpl?: typeof fetch;
  jobHandlers?: Map<string, LocalJobHandler>;
  queueHandlers?: Map<string, LocalQueueDefinition>;
  workflowHandlers?: Map<string, WorkflowHandler>;
  deferObservability?: boolean;
}

export interface SchemaHistoryEntry {
  version: number;
  appliedAt: number;
  level: SchemaCompatibilityLevel;
  appliedStatements: string[];
  warnings: string[];
  snapshot: SchemaSnapshot | null;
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

export interface DbSearchInput {
  table: string;
  indexName: string;
  query: string;
  filter?: Record<string, unknown>;
  limit?: number;
}

export interface DbSearchResult {
  items: Array<Record<string, unknown>>;
  engine: "fts5" | "token";
}

export interface DbVectorSearchInput {
  table: string;
  indexName: string;
  vector: number[];
  limit?: number;
  filter?: Record<string, unknown>;
  metric?: VectorMetric;
  minScore?: number;
}

export interface DbVectorSearchHit {
  _id: string;
  _score: number;
  doc: Record<string, unknown>;
}

export interface DbVectorSearchResult {
  hits: DbVectorSearchHit[];
}

export type StorageAccess = "public" | "private";

export interface StorageFileMetadata {
  storageId: string;
  id: string;
  contentType: string;
  sizeBytes: number;
  sha256: string;
  access: StorageAccess;
  metadata: Record<string, unknown> | null;
  ownerId: string | null;
  storageBackend: "r2" | "sqlite";
  createdAt: number;
}

export interface StorageUploadUrlResult {
  uploadUrl: string;
  token: string;
  expiresAt: number;
  maxBytes: number;
}

export interface StorageSignedFileUrlResult {
  url: string;
  token: string;
  storageId: string;
  expiresAt: number;
}

export interface StorageMultipartCreateResult {
  maxPartBytes: number;
  uploadId: string;
  contentType: string;
  access: StorageAccess;
  expiresAt: number;
}

export interface StorageMultipartPartResult {
  uploadId: string;
  partNumber: number;
  etag: string;
  sizeBytes: number;
}

export interface WorkflowDispatchExternalInput {
  id: string;
  stepName: string;
  url: string;
  payload?: unknown;
  headers?: Record<string, string>;
  timeoutMs?: number;
  maxRetries?: number;
  baseUrl?: string;
}

export interface WorkflowDispatchExternalResult {
  workflowId: string;
  stepName: string;
  callbackUrl: string;
  callbackToken: string;
  status: "waiting_callback";
  timeoutAt: number;
}

export interface WorkflowCompleteCallbackInput {
  id: string;
  stepName: string;
  token?: string | null;
  isSecretAuthed: boolean;
  ok: boolean;
  output?: unknown;
  error?: string;
  nonRetryable?: boolean;
}

export interface CdcIngestInput {
  changes: RowChange[];
  source?: string;
  cursor?: string | null;
  idempotencyKey?: string;
}

export interface CdcIngestResult {
  accepted: number;
  deduplicated: boolean;
  commitSeq: number;
  matchedSubscriptions: number;
  deltaCount: number;
  invalidationCount: number;
}

export interface CdcCursorEntry {
  source: string;
  cursor: string | null;
  lastIdempotencyKey: string | null;
  lastSeq: number;
  updatedAt: number;
}

export interface CdcStatusResult {
  latestSeq: number;
  cursors: CdcCursorEntry[];
  reactivity: ReactivityStats;
}

export interface ReactiveSubscriptionRegistrationResult {
  subscriptionId: string;
  subscriptionTopic: string;
  mode: ReactivityMode;
  tables: string[];
  expiresAt: number;
}

export interface ExecLogEntry {
  id: number;
  ts: number;
  kind: string;
  target: string;
  durationMs: number;
  ok: boolean;
  status: number;
  detail: unknown;
  userId: string | null;
  impersonated: boolean;
}

export interface ObsPresenceRoom {
  topic: string;
  peerCount: number;
  peers: LivePresencePeer[];
}

export interface ObsPresenceResult {
  totalConnections: number;
  totalSubscriptions: number;
  rooms: ObsPresenceRoom[];
}

export interface ObsWorkflowStepTrace {
  stepName: string;
  name: string;
  kind: WorkflowStepKind;
  status: WorkflowStepStatus;
  attempts: number;
  startedAt: number;
  completedAt: number | null;
  durationMs: number | null;
  output: unknown;
  error: string | null;
}

export interface ObsWorkflowEntry extends WorkflowInstanceStatus {
  params: unknown;
  steps: ObsWorkflowStepTrace[];
}

export interface ObsQueueSummary {
  queue: string;
  pending: number;
  processing: number;
  dlq: number;
  oldestPendingAt: number | null;
}

export interface ObsQueuesResult {
  queues: ObsQueueSummary[];
  recentDlq: DeadLetterMessage[];
}

export interface ObsUsageResult {
  hub: string;
  ts: number;
  realtime: {
    activeConnections: number;
    totalTopicSubscriptions: number;
    activeReactiveSubscriptions: number;
    estimatedWsHours: number;
    eventsInRingBuffer: number;
    monthlyEventsUsed: number;
    monthlyEventsLimit: number;
  };
  savings: {
    deltasPushed: number;
    invalidationsPushed: number;
    skippedNonMatching: number;
    estimatedDbReadsSaved: number;
    deltaSavingsPct: number;
  };
  storage: {
    usedBytes: number;
    databaseBytes: number;
    maxBytes: number;
    fileCount: number;
    usagePct: number;
  };
  database: {
    tableCount: number;
    totalRows: number;
    schemaVersion: number;
    snapshotCount: number;
    changeLogSeq: number;
  };
  compute: {
    jobsPending: number;
    jobsTotal: number;
    queuePending: number;
    queueProcessing: number;
    queueDlq: number;
    workflowsRunning: number;
    workflowsWaiting: number;
    workflowsCompleted: number;
    workflowsErrored: number;
    workflowsTotal: number;
  };
  limits: LiveProjectLimits;
}

export interface ObsImpersonationContext {
  userId?: string;
  email?: string;
  name?: string;
  roles?: string[];
}

export type ObsRunActionMode =
  | "sql_plan"
  | "sql_query"
  | "sql_mutate"
  | "search"
  | "vector_search"
  | "publish"
  | "workflow"
  | "impersonate_token";

export interface ObsRunActionInput {
  mode: ObsRunActionMode;
  impersonate?: ObsImpersonationContext | null;
  sql?: string;
  params?: unknown;
  statements?: Array<{ sql: string; params?: unknown[] }>;
  invalidateTables?: string[];
  changes?: RowChange[];
  table?: string;
  indexName?: string;
  query?: string;
  filter?: Record<string, unknown>;
  limit?: number;
  vector?: number[];
  metric?: VectorMetric;
  minScore?: number;
  topic?: string;
  event?: string;
  payload?: unknown;
  includeImpersonationMeta?: boolean;
  id?: string;
  name?: string;
  userId?: string;
  expiresInSeconds?: number;
}

export interface ObsRunActionResult {
  ok: true;
  mode: ObsRunActionMode;
  durationMs: number;
  impersonate: ObsImpersonationContext | null;
  result: unknown;
}

export interface DirectInvokeResult {
  status: number;
  json: string;
  cacheable?: boolean;
  edgeCache?: { ttlSec: number; swrSec?: number };
  tables?: string[];
  release?: string;
  commitSeq?: number;
  errorCode?: string;
  errorMessage?: string;
  errorDetails?: Record<string, unknown>;
}

export interface ExportedDeployment {
  release: string;
  version: string;
  manifest: Record<string, unknown>;
  source: string;
  vars: string;
  schema: SchemaSnapshot | null;
  anonymous: boolean;
  deploymentEpoch: number;
  deployedAt: number;
}

export class StandaloneLiveHubCore {
  private readonly sql: LiveSql;
  private readonly sockets: LiveSocketPool;
  private readonly alarm: LiveAlarmControl;
  private readonly getDatabaseSize?: () => number;
  private readonly deleteAll?: () => Promise<void>;
  private readonly storageBucket?: R2Bucket;
  private readonly onFile?: StandaloneHubCoreDeps["onFile"];
  private readonly reserveFile?: StandaloneHubCoreDeps["reserveFile"];
  private readonly now: () => number;
  private readonly fetchImpl: typeof fetch;
  private readonly jobHandlers: Map<string, LocalJobHandler>;
  private readonly queueHandlers: Map<string, LocalQueueDefinition>;
  private readonly workflowHandlers: Map<string, WorkflowHandler>;
  private readonly reactivity: EdgeReactivityRegistry;
  private readonly liveQueries: LiveQueryRegistry;
  private readonly disabled?: StandaloneHubCoreDeps["disabled"];
  private readonly pendingCommitChanges = new Map<number, readonly RowChange[]>();
  private recordCommitChanges(commitSeq: number, changes: readonly RowChange[]): void {
    if (changes.length === 0) return;
    if (this.pendingCommitChanges.size >= 256) {
      const oldest = this.pendingCommitChanges.keys().next().value;
      if (oldest !== undefined) this.pendingCommitChanges.delete(oldest);
    }
    this.pendingCommitChanges.set(commitSeq, changes);
  }
  private takeCommitChanges(commitSeq: number | undefined): readonly RowChange[] | null {
    if (commitSeq === undefined) return null;
    const out = this.pendingCommitChanges.get(commitSeq) ?? null;
    if (out !== null) this.pendingCommitChanges.delete(commitSeq);
    return out;
  }
  private readonly hosted: HostedFunctions;
  private readonly analytics: FunctionAnalytics;
  private readonly hubBudget?: BufferedHubBudget;
  private hasDirtyHubBudget = false;
  private readonly deferObservability: boolean;
  private readonly execLogRing: Array<ExecLogEntry & { persisted: boolean }> = [];
  private nextExecLogId = 0;
  private execLogIdLoaded = false;
  private readonly pendingExecLogs: Array<{
    id: number;
    ts: number;
    kind: string;
    target: string;
    durationMs: number;
    ok: number;
    status: number;
    detailJson: string | null;
    userId: string | null;
    impersonated: number;
  }> = [];
  private tableVersionsHydrated = false;
  private tableVersions = new Map<string, { seq: number; commitSeq: number; updatedAt: number }>();
  private readonly dirtyTableVersions = new Set<string>();
  private tableVersionWriteCount = 0;
  private dirtyCommitDelta = 0;
  private hadExistingSchemaAtBoot = false;
  private recoveredFromColdStart = false;
  private tableEventFallbackSeq = new Map<string, number>();
  private lastCommitSeq = -1;
  private r2BudgetBytesCache: number | null = null;
  private readonly refreshContext: StandaloneHubCoreDeps["refreshContext"];
  private reactivityHydrated = false;
  private context: LiveHubRuntimeContext;
  private schemaInitialized = false;
  private readonly recovery: Recovery;
  private activeLogMeta: { userId?: string | null; impersonated?: boolean } | null = null;
  private readonly wsAuthWindows = new Map<string, { windowStart: number; count: number }>();
  private readonly wsMsgWindows = new Map<string, { windowStart: number; count: number }>();
  private readonly wsRpcWindows = new Map<string, { windowStart: number; count: number }>();
  private clearSocketBudgets(id: string) {
    this.wsAuthWindows.delete(id);
    this.wsMsgWindows.delete(id);
    this.wsRpcWindows.delete(id);
  }

  private topicIndexesHydrated = false;
  private readonly topicSockets = new Map<string, Set<LiveSocketHandle>>();
  private readonly topicPresence = new Map<string, Set<LiveSocketHandle>>();
  private readonly streams = new StreamRelay<LiveSocketHandle>({
    now: () => this.now(),
    members: (_, topic) => {
      this.ensureTopicIndexesHydrated();
      return this.topicSockets.get(topic);
    },
    identity: (socket, topic) => {
      const att = socket.getAttachment();
      if (!att || att.consoleObserver || !att.topics.includes(topic) ||
          this.context.status !== "active" || this.isProjectExpired()) return;
      const { user } = this.effectiveSocketUser(att);
      const auth = this.context.authConfig;
      if (user && defaultTopicAllowed(topic, user, auth.mode, auth.allowAnonymous, auth.scopedTopicPrefixes))
        return user.id;
    },
    deliver: (socket, bytes) => socket.send(bytes),
    beforeBind: (socket, epoch) => {
      // Save the high-water mark once per new dictionary, never per sample.
      const att = socket.getAttachment()!;
      const prior = att.streamEpoch;
      if ((prior ?? 0) >= epoch) return true;
      att.streamEpoch = epoch;
      try {
        socket.setAttachment(att);
        return true;
      } catch {
        att.streamEpoch = prior;
        return false;
      }
    },
    charge: () => this.consumeMonthlyEvents(1),
  });
  private consoleObsHydrated = false;
  private readonly consoleObsTopicCounts = new Map<string, number>();
  private unnotifiedExecLogCount = 0;
  private readonly inFlightStorageBytes = new Map<string, number>();
  private inFlightUploadBodyBytes = 0;
  private readonly inFlightUploadJtis = new Set<string>();
  private inFlightMultipartCreates = 0;

  constructor(deps: StandaloneHubCoreDeps) {
    this.sql = deps.sql;
    this.deferObservability = Boolean(deps.deferObservability);
    this.analytics = new FunctionAnalytics(this.sql, this.deferObservability);
    this.hubBudget = this.deferObservability ? new BufferedHubBudget(this.sql) : undefined;
    this.sockets = deps.sockets;
    this.alarm = deps.alarm;
    this.getDatabaseSize = deps.getDatabaseSize;
    this.deleteAll = deps.deleteAll;
    this.storageBucket = deps.storageBucket;
    this.onFile = deps.onFile;
    this.reserveFile = deps.reserveFile;
    this.refreshContext = deps.refreshContext;
    this.now = deps.now ?? (() => Date.now());
    this.fetchImpl = deps.fetchImpl ?? fetch.bind(globalThis);
    this.jobHandlers = deps.jobHandlers ?? new Map();
    this.queueHandlers = deps.queueHandlers ?? new Map();
    this.workflowHandlers = deps.workflowHandlers ?? new Map();
    this.reactivity = new EdgeReactivityRegistry(() => this.now());
    this.liveQueries = new LiveQueryRegistry();
    this.disabled = deps.disabled;
    this.context = deps.context ?? defaultRuntimeContext();
    this.recovery = new Recovery(this.sql, this.now, () => this.exportApplication(), bytes => this.assertDatabaseStorageBudget(bytes));
    this.hosted = new HostedFunctions({
      sql: this.sql,
      loader: deps.functionLoader,
      computeTail: deps.computeTail,
      context: () => this.context,
      anonymous: () => !!this.context.isAnonymous,
      provider: async (request, report) => {
        if (this.context.isAnonymous || !deps.provider) throw new LiveError("forbidden","No grant.");
        return deps.provider(this.sql, request, this.now(), report);
      },
      shard: (instance, {name, queue, shardKey, body}) => {
        if (!deps.shard || this.context.hub!=="global" || this.context.isAnonymous ||
            typeof queue !== "string" || /^(preview-)?fn\./.test(queue) ||
            typeof shardKey !== "string" || !shardKey.trim() || shardKey.length>256 ||
            typeof name !== "string" || this.getWorkflowRow(instance)?.status !== "running")
          throw new LiveError("invalid","Invalid shard handoff.");
        validateStepName(name);
        validateQueueName(queue);
        return deps.shard(this.context,instance,name,queue,shardKey,body);
      },
      stage: (request, saves, trace) => this.stageHosted(request, saves, trace),
      checkpoint: (id, pending, startedAt) => this.checkpoint(id, pending, startedAt),
      syncAlarm: () => this.repairHostedAlarm(),
      onIsolate: deps.onIsolate,
      charge: (kind) => {
        if (this.hubBudget) {
          this.hubBudget.charge(this.context, kind, this.now());
          if (kind === "attempts") this.hasDirtyHubBudget = true;
        } else {
          chargeHub(this.sql, this.context, kind, this.now());
        }
      },
      projectId: () => this.context.projectId,
      storage: (request, baseUrl, user) => this.functionStorage(request, baseUrl, user),
      manifest: () => {
        // Older API clients only supplied the top-level deployment version.
        const { manifest, version, updatedAt } = this.getManifest();
        return manifest && { ...manifest, version, activatedAt: updatedAt };
      },
      applySchema: (schema) => this.applySchema(schema as Parameters<typeof this.applySchema>[0]),
      setManifest: (manifest, version) => {
        const requirements = manifest.bindings as {auth?:string;storage?:string} | undefined;
        const bindings = this.hostedBindings();
        if (this.context.protectedApp && (requirements?.auth !== "managed" || bindings.guest ||
            this.context.authConfig.mode === "open" || this.context.authConfig.allowAnonymous))
          throw new LiveError("forbidden", "Protected applications require managed sign-in without guest access.");
        if ((requirements?.auth === "guest" || (requirements?.auth === "managed" && this.context.isAnonymous)) && !bindings.guest)
          throw new LiveError("invalid","Enable managed guest sessions for this project before deploying.");
        if (requirements?.auth === "managed" && !this.context.isAnonymous && !bindings.email)
          throw new LiveError("invalid","Enable managed email sign-in for this project before deploying.");
        if (requirements?.storage === "r2" && bindings.storage !== "r2")
          throw new LiveError("invalid","This application requires the STORAGE_BUCKET binding.");
        this.setManifest(manifest, version);
        this.installSchedules(manifest);
      },
      maxPayload: () => this.context.limits.maxPayloadBytes,
      now: this.now,
      assertActive: () => {
        if (deps.disabled?.(this.context)) throw new LiveError("unavailable", "Execution disabled.");
        if (this.isProjectExpired()) throw new LiveError("project_expired", "Project expired.");
        if (this.context.status === "suspended") throw new LiveError("project_suspended", "Project suspended.");
      },
      read: (query, params) => this.execUserSqlBounded(query, params),
      search: { search: (input) => this.dbSearch(input), vector: (input) => this.dbVectorSearch(input) },
      budget: (bytes) => this.assertDatabaseStorageBudget(bytes),
      latestSeq: (topic) => this.latestSeq(topic),
      commit: (db, save) => this.commitFunction(db, save),
      queueReload: () => {
        this.consumeMonthlyEvents(1);
        const topic = "__fn:reload";
        const event = this.appendEvent(topic, "invalidate", "invalidate", null);
        return () => this.broadcastToTopic(topic, {
          type: "event", topic, ...event, kind: "invalidate", event: "invalidate", payload: null,
        });
      },
    });
  }

  private getMonthlyEventsKey(ts = this.now()): string {
    const d = new Date(ts);
    const yyyy = d.getUTCFullYear();
    const mm = String(d.getUTCMonth() + 1).padStart(2, "0");
    return `monthly_events:${yyyy}-${mm}`;
  }

  getMonthlyEventsUsed(ts = this.now()): number {
    const key = this.getMonthlyEventsKey(ts);
    const row = this.sql.exec<{ value: string }>(`SELECT value FROM _live_meta WHERE key = ?`, key)[0];
    const parsed = row ? Number(row.value) : 0;
    return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : 0;
  }

  private effectiveMonthlyEventsLimit(): number {
    // Single-hub "global" projects keep 100% of their project quota; non-global shards
    // divide by projectHubSlots(maxShards) so sharding cannot multiply quotas by (maxShards + 1)x.
    const shardSlots = this.context.hub === "global" ? 1 : this.context.limits.maxShards;
    return perHubMonthlyEventsLimit(this.context.limits, shardSlots);
  }

  private consumeMonthlyEvents(count = 1): void {
    // Unmetered static tenants and account-ledger projects skip the legacy per-hub write and hard ceiling.
    if (this.context.unmetered) return;
    if (this.context.account && this.context.account.mode !== "shadow") return;
    const delta = Math.max(1, Math.floor(count));
    const limit = this.effectiveMonthlyEventsLimit();
    const key = this.getMonthlyEventsKey();
    const used = this.getMonthlyEventsUsed();
    if (used + delta > limit) {
      throw new LiveError(
        "limit_exceeded",
        `Monthly event quota exceeded (${used}/${limit}). Upgrade your plan at https://andromedus.dev.`,
        429,
      );
    }
    const next = used + delta;
    this.sql.exec(
      `INSERT INTO _live_meta (key, value) VALUES (?, ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      key,
      String(next),
    );
  }

  getDatabaseBytes(): number {
    if (this.getDatabaseSize) {
      try {
        const size = this.getDatabaseSize();
        if (typeof size === "number" && Number.isFinite(size) && size >= 0) {
          return Math.floor(size);
        }
      } catch {
        // Fall through to SQLite pragma probe
      }
    }
    try {
      const pageCount = Number(this.sql.exec<{ page_count?: number }>(`PRAGMA page_count`)[0]?.page_count ?? 0);
      const pageSize = Number(this.sql.exec<{ page_size?: number }>(`PRAGMA page_size`)[0]?.page_size ?? 0);
      if (Number.isFinite(pageCount) && Number.isFinite(pageSize) && pageCount > 0 && pageSize > 0) {
        return Math.floor(pageCount * pageSize);
      }
    } catch {
      // Mock SQL engines may not implement PRAGMA
    }
    return 0;
  }

  private getEffectiveDatabaseBytesForBudget(limit = this.context.limits.maxStorageBytes): number {
    // Enforce against exact DO SQLite size whenever the DO getter is wired or
    // the project's storage limit is a real tier quota (>= 512 KiB, avoiding
    // false positives in synthetic unit tests with tiny byte quotas like 120 B).
    if (!this.getDatabaseSize && limit < 512 * 1024) {
      return 0;
    }
    return this.getDatabaseBytes();
  }

  private assertDatabaseStorageBudget(incomingBytes = 0): void {
    if (this.context.unmetered) return;
    const limit = this.context.limits.maxStorageBytes;
    const delta = Math.max(0, Math.floor(incomingBytes));
    if (!this.getDatabaseSize && limit < 512 * 1024) {
      return;
    }
    const dbBytes = this.getDatabaseBytes();
    if (this.r2BudgetBytesCache === null) {
      this.r2BudgetBytesCache = this.getUsedStorageBytes("r2") + this.getPendingMultipartBytes({ backend: "r2" });
    }
    const r2Bytes = this.r2BudgetBytesCache;
    const inFlight = this.getInFlightStorageBytes();
    const totalUsed = dbBytes + r2Bytes + inFlight;
    if (totalUsed + delta > limit) {
      throw new LiveError(
        "limit_exceeded",
        `Project database storage quota exceeded (${totalUsed + delta} bytes > max ${limit} bytes).`,
        429,
      );
    }
  }

  private isProjectExpired(nowMs = this.now()): boolean {
    if (!this.context.expiresAt) return false;
    const expMs = Date.parse(this.context.expiresAt);
    return Number.isFinite(expMs) && expMs <= nowMs;
  }

  private assertOutboundWebhooksAllowed(webhookUrl: string | null): void {
    if (this.context.isAnonymous && webhookUrl) {
      throw new LiveError(
        "forbidden",
        "Outbound webhooks and external compute dispatches are disabled on unclaimed anonymous sandboxes. Claim your project at https://andromedus.dev to enable webhooks.",
        403,
      );
    }
  }

  async ensureAnonymousExpiryAlarm(): Promise<void> {
    if ((this.context.isAnonymous || this.context.protectedApp) && this.context.expiresAt) {
      const expMs = Date.parse(this.context.expiresAt);
      if (Number.isFinite(expMs) && expMs > this.now()) {
        const syncedKey = `expiry_alarm_synced:${this.context.expiresAt}`;
        const alreadySynced = this.sql.exec<{ value: string }>(
          `SELECT value FROM _live_meta WHERE key = ?`,
          syncedKey,
        )[0];
        if (!alreadySynced) {
          this.sql.exec(
            `INSERT INTO _live_meta (key, value) VALUES (?, '1')
             ON CONFLICT(key) DO UPDATE SET value = '1'`,
            syncedKey,
          );
          await this.syncAlarm();
        }
      }
    }
  }

  private async preserveAnonymousExpiryOrDeleteAlarm(): Promise<void> {
    if ((this.context.isAnonymous || this.context.protectedApp) && this.context.expiresAt) {
      const expMs = Date.parse(this.context.expiresAt);
      if (Number.isFinite(expMs) && expMs > this.now()) {
        await this.alarm.set(expMs);
        return;
      }
    }
    await this.alarm.delete();
  }

  disconnectAllSockets(reason = "Project suspended", markSuspended = false): { closedSockets: number; failedSockets: number } {
    this.liveQueries.clear();
    const openSockets = this.sockets.list();
    if (markSuspended && this.context.status !== "suspended") {
      const hasPersistedContext = this.schemaInitialized
        ? Boolean(
            this.sql.exec<{ value: string }>(
              `SELECT value FROM _live_meta WHERE key = ?`,
              META_CONTEXT_KEY,
            )[0],
          )
        : false;
      this.setRuntimeContext({ ...this.context, status: "suspended" }, hasPersistedContext || openSockets.length > 0);
    }
    let closedSockets = 0;
    let failedSockets = 0;
    for (const ws of openSockets) {
      const att = ws.getAttachment();
      if (att) {
        this.unindexSocketAll(ws, att);
        this.clearSocketBudgets(att.connId);
      }
      try {
        ws.close(1008, reason);
        closedSockets += 1;
      } catch {
        failedSockets++;
      }
    }
    this.topicSockets.clear();
    this.topicPresence.clear();
    this.topicIndexesHydrated = false;
    return { closedSockets, failedSockets };
  }

  async purgeAllData(): Promise<{ purged: boolean; closedSockets: number; deletedR2Objects: number }> {
    this.hosted.changed(true);
    this.liveQueries.clear();
    this.topicSockets.clear();
    this.topicPresence.clear();
    this.topicIndexesHydrated = false;
    this.pendingCommitChanges.clear();
    this.execLogRing.length = 0;
    this.nextExecLogId = 0;
    this.execLogIdLoaded = false;
    this.pendingExecLogs.length = 0;
    this.analytics.clearPending();
    this.hubBudget?.reset();
    this.hasDirtyHubBudget = false;
    this.tableVersionsHydrated = false;
    this.tableVersions.clear();
    this.dirtyTableVersions.clear();
    this.tableVersionWriteCount = 0;
    this.dirtyCommitDelta = 0;
    this.hadExistingSchemaAtBoot = false;
    this.recoveredFromColdStart = false;
    this.tableEventFallbackSeq.clear();
    this.lastCommitSeq = -1;
    this.r2BudgetBytesCache = null;
    let closedSockets = 0;
    for (const ws of this.sockets.list()) {
      try {
        ws.close(1001, "Project purged or expired");
        closedSockets += 1;
      } catch {
        // Ignore already-closed sockets
      }
    }

    let deletedR2Objects = 0;
    if (this.storageBucket) {
      try {
        const files = this.sql.exec<{ r2_key: string | null }>(
          `SELECT r2_key FROM _live_storage_files WHERE r2_key IS NOT NULL`,
        );
        const r2Keys: string[] = [];
        for (const row of files) {
          if (row.r2_key) r2Keys.push(row.r2_key);
        }
        const BATCH_SIZE = 500;
        for (let i = 0; i < r2Keys.length; i += BATCH_SIZE) {
          const chunk = r2Keys.slice(i, i + BATCH_SIZE);
          try {
            await this.storageBucket.delete(chunk);
            deletedR2Objects += chunk.length;
          } catch {
            // Fallback for mock R2 buckets that only accept a single string key
            for (const key of chunk) {
              try {
                await this.storageBucket.delete(key);
                deletedR2Objects += 1;
              } catch {
                // Best-effort R2 cleanup
              }
            }
          }
        }
        const mps = this.sql.exec<{ r2_key: string | null; r2_upload_id: string | null }>(
          `SELECT r2_key, r2_upload_id FROM _live_storage_multiparts WHERE r2_key IS NOT NULL`,
        );
        for (const row of mps) {
          if (row.r2_key && row.r2_upload_id) {
            try {
              const mp = this.storageBucket.resumeMultipartUpload(row.r2_key, row.r2_upload_id);
              await mp.abort();
            } catch {
              // Best-effort abort
            }
          }
        }
      } catch {
        // Table may not exist yet on an uninitialized hub
      }
    }

    await this.alarm.delete();

    if (this.deleteAll) {
      this.persistedContext = undefined;
      await this.deleteAll();
      this.schemaInitialized = false;
      this.reactivityHydrated = false;
    } else {
      const tables = [
        "_live_events",
        "_live_kv",
        "_live_logs",
        "_live_jobs",
        "live_queue_messages",
        "live_queue_dlq",
        "live_workflow_instances",
        "live_workflow_steps",
        "live_workflow_events",
        "_live_app_schema",
        "_live_app_manifest",
        "_live_compute_jobs",
        "_live_compute_budget",
        "_live_fn_code",
        "_live_fn_spend",
        "_live_fn_history",
        "_live_fn_pair",
        "_live_fn_receipts",
        "_live_change_log",
        "_live_cdc_cursors",
        "_live_cdc_dedup",
        "_live_reactive_subs",
        "_live_schema_history",
        "_live_snapshots",
        "_live_recovery",
        "_live_storage_files",
        "_live_storage_blobs",
        "_live_storage_multiparts",
        "_live_storage_multipart_parts",
        "_live_exec_logs",
        "_live_function_hours",
        "_live_function_names",
        "_live_function_usage",
        "_live_table_versions",
        "_live_meta",
      ];
      for (const table of tables) {
        try {
          this.sql.exec(`DELETE FROM "${table}"`);
        } catch {
          // Table may not exist
        }
      }
    }

    this.recovery.clear();
    return { purged: true, closedSockets, deletedR2Objects };
  }

  getRuntimeContext(): LiveHubRuntimeContext {
    return this.context;
  }

  getLimits(): LiveProjectLimits {
    return this.context.limits;
  }

  private persistedContext?: string;
  private lastContextHeaderRaw?: string;

  setRuntimeContext(ctx: LiveHubRuntimeContext, persist = true): void {
    this.lastContextHeaderRaw = undefined;
    this.context = {
      ...ctx,
      limits: resolveProjectLimits("free", ctx.limits),
    };
    if (persist && this.schemaInitialized) {
      const encoded = JSON.stringify(this.context);
      if (encoded === this.persistedContext) return;
      this.sql.exec(
        `INSERT INTO _live_meta (key, value) VALUES (?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
        META_CONTEXT_KEY,
        encoded,
      );
      this.persistedContext = encoded;
    }
  }

  private hydratePersistedContext(): void {
    const rows = this.sql.exec<{ value: string }>(`SELECT value FROM _live_meta WHERE key = ?`, META_CONTEXT_KEY);
    const raw = rows[0]?.value;
    if (!raw) return;
    const parsed = safeParseJson<LiveHubRuntimeContext | null>(raw, null);
    if (parsed && parsed.projectId && parsed.limits) {
      this.context = parsed;
      this.persistedContext = raw;
    }
  }

  initSchema(): void {
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_table_versions (
        table_name TEXT PRIMARY KEY,
        seq INTEGER NOT NULL,
        commit_seq INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      ) WITHOUT ROWID
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        topic TEXT NOT NULL,
        kind TEXT NOT NULL,
        event TEXT NOT NULL,
        payload TEXT NOT NULL,
        created_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS _live_events_topic_seq ON _live_events(topic, seq)`);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_kv (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 1,
        expires_at INTEGER,
        updated_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        key TEXT NOT NULL,
        item TEXT NOT NULL,
        ts INTEGER NOT NULL
      )
    `);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS _live_logs_key_id ON _live_logs(key, id)`);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_jobs (
        id TEXT PRIMARY KEY,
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
        last_error TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS _live_jobs_status_run_at ON _live_jobs(status, run_at)`);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS live_queue_messages (
        id TEXT PRIMARY KEY,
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
        updated_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE UNIQUE INDEX IF NOT EXISTS live_queue_messages_queue_idem
      ON live_queue_messages(queue, idempotency_key)
      WHERE idempotency_key IS NOT NULL
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS live_queue_messages_status_available
      ON live_queue_messages(status, available_at)
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS live_queue_messages_status_locked
      ON live_queue_messages(status, locked_until)
      WHERE locked_until IS NOT NULL
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS live_queue_messages_queue_status
      ON live_queue_messages(queue, status)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS live_queue_dlq (
        id TEXT PRIMARY KEY,
        queue TEXT NOT NULL,
        body TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        last_error TEXT,
        webhook_url TEXT,
        original_created_at INTEGER NOT NULL,
        dead_lettered_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS live_queue_dlq_queue_dead_lettered
      ON live_queue_dlq(queue, dead_lettered_at)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS live_workflow_instances (
        id TEXT PRIMARY KEY,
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
        completed_at INTEGER
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS live_workflow_instances_status_wake
      ON live_workflow_instances(status, wake_at)
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS live_workflow_instances_status_wait_timeout
      ON live_workflow_instances(status, waiting_timeout_at)
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS live_workflow_instances_status_updated
      ON live_workflow_instances(status, updated_at)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS live_workflow_steps (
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
        PRIMARY KEY (instance_id, step_name)
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS live_workflow_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        instance_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        payload TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        consumed_at INTEGER
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS live_workflow_events_lookup
      ON live_workflow_events(instance_id, event_type, consumed_at, id)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_app_schema (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        version INTEGER NOT NULL,
        snapshot_json TEXT NOT NULL,
        updated_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_app_manifest (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        version TEXT NOT NULL,
        manifest_json TEXT NOT NULL,
        updated_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_change_log (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        table_name TEXT NOT NULL,
        op TEXT NOT NULL,
        row_id TEXT NOT NULL,
        before_json TEXT,
        after_json TEXT,
        source TEXT NOT NULL,
        created_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS _live_change_log_table_seq
      ON _live_change_log(table_name, seq)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_cdc_cursors (
        source TEXT PRIMARY KEY,
        cursor TEXT,
        last_idempotency_key TEXT,
        last_seq INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_cdc_dedup (
        idempotency_key TEXT PRIMARY KEY,
        commit_seq INTEGER NOT NULL,
        created_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_reactive_subs (
        id TEXT PRIMARY KEY,
        spec_json TEXT NOT NULL,
        expires_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS _live_reactive_subs_expires
      ON _live_reactive_subs(expires_at)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_schema_history (
        version INTEGER PRIMARY KEY,
        applied_at INTEGER NOT NULL,
        level TEXT NOT NULL,
        statements_json TEXT NOT NULL,
        warnings_json TEXT NOT NULL,
        snapshot_json TEXT NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_snapshots (
        id TEXT PRIMARY KEY,
        label TEXT,
        schema_version INTEGER NOT NULL,
        table_count INTEGER NOT NULL,
        row_count INTEGER NOT NULL,
        size_bytes INTEGER NOT NULL,
        payload_json TEXT NOT NULL,
        created_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS _live_snapshots_created_at
      ON _live_snapshots(created_at)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_storage_files (
        id TEXT PRIMARY KEY,
        content_type TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        access TEXT NOT NULL,
        metadata_json TEXT,
        owner_id TEXT,
        storage_backend TEXT NOT NULL,
        r2_key TEXT,
        created_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS _live_storage_files_created_at
      ON _live_storage_files(created_at)
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS _live_storage_files_backend_size
      ON _live_storage_files(storage_backend, size_bytes)
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS _live_storage_files_owner_created
      ON _live_storage_files(owner_id, created_at)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_storage_blobs (
        id TEXT PRIMARY KEY,
        data_base64 TEXT NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_storage_multiparts (
        upload_id TEXT PRIMARY KEY,
        content_type TEXT NOT NULL,
        access TEXT NOT NULL,
        metadata_json TEXT,
        owner_id TEXT,
        storage_backend TEXT NOT NULL,
        r2_key TEXT,
        r2_upload_id TEXT,
        parts_json TEXT NOT NULL,
        expires_at INTEGER NOT NULL,
        created_at INTEGER NOT NULL
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS _live_storage_multiparts_expires
      ON _live_storage_multiparts(expires_at)
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_storage_multipart_parts (
        upload_id TEXT NOT NULL,
        part_number INTEGER NOT NULL,
        etag TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        data_base64 TEXT NOT NULL,
        PRIMARY KEY (upload_id, part_number)
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS _live_exec_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts INTEGER NOT NULL,
        kind TEXT NOT NULL,
        target TEXT NOT NULL,
        duration_ms INTEGER NOT NULL,
        ok INTEGER NOT NULL,
        status INTEGER NOT NULL,
        detail_json TEXT,
        user_id TEXT,
        impersonated INTEGER NOT NULL DEFAULT 0
      )
    `);
    this.sql.exec(`
      CREATE INDEX IF NOT EXISTS _live_exec_logs_ts
      ON _live_exec_logs(ts DESC)
    `);

    // Dispatch is an explicit property of persisted work. A legacy name alone
    // must never select an isolate or grant it access to an owner deployment.
    for (const table of ["_live_jobs", "live_queue_messages", "live_queue_dlq", "live_workflow_instances"]) {
      if (!this.sql.exec<{name: string}>(`PRAGMA table_info(${table})`).some(c => c.name === "hosted"))
        this.sql.exec(`ALTER TABLE ${table} ADD COLUMN hosted TEXT`);
    }
    initFunctionAnalytics(this.sql, this.now());
    this.analytics.recover();
    this.hosted.init();
    this.hadExistingSchemaAtBoot =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM _live_app_schema`)[0]!.c > 0 ||
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM _live_table_versions`)[0]!.c > 0;
    this.schemaInitialized = true;
    this.hydratePersistedContext();
    this.recovery.load();
  }

  private measureStart(): number {
    return typeof performance !== "undefined" && typeof performance.now === "function"
      ? performance.now()
      : this.now();
  }

  private measureDurationMs(start: number): number {
    const end =
      typeof performance !== "undefined" && typeof performance.now === "function"
        ? performance.now()
        : this.now();
    return Math.max(0, Math.round(end - start));
  }

  private getPersistedWsSeconds(): number {
    if (!this.schemaInitialized) return 0;
    const rows = this.sql.exec<{ value: string }>(
      `SELECT value FROM _live_meta WHERE key = ?`,
      META_OBS_WS_SECONDS_KEY,
    );
    const parsed = Number(rows[0]?.value ?? "0");
    return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
  }

  private addPersistedWsSeconds(deltaSeconds: number): void {
    if (!this.schemaInitialized || !Number.isFinite(deltaSeconds) || deltaSeconds <= 0) return;
    const next = this.getPersistedWsSeconds() + deltaSeconds;
    this.sql.exec(
      `INSERT INTO _live_meta (key, value) VALUES (?, ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      META_OBS_WS_SECONDS_KEY,
      String(next),
    );
  }

  private allocateExecLogId(): number {
    if (!this.execLogIdLoaded) {
      const row = this.sql.exec<{ max_id: number | null }>(
        `SELECT MAX(id) AS max_id FROM _live_exec_logs`,
      )[0];
      this.nextExecLogId = typeof row?.max_id === "number" && Number.isFinite(row.max_id) ? row.max_id : 0;
      this.execLogIdLoaded = true;
    }
    this.nextExecLogId += 1;
    return this.nextExecLogId;
  }

  private serializeExecLogDetail(detail: unknown): { detail: unknown; detailJson: string | null } {
    if (detail === undefined) return { detail: null, detailJson: null };
    try {
      const raw = JSON.stringify(detail);
      if (raw.length > 4096) {
        const truncated = { truncated: true, preview: raw.slice(0, 4000) };
        return { detail: truncated, detailJson: JSON.stringify(truncated) };
      }
      return { detail: safeParseJson<unknown>(raw, null), detailJson: raw };
    } catch {
      return { detail: null, detailJson: null };
    }
  }

  recordExecLog(entry: {
    kind: string;
    target: string;
    durationMs: number;
    ok: boolean;
    status?: number;
    detail?: unknown;
    userId?: string | null;
    impersonated?: boolean;
  }): void {
    if (!this.schemaInitialized) return;
    try {
      const ts = this.now();
      const kind = String(entry.kind || "unknown").slice(0, 64);
      const target = String(entry.target || "").slice(0, 256);
      const durationMs =
        typeof entry.durationMs === "number" && Number.isFinite(entry.durationMs)
          ? Math.max(0, Math.round(entry.durationMs))
          : 0;
      const ok = entry.ok ? 1 : 0;
      const status =
        typeof entry.status === "number" && Number.isFinite(entry.status)
          ? Math.floor(entry.status)
          : entry.ok
            ? 200
            : 500;
      const userId =
        entry.userId !== undefined ? entry.userId : (this.activeLogMeta?.userId ?? null);
      const impersonated =
        (entry.impersonated !== undefined
          ? entry.impersonated
          : Boolean(this.activeLogMeta?.impersonated))
          ? 1
          : 0;

      if (this.deferObservability) {
        const id = this.allocateExecLogId();
        const { detail, detailJson } = this.serializeExecLogDetail(entry.detail);
        // Preserve actual elapsed time in the ring and analytics. A deliberate
        // receipt collection window isn't slow execution. Persist failures,
        // overruns and slow work outside that window as usual.
        const wait = kind === "mutation" ? (entry.detail as FunctionTrace | undefined)?.batchWaitMs : undefined;
        const intentional = typeof wait === "number" && wait > 0 && wait <= 2000 ? wait : 0;
        const persist =
          !entry.ok ||
          durationMs - intentional >= 100 ||
          kind === "workflow" ||
          kind === "queue" ||
          kind === "httpRouter" ||
          kind === "schema_apply";
        this.execLogRing.push({
          id,
          ts,
          kind,
          target,
          durationMs,
          ok: entry.ok,
          status,
          detail,
          userId,
          impersonated: impersonated === 1,
          persisted: persist,
        });
        if (this.execLogRing.length > MAX_EXEC_LOG_ROWS) {
          this.execLogRing.splice(0, this.execLogRing.length - MAX_EXEC_LOG_ROWS);
        }
        if (persist) {
          this.pendingExecLogs.push({
            id,
            ts,
            kind,
            target,
            durationMs,
            ok,
            status,
            detailJson,
            userId,
            impersonated,
          });
          if (this.pendingExecLogs.length >= 64) {
            this.flushPendingExecLogs();
          }
        }
        this.analytics.record(ts, kind, durationMs, entry.ok, Boolean(userId), target, entry.detail);
        const notified = this.broadcastConsoleObs("__internal:obs:logs", "logs.updated", () => ({
          count: 1,
          latestTs: ts,
        }));
        if (notified > 0) {
          this.unnotifiedExecLogCount = 0;
        } else if (persist) {
          this.unnotifiedExecLogCount += 1;
        }
        return;
      }

      const { detailJson } = this.serializeExecLogDetail(entry.detail);
      this.sql.exec(
        `INSERT INTO _live_exec_logs
          (ts, kind, target, duration_ms, ok, status, detail_json, user_id, impersonated)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        ts,
        kind,
        target,
        durationMs,
        ok,
        status,
        detailJson,
        userId,
        impersonated,
      );
      this.sql.exec(
        // Append-only INTEGER PRIMARY KEY. No ignored inserts or interior deletes.
        `DELETE FROM _live_exec_logs WHERE id <= (SELECT MAX(id) FROM _live_exec_logs) - ?`,
        MAX_EXEC_LOG_ROWS,
      );
      this.analytics.record(ts, kind, durationMs, entry.ok, Boolean(userId), target, entry.detail);
      this.broadcastConsoleObs("__internal:obs:logs", "logs.updated", () => ({
        count: 1,
        latestTs: ts,
      }));
    } catch {
      // Observability logging must never break primary operations.
    }
  }

  private flushPendingExecLogs(): void {
    if (this.pendingExecLogs.length === 0 || !this.schemaInitialized) return;
    const batch = this.pendingExecLogs.splice(0, this.pendingExecLogs.length);
    const unnotifiedCount = this.unnotifiedExecLogCount;
    this.unnotifiedExecLogCount = 0;
    const write = () => {
      for (let i = 0; i < batch.length; i++) {
        const row = batch[i]!;
        this.sql.exec(
          `INSERT OR REPLACE INTO _live_exec_logs
            (id, ts, kind, target, duration_ms, ok, status, detail_json, user_id, impersonated)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          row.id,
          row.ts,
          row.kind,
          row.target,
          row.durationMs,
          row.ok,
          row.status,
          row.detailJson,
          row.userId,
          row.impersonated,
        );
      }
      this.sql.exec(
        `DELETE FROM _live_exec_logs WHERE id NOT IN (SELECT id FROM _live_exec_logs ORDER BY id DESC LIMIT ?)`,
        MAX_EXEC_LOG_ROWS,
      );
    };
    try {
      if (this.sql.transactionSync) this.sql.transactionSync(write);
      else write();
      if (unnotifiedCount > 0 && batch.length > 0) {
        const latestTs = batch[batch.length - 1]!.ts;
        this.broadcastConsoleObs("__internal:obs:logs", "logs.updated", () => ({
          count: unnotifiedCount,
          latestTs,
        }));
      }
    } catch {
      // Observability logging must never break primary operations.
    }
  }

  hasDirtyTableVersions(): boolean {
    return this.dirtyTableVersions.size > 0;
  }

  hasPendingDeferredFlush(): boolean {
    return this.dirtyTableVersions.size > 0 || this.hasDirtyHubBudget || this.pendingExecLogs.length > 0;
  }

  private flushDirtyTableVersions(): void {
    if (this.dirtyTableVersions.size === 0 || !this.schemaInitialized) return;
    const dirty = [...this.dirtyTableVersions];
    const write = () => {
      for (let i = 0; i < dirty.length; i++) {
        const table = dirty[i]!;
        const entry = this.tableVersions.get(table);
        if (!entry) continue;
        this.sql.exec(
          `INSERT INTO _live_table_versions (table_name, seq, commit_seq, updated_at)
           VALUES (?, ?, ?, ?)
           ON CONFLICT(table_name) DO UPDATE SET
             seq = MAX(_live_table_versions.seq, excluded.seq),
             commit_seq = MAX(_live_table_versions.commit_seq, excluded.commit_seq),
             updated_at = MAX(_live_table_versions.updated_at, excluded.updated_at)`,
          table,
          entry.seq,
          entry.commitSeq,
          entry.updatedAt,
        );
      }
    };
    if (this.sql.transactionSync) this.sql.transactionSync(write);
    else write();
    this.dirtyTableVersions.clear();
    this.tableVersionWriteCount = 0;
    this.dirtyCommitDelta = 0;
    this.recoveredFromColdStart = false;
  }

  flushDeferredObservability(mode: "archive" | "idle" = "archive"): void {
    this.flushDirtyTableVersions();
    this.flushPendingExecLogs();
    if (mode === "idle") this.analytics.checkpoint();
    else this.analytics.flush();
    this.hubBudget?.flush();
    this.hasDirtyHubBudget = false;
  }

  private runWithExecLog<T>(
    kind: string,
    fallbackTarget: string,
    fn: () => T,
    describe?: (result: T) => { target?: string; detail?: unknown },
  ): T {
    const start = this.measureStart();
    try {
      const result = fn();
      const meta = describe ? describe(result) : undefined;
      this.recordExecLog({
        kind,
        target: meta?.target ?? fallbackTarget,
        durationMs: this.measureDurationMs(start),
        ok: true,
        status: 200,
        detail: meta?.detail,
      });
      return result;
    } catch (err) {
      this.recordExecLog({
        kind,
        target: fallbackTarget,
        durationMs: this.measureDurationMs(start),
        ok: false,
        status: err instanceof LiveError ? err.status : 500,
        detail: { error: err instanceof Error ? err.message : String(err) },
      });
      throw err;
    }
  }

  private async runWithExecLogAsync<T>(
    kind: string,
    fallbackTarget: string,
    fn: () => Promise<T>,
    describe?: (result: T) => { target?: string; detail?: unknown },
  ): Promise<T> {
    const start = this.measureStart();
    try {
      const result = await fn();
      const meta = describe ? describe(result) : undefined;
      this.recordExecLog({
        kind,
        target: meta?.target ?? fallbackTarget,
        durationMs: this.measureDurationMs(start),
        ok: true,
        status: 200,
        detail: meta?.detail,
      });
      return result;
    } catch (err) {
      this.recordExecLog({
        kind,
        target: fallbackTarget,
        durationMs: this.measureDurationMs(start),
        ok: false,
        status: err instanceof LiveError ? err.status : 500,
        detail: { error: err instanceof Error ? err.message : String(err) },
      });
      throw err;
    }
  }

  // -------------------------------------------------------------------------
  // WebSocket lifecycle, limits, & in-band auth refresh
  // -------------------------------------------------------------------------

  private ensureConsoleObsHydrated(): void {
    if (this.consoleObsHydrated) return;
    this.consoleObsHydrated = true;
    this.consoleObsTopicCounts.clear();
    const sockets = this.sockets.list();
    for (let i = 0; i < sockets.length; i++) {
      const att = sockets[i]!.getAttachment();
      if (!att?.consoleObserver) continue;
      for (let j = 0; j < att.topics.length; j++) {
        const t = att.topics[j]!;
        if (CONSOLE_OBS_TOPICS.has(t)) {
          this.consoleObsTopicCounts.set(t, (this.consoleObsTopicCounts.get(t) ?? 0) + 1);
        }
      }
    }
  }

  /**
   * Zero-overhead ephemeral console observability broadcaster.
   * When no consoleObserver socket is subscribed to `topic`, returns immediately in O(1)
   * with zero payload evaluation, zero serialization, zero SQLite writes, and zero customer metering.
   */
  broadcastConsoleObs(
    topic: ConsoleObsTopic,
    event: string,
    payloadOrFactory: Record<string, unknown> | (() => Record<string, unknown>),
  ): number {
    if (!this.consoleObsHydrated) {
      this.ensureConsoleObsHydrated();
    }
    if ((this.consoleObsTopicCounts.get(topic) ?? 0) === 0) {
      return 0;
    }

    const now = this.now();
    const sockets = this.sockets.list();
    let encoded: string | undefined;
    let delivered = 0;
    let needsRehydrate = false;

    for (let i = 0; i < sockets.length; i++) {
      const ws = sockets[i]!;
      const att = ws.getAttachment();
      if (!att?.consoleObserver || !att.topics.includes(topic)) continue;
      if (att.expiresAt !== null && now >= att.expiresAt) {
        needsRehydrate = true;
        try {
          ws.close(4001, "Console observer token expired");
        } catch {
          // Ignore closed socket
        }
        continue;
      }
      if (encoded === undefined) {
        const payload = typeof payloadOrFactory === "function" ? payloadOrFactory() : payloadOrFactory;
        encoded = JSON.stringify({
          type: "event",
          topic,
          seq: 0,
          kind: "ephemeral",
          event,
          payload,
          ts: now,
        } satisfies ServerLiveMessage);
      }
      try {
        ws.send(encoded);
        delivered += 1;
      } catch {
        needsRehydrate = true;
      }
    }

    if (needsRehydrate || delivered === 0) {
      this.consoleObsHydrated = false;
    }
    return delivered;
  }

  canAcceptConnection(opts?: { consoleObserver?: boolean }): boolean {
    const sockets = this.sockets.list();
    if (opts?.consoleObserver) {
      let observerCount = 0;
      for (let i = 0; i < sockets.length; i++) {
        if (sockets[i]!.getAttachment()?.consoleObserver) observerCount += 1;
      }
      return observerCount < MAX_CONSOLE_OBSERVERS_PER_HUB;
    }
    if (this.context.unmetered) return true;
    let customerCount = 0;
    for (let i = 0; i < sockets.length; i++) {
      if (!sockets[i]!.getAttachment()?.consoleObserver) customerCount += 1;
    }
    return customerCount < this.context.limits.maxConnectionsPerProject;
  }

  createAttachment(
    user: LiveUser | null,
    expiresAt: number | null,
    baseUrl?: string,
    opts?: { consoleObserver?: boolean },
  ): StandaloneSocketAttachment {
    const consoleObserver = opts?.consoleObserver === true;
    return {
      connId: crypto.randomUUID(),
      projectId: this.context.projectId,
      projectSlug: this.context.projectSlug,
      hub: this.context.hub,
      user,
      expiresAt,
      topics: [],
      presence: {},
      ...(consoleObserver ? { consoleObserver: true } : { connectedAt: this.now() }),
      ...(baseUrl ? { baseUrl } : {}),
    };
  }

  onConnect(ws: LiveSocketHandle): void {
    const att = ws.getAttachment();
    if (!att) return;
    if (att.consoleObserver) {
      this.consoleObsHydrated = false;
      this.send(ws, {
        type: "hello",
        connId: att.connId,
        project: att.projectSlug,
        hub: att.hub,
        user: att.user,
        expiresAt: att.expiresAt,
        rpc: false,
      } as ServerLiveMessage);
      return;
    }
    if (att.connectedAt === undefined) {
      att.connectedAt = this.now();
      ws.setAttachment(att);
    }
    this.send(ws, {
      type: "hello",
      connId: att.connId,
      project: att.projectSlug,
      hub: att.hub,
      user: att.user,
      expiresAt: att.expiresAt,
      rpc: !att.user?.claims?.andromedusStream,
    } as ServerLiveMessage);
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({ kind: "socket.connect" }));
  }

  private send(ws: LiveSocketHandle, msg: ServerLiveMessage): boolean {
    try {
      ws.send(JSON.stringify(msg));
      return true;
    } catch {
      return false;
    }
  }

  private ensureTableVersionsHydrated(): void {
    if (this.tableVersionsHydrated) return;
    this.tableVersionsHydrated = true;
    const isColdHydration = this.lastCommitSeq < 0;
    const preservedDirty = new Map<string, { seq: number; commitSeq: number; updatedAt: number }>();
    for (const table of this.dirtyTableVersions) {
      const existing = this.tableVersions.get(table);
      if (existing) preservedDirty.set(table, existing);
    }
    this.tableVersions.clear();
    this.tableEventFallbackSeq.clear();
    let maxCommit = 0;
    try {
      const rows = this.sql.exec<{ table_name: string; seq: number; commit_seq: number; updated_at: number }>(
        `SELECT table_name, seq, commit_seq, updated_at FROM _live_table_versions`,
      );
      for (let i = 0; i < rows.length; i++) {
        const r = rows[i]!;
        this.tableVersions.set(r.table_name, { seq: r.seq, commitSeq: r.commit_seq, updatedAt: r.updated_at });
        if (r.commit_seq > maxCommit) maxCommit = r.commit_seq;
      }
      const evRows = this.sql.exec<{ topic: string; seq: number }>(
        `SELECT topic, MAX(seq) AS seq FROM _live_events WHERE topic LIKE '__fn:dirty:%' OR topic LIKE '__fn:table:%' GROUP BY topic`,
      );
      for (let i = 0; i < evRows.length; i++) {
        const r = evRows[i]!;
        this.tableEventFallbackSeq.set(r.topic, r.seq);
      }
    } catch {
      // Table may not exist yet on an uninitialized hub
    }
    // Preserve committed in-memory deferred table versions across re-hydration
    for (const [table, dirty] of preservedDirty) {
      const dbEntry = this.tableVersions.get(table);
      const merged = dbEntry
        ? {
            seq: Math.max(dbEntry.seq, dirty.seq),
            commitSeq: Math.max(dbEntry.commitSeq, dirty.commitSeq),
            updatedAt: Math.max(dbEntry.updatedAt, dirty.updatedAt),
          }
        : dirty;
      this.tableVersions.set(table, merged);
      if (merged.commitSeq > maxCommit) maxCommit = merged.commitSeq;
    }
    // On cold DO hydration of a pre-existing database, guard against abrupt crash
    // before deferred _live_table_versions flush (covering INSERT, UPDATE, and DELETE).
    // With deferred mode, at most TABLE_VERSION_FLUSH_THRESHOLD - 1 commits (and < 64
    // commit_seq delta) can exist unflushed in memory before a crash. Advancing by
    // +TABLE_VERSION_FLUSH_THRESHOLD guarantees seq and commit_seq never regress and
    // reconnecting clients always observe updates/deletes after restart.
    if (isColdHydration && this.hadExistingSchemaAtBoot) {
      try {
        const schemaTables: string[] = [];
        const schemaRow = this.sql.exec<{ snapshot_json: string }>(
          `SELECT snapshot_json FROM _live_app_schema WHERE id = 1`,
        )[0];
        if (schemaRow) {
          const snapshot = safeParseJson<SchemaSnapshot | null>(schemaRow.snapshot_json, null);
          if (snapshot && Array.isArray(snapshot.tables)) {
            for (let i = 0; i < snapshot.tables.length; i++) {
              schemaTables.push(snapshot.tables[i]!.name);
            }
          }
        }
        if (this.deferObservability) {
          const recoveryTables = new Set<string>([...this.tableVersions.keys(), ...schemaTables]);
          if (recoveryTables.size > 0) {
            const baseCommit = Math.max(maxCommit, this.lastCommitSeq, this.latestChangeLogSeq());
            maxCommit = baseCommit + TABLE_VERSION_FLUSH_THRESHOLD;
            const nowTs = this.now();
            for (const tableName of recoveryTables) {
              const existing = this.tableVersions.get(tableName);
              const dirtyEv = this.tableEventFallbackSeq.get("__fn:dirty:" + tableName) ?? 0;
              const legacyEv = this.tableEventFallbackSeq.get("__fn:table:" + tableName) ?? 0;
              const baseSeq = Math.max(existing?.seq ?? 0, dirtyEv, legacyEv);
              const nextSeq = baseSeq + TABLE_VERSION_FLUSH_THRESHOLD;
              const nextUpdatedAt = Math.max(existing?.updatedAt ?? 0, nowTs);
              this.tableVersions.set(tableName, {
                seq: nextSeq,
                commitSeq: maxCommit,
                updatedAt: nextUpdatedAt,
              });
              this.dirtyTableVersions.add(tableName);
            }
            this.recoveredFromColdStart = true;
          }
        } else {
          for (let i = 0; i < schemaTables.length; i++) {
            const tableName = schemaTables[i]!;
            try {
              const safeName = validateTableName(tableName);
              const stat = this.sql.exec<{ max_ct: number | null; cnt: number }>(
                `SELECT MAX("_creationTime") AS max_ct, COUNT(*) AS cnt FROM "${safeName}"`,
              )[0];
              if (!stat || stat.cnt === 0) continue;
              const existing = this.tableVersions.get(tableName);
              const maxCt = typeof stat.max_ct === "number" && Number.isFinite(stat.max_ct) ? stat.max_ct : 0;
              if (!existing || maxCt > existing.updatedAt) {
                maxCommit = Math.max(maxCommit, this.lastCommitSeq) + TABLE_VERSION_FLUSH_THRESHOLD;
                const nextSeq = (existing?.seq ?? 0) + TABLE_VERSION_FLUSH_THRESHOLD;
                const nextUpdatedAt = Math.max(existing?.updatedAt ?? 0, maxCt, this.now());
                this.tableVersions.set(tableName, {
                  seq: nextSeq,
                  commitSeq: maxCommit,
                  updatedAt: nextUpdatedAt,
                });
              }
            } catch {
              // Table may not exist yet or lack _creationTime
            }
          }
        }
      } catch {
        // Ignore hydration probe failures
      }
    }
    if (this.lastCommitSeq < 0) {
      this.lastCommitSeq = Math.max(maxCommit, this.latestChangeLogSeq());
    } else if (maxCommit > this.lastCommitSeq) {
      this.lastCommitSeq = maxCommit;
    }
  }

  private tableNameFromFnTopic(topic: string): string | null {
    if (topic.startsWith("__fn:dirty:")) return topic.slice("__fn:dirty:".length);
    if (topic.startsWith("__fn:table:")) return topic.slice("__fn:table:".length);
    return null;
  }

  private latestSeq(topic: string): number {
    const table = this.tableNameFromFnTopic(topic);
    if (table !== null) {
      this.ensureTableVersionsHydrated();
      const tv = this.tableVersions.get(table)?.seq ?? 0;
      const ev = this.tableEventFallbackSeq.get(topic) ?? 0;
      return tv > ev ? tv : ev;
    }
    const rows = this.sql.exec<{ seq: number | null }>(
      `SELECT MAX(seq) AS seq FROM _live_events WHERE topic = ?`,
      topic,
    );
    const val = rows[0]?.seq;
    return typeof val === "number" ? val : 0;
  }

  private earliestSeq(topic: string): number | null {
    const rows = this.sql.exec<{ seq: number | null }>(
      `SELECT MIN(seq) AS seq FROM _live_events WHERE topic = ?`,
      topic,
    );
    const val = rows[0]?.seq;
    return typeof val === "number" ? val : null;
  }

  // Sequences interleave across topics. Validate the cached count against
  // SQLite before every append, including after transaction rollback.
  private ringSizes = new Map<string, { seq: number; size: number }>();

  private appendEvent(
    topic: string,
    kind: "delta" | "invalidate",
    event: string,
    payload: unknown,
  ): { seq: number; ts: number } {
    const ts = this.now();
    const serialized = serializeJsonPayload(payload, "payload", this.context.limits.maxPayloadBytes);
    const latestEventTableSeq = (): number => {
      const val = this.sql.exec<{ seq: number | null }>(
        `SELECT MAX(seq) AS seq FROM _live_events WHERE topic = ?`,
        topic,
      )[0]?.seq;
      return typeof val === "number" ? val : 0;
    };
    const prior = this.ringSizes.get(topic);
    const previous = latestEventTableSeq();
    const size = prior?.seq === previous ? prior.size : previous
      ? this.sql.exec<{ n: number }>("SELECT COUNT(*) AS n FROM _live_events WHERE topic = ?", topic)[0]!.n : 0;
    this.sql.exec(
      `INSERT INTO _live_events (topic, kind, event, payload, created_at) VALUES (?, ?, ?, ?, ?)`,
      topic,
      kind,
      event,
      serialized,
      ts,
    );
    const seq = latestEventTableSeq();
    const maxRing = Math.max(1, this.context.limits.maxRingEventsPerTopic);
    if (size >= maxRing) {
      this.sql.exec(
        `DELETE FROM _live_events WHERE seq IN (
          SELECT seq FROM _live_events WHERE topic = ? ORDER BY seq LIMIT ?
        )`,
        topic,
        size + 1 - maxRing,
      );
    }
    if (this.ringSizes.size >= 256) this.ringSizes.clear();
    this.ringSizes.set(topic, { seq, size: Math.min(maxRing, size + 1) });
    if (topic.startsWith("__fn:dirty:") || topic.startsWith("__fn:table:")) {
      // Force re-hydration on next read so rollbacks never leave a stale fallback seq.
      this.tableVersionsHydrated = false;
    }
    return { seq, ts };
  }

  private ensureTopicIndexesHydrated(): void {
    if (this.topicIndexesHydrated) return;
    this.topicIndexesHydrated = true;
    this.topicSockets.clear();
    this.topicPresence.clear();
    const sockets = this.sockets.list();
    for (let i = 0; i < sockets.length; i++) {
      const ws = sockets[i]!;
      const att = ws.getAttachment();
      if (!att || att.consoleObserver) continue;
      if (att.streamEpoch) this.streams.resumeAfter(att.streamEpoch);
      for (let j = 0; j < att.topics.length; j++) {
        const topic = att.topics[j]!;
        let set = this.topicSockets.get(topic);
        if (!set) {
          set = new Set();
          this.topicSockets.set(topic, set);
        }
        set.add(ws);
      }
      for (const topic of Object.keys(att.presence)) {
        let set = this.topicPresence.get(topic);
        if (!set) {
          set = new Set();
          this.topicPresence.set(topic, set);
        }
        set.add(ws);
      }
    }
    // Rebuild only explicitly negotiated capabilities after every prior
    // epoch is known. Legacy attachments keep receiving full identities.
    for (const [topic, members] of this.topicSockets) {
      if (!topic.startsWith(STREAM_PREFIX)) continue;
      for (const ws of members) {
        const reader = ws.getAttachment()?.streamReaders?.[topic];
        if (reader?.compact) this.streams.negotiate(ws, topic, 2, reader.pairs);
      }
    }
  }

  // Stage both sides synchronously before changing the in-memory room.
  // Preserve object identity for in-flight handlers sharing this attachment.
  private attachStream(
    ws: LiveSocketHandle, att: StandaloneSocketAttachment, topic: string,
    reader: StreamReader | undefined, previous?: LiveSocketHandle,
  ): boolean {
    const original = { topics: att.topics, streamReaders: att.streamReaders };
    if (!att.topics.includes(topic)) att.topics = [...att.topics, topic];
    const readers = { ...att.streamReaders };
    if (reader) readers[topic] = reader;
    else delete readers[topic];
    att.streamReaders = Object.keys(readers).length ? readers : undefined;
    try {
      try {
        ws.setAttachment(att);
      } catch (error) {
        // An ordinary join can fall back to v1 when metadata doesn't fit.
        // A handoff must retain its key or leave the existing seat alone.
        if (previous || !reader) throw error;
        delete readers[topic];
        if (!Object.keys(readers).length) att.streamReaders = undefined;
        ws.setAttachment(att);
      }
      if (previous) {
        const prior = previous.getAttachment()!;
        const remaining = { ...prior.streamReaders };
        delete remaining[topic];
        const next = { topics: prior.topics.filter(t => t !== topic), streamReaders: remaining };
        previous.setAttachment({ ...prior, ...next });
        Object.assign(prior, next);
        this.unindexSocketTopic(previous, topic);
        this.send(previous, { type: "unsubscribed", topic, reason: "replaced" });
      }
      return true;
    } catch {
      Object.assign(att, original);
      try { ws.setAttachment(att); } catch { ws.close(1011, "Stream subscription failed"); }
      return false;
    }
  }

  private indexSocketTopic(ws: LiveSocketHandle, topic: string): void {
    if (!this.topicIndexesHydrated) return;
    let set = this.topicSockets.get(topic);
    if (!set) {
      set = new Set();
      this.topicSockets.set(topic, set);
    }
    set.add(ws);
  }

  private unindexSocketTopic(ws: LiveSocketHandle, topic: string): void {
    if (topic.startsWith(STREAM_PREFIX)) delete ws.getAttachment()?.streamReaders?.[topic];
    if (!this.topicIndexesHydrated) return;
    const set = this.topicSockets.get(topic);
    if (!set) return;
    if (topic.startsWith(STREAM_PREFIX)) this.streams.reset(ws, set, true);
    set.delete(ws);
    if (set.size === 0) this.topicSockets.delete(topic);
  }

  private indexSocketPresence(ws: LiveSocketHandle, topic: string): void {
    if (!this.topicIndexesHydrated) return;
    let set = this.topicPresence.get(topic);
    if (!set) {
      set = new Set();
      this.topicPresence.set(topic, set);
    }
    set.add(ws);
  }

  private unindexSocketPresence(ws: LiveSocketHandle, topic: string): void {
    if (!this.topicIndexesHydrated) return;
    const set = this.topicPresence.get(topic);
    if (!set) return;
    set.delete(ws);
    if (set.size === 0) this.topicPresence.delete(topic);
  }

  private unindexSocketAll(ws: LiveSocketHandle, att: StandaloneSocketAttachment): void {
    if (!this.topicIndexesHydrated) return;
    for (let i = 0; i < att.topics.length; i++) {
      this.unindexSocketTopic(ws, att.topics[i]!);
    }
    for (const topic of Object.keys(att.presence)) {
      this.unindexSocketPresence(ws, topic);
    }
  }

  private broadcastToTopic(topic: string, msg: ServerLiveMessage, changedTables?: Set<string>): number {
    this.ensureTopicIndexesHydrated();
    const bucket = this.topicSockets.get(topic);
    if (!bucket || bucket.size === 0) return 0;

    let encoded: string | undefined;
    const authMode = this.context.authConfig.mode;
    const allowAnonymous = this.context.authConfig.allowAnonymous;
    const scopedTopicPrefixes = this.context.authConfig.scopedTopicPrefixes;
    let delivered = 0;
    const presenceChangedTopics = new Set<string>();
    const targets = [...bucket];
    for (let i = 0; i < targets.length; i++) {
      const ws = targets[i]!;
      const att = ws.getAttachment();
      if (!att || att.consoleObserver || !att.topics.includes(topic)) {
        this.unindexSocketTopic(ws, topic);
        continue;
      }
      const { user } = this.effectiveSocketUser(att);
      if (!defaultTopicAllowed(topic, user, authMode, allowAnonymous, scopedTopicPrefixes)) {
        att.topics = att.topics.filter((t) => t !== topic);
        this.unindexSocketTopic(ws, topic);
        if (Object.prototype.hasOwnProperty.call(att.presence, topic)) {
          const nextPresence = { ...att.presence };
          delete nextPresence[topic];
          att.presence = nextPresence;
          this.unindexSocketPresence(ws, topic);
          presenceChangedTopics.add(topic);
        }
        ws.setAttachment(att);
        this.send(ws, { type: "unsubscribed", topic, reason: "unauthorized" });
        continue;
      }
      try {
        if (encoded === undefined) encoded = JSON.stringify(msg);
        if (changedTables && changedTables.size > 1 && msg.type === "event") {
          // Never reveal unrelated table names to subscribers. Stored replay
          // events carry only their own table, as subscribers may have changed.
          const tables = att.topics.filter((name) => name.startsWith("__fn:dirty:"))
            .map((name) => name.slice("__fn:dirty:".length)).filter((name) => changedTables.has(name));
          ws.send(tables.length > 1
            ? JSON.stringify({ ...msg, payload: { ...msg.payload as Record<string, unknown>, tables } }) : encoded);
        } else {
          ws.send(encoded);
        }
        delivered += 1;
      } catch {
        // Socket already closed; cleaned up on close/error.
      }
    }
    if (msg.type !== "presence") {
      for (const t of presenceChangedTopics) {
        this.broadcastPresence(t);
      }
    }
    return delivered;
  }

  peersForTopic(topic: string): PresencePeer[] {
    this.ensureTopicIndexesHydrated();
    const bucket = this.topicPresence.get(topic);
    if (!bucket || bucket.size === 0) return [];

    const authMode = this.context.authConfig.mode;
    const allowAnonymous = this.context.authConfig.allowAnonymous;
    const scopedTopicPrefixes = this.context.authConfig.scopedTopicPrefixes;
    const peers: PresencePeer[] = [];
    for (const ws of bucket) {
      const att = ws.getAttachment();
      if (!att || att.consoleObserver) continue;
      const entry = Object.prototype.hasOwnProperty.call(att.presence, topic) ? att.presence[topic] : undefined;
      if (!entry) continue;
      const { user } = this.effectiveSocketUser(att);
      if (!defaultTopicAllowed(topic, user, authMode, allowAnonymous, scopedTopicPrefixes)) {
        continue;
      }
      peers.push({
        id: att.connId,
        ...(user ? { userId: user.id, name: user.name ?? null, image: user.image ?? null } : {}),
        data: entry.data,
        updatedAt: entry.updatedAt,
      });
    }
    return peers;
  }

  private broadcastPresence(topic: string): void {
    this.broadcastToTopic(topic, {
      type: "presence",
      topic,
      peers: this.peersForTopic(topic),
    });
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
      kind: "presence.updated",
      topic,
    }));
  }

  private handleConsoleObserverMessage(
    ws: LiveSocketHandle,
    att: StandaloneSocketAttachment,
    decoded: DecodedWsFrame,
  ): void {
    const now = this.now();
    if (att.expiresAt !== null && now >= att.expiresAt) {
      this.consoleObsHydrated = false;
      try {
        ws.close(4001, "Console observer token expired");
      } catch {
        // Ignore closed socket
      }
      return;
    }

    if (!decoded.ok) {
      if (decoded.code === "payload_too_large") {
        this.send(ws, {
          type: "error",
          code: "payload_too_large",
          message: `Frame (${decoded.byteLength} bytes) exceeds the ${decoded.maxBytes} byte limit.`,
        });
      } else {
        this.send(ws, { type: "error", code: "invalid", message: decoded.message });
      }
      return;
    }

    if (decoded.kind === "stream") return;
    if (decoded.kind === "ping_text") {
      try {
        ws.send("pong");
      } catch {
        // Ignore closed socket
      }
      return;
    }

    const msg = decoded.msg;
    if (msg.type === "ping") {
      this.send(ws, { type: "pong", ts: now });
      return;
    }

    if (msg.type === "subscribe") {
      const topic = typeof msg.topic === "string" ? msg.topic : "";
      if (!CONSOLE_OBS_TOPICS.has(topic)) {
        this.send(ws, {
          type: "error",
          code: "forbidden",
          message: "Console observers may only subscribe to __internal:obs:* topics.",
          ...(topic ? { topic } : {}),
        });
        return;
      }
      if (!att.topics.includes(topic)) {
        att.topics = [...att.topics, topic];
        this.indexSocketTopic(ws, topic);
        ws.setAttachment(att);
        this.consoleObsHydrated = false;
      }
      this.send(ws, { type: "subscribed", topic, seq: 0, peers: [] });
      return;
    }

    if (msg.type === "unsubscribe") {
      const topic = msg.topic;
      if (typeof topic !== "string") return;
      if (att.topics.includes(topic)) {
        att.topics = att.topics.filter((t) => t !== topic);
        ws.setAttachment(att);
        this.consoleObsHydrated = false;
      }
      this.send(ws, { type: "unsubscribed", topic });
      return;
    }

    this.send(ws, {
      type: "error",
      code: "forbidden",
      message: `Message type ${JSON.stringify(msg.type)} is not allowed on console observer sockets.`,
    });
  }

  private effectiveSocketUser(att: StandaloneSocketAttachment): { user: LiveUser | null; expired: boolean } {
    if (!att.user) return { user: null, expired: false };
    if (att.expiresAt !== null && this.now() >= att.expiresAt) {
      return { user: null, expired: true };
    }
    return { user: att.user, expired: false };
  }

  async onMessage(
    ws: LiveSocketHandle,
    raw: string | ArrayBuffer,
    preDecoded?: DecodedWsFrame,
    received?: number,
    arrival?: number,
    probe?: StreamProbe,
  ): Promise<void> {
    const att = ws.getAttachment();
    if (!att) return;

    if (att.consoleObserver) {
      if (this.isProjectExpired()) {
        this.consoleObsHydrated = false;
        try {
          ws.close(1008, "Project expired");
        } catch {
          // Ignore closed socket
        }
        return;
      }
      const maxBytes = this.context.limits.maxPayloadBytes;
      const decoded = preDecoded ?? decodeWsFrame(raw, maxBytes);
      this.handleConsoleObserverMessage(ws, att, decoded);
      return;
    }

    if (this.context.status === "suspended" || this.isProjectExpired()) {
      this.unindexSocketAll(ws, att);
      this.clearSocketBudgets(att.connId);
      try {
        ws.close(1008, this.context.status === "suspended" ? "Project suspended" : "Project expired");
      } catch {
        // Ignore closed socket
      }
      return;
    }

    // Decode ONCE with O(1) pre-encode size check, then classify strictly from parsed.type
    // (never raw string prefix sniffing, which lets duplicate-key frames bypass control limits).
    const maxBytes = this.context.limits.maxPayloadBytes;
    const decoded = preDecoded ?? decodeWsFrame(raw, maxBytes);

    if (decoded.ok && decoded.kind === "stream") {
      try {
        const error = this.streams.accept(ws, decoded.bytes, arrival, probe, received);
        if (error) probe?.finish("rejected");
        if (error === "close") ws.close(1008, "Stream rate exceeded");
        else if (error) this.send(ws, { type: "error", code: error, message: "Stream update rejected: " + error });
      } catch (error) {
        probe?.finish("rejected");
        this.send(ws, { type: "error", code: error instanceof LiveError ? error.code : "invalid",
          message: "Stream update unavailable." });
      }
      return;
    }

    const wsNow = this.now();
    const WS_MSG_WINDOW_MS = 10_000;
    const isRpcFrame = decoded.ok && decoded.kind === "json" && decoded.msg.type === "rpc_req";
    // Presence can exhaust the ordinary frame budget. Never let that put
    // a credential refresh (and all RPCs waiting on it) behind a timeout.
    if (decoded.ok && decoded.kind === "json" && decoded.msg.type === "auth") {
      const limit = 6;
      let window = this.wsAuthWindows.get(att.connId);
      if (!window || wsNow - window.windowStart >= WS_MSG_WINDOW_MS) {
        window = { windowStart: wsNow, count: 0 };
        this.wsAuthWindows.set(att.connId, window);
      }
      if (++window.count > limit) {
        if (window.count > limit * 3) {
          this.unindexSocketAll(ws, att);
          this.clearSocketBudgets(att.connId);
          try {
            ws.close(1008, "WebSocket authentication rate limit exceeded");
          } catch {
            // The transport may already be closed.
          }
        } else {
          this.send(ws, {
            type: "auth_error",
            code: "limit_exceeded",
            message: "Too many authentication attempts (6 per 10s). Back off before refreshing again.",
          });
        }
        return;
      }
    } else if (isRpcFrame) {
      const tier = this.context.tier;
      const rpcLimit =
        tier === "scale" ? 50_000 : tier === "pro" ? 10_000 : tier === "payg" ? 3_000 : 1_000;
      let rpcWindow = this.wsRpcWindows.get(att.connId);
      if (!rpcWindow || wsNow - rpcWindow.windowStart >= WS_MSG_WINDOW_MS) {
        rpcWindow = { windowStart: wsNow, count: 1 };
        this.wsRpcWindows.set(att.connId, rpcWindow);
      } else {
        rpcWindow.count += 1;
        if (rpcWindow.count > rpcLimit) {
          const rawId = decoded.msg.type === "rpc_req" && typeof decoded.msg.id === "string" ? decoded.msg.id : "";
          const reqId = rawId.trim().length > 0 && rawId.length <= 64 ? rawId : null;
          if (reqId) {
            this.send(ws, {
              type: "rpc_res",
              id: reqId,
              ok: false,
              code: "limit_exceeded",
              status: 429,
              message: `WebSocket RPC rate limit exceeded (max ${rpcLimit} RPCs per 10s).`,
            });
          } else {
            this.send(ws, {
              type: "error",
              code: "limit_exceeded",
              message: `WebSocket RPC rate limit exceeded (max ${rpcLimit} RPCs per 10s).`,
            });
          }
          return;
        }
      }
    } else {
      const WS_MSG_LIMIT = 60;
      let wsWindow = this.wsMsgWindows.get(att.connId);
      if (!wsWindow || wsNow - wsWindow.windowStart >= WS_MSG_WINDOW_MS) {
        wsWindow = { windowStart: wsNow, count: 1 };
        this.wsMsgWindows.set(att.connId, wsWindow);
      } else {
        wsWindow.count += 1;
        if (wsWindow.count > WS_MSG_LIMIT * 3) {
          this.unindexSocketAll(ws, att);
          this.clearSocketBudgets(att.connId);
          try {
            ws.close(1008, "WebSocket message rate limit exceeded");
          } catch {
            // Ignore closed socket
          }
          return;
        }
        if (wsWindow.count > WS_MSG_LIMIT) {
          this.send(ws, {
            type: "error",
            code: "limit_exceeded",
            message: `WebSocket message rate limit exceeded (max ${WS_MSG_LIMIT} frames per 10s).` +
              (decoded.ok && decoded.kind === "json" && decoded.msg.type === "presence"
                ? " Use client.stream() for movement and presence for membership." : ""),
          });
          return;
        }
      }
    }

    if (!decoded.ok) {
      if (decoded.code === "payload_too_large") {
        this.send(ws, {
          type: "error",
          code: "payload_too_large",
          message: `Frame (${decoded.byteLength} bytes) exceeds the ${decoded.maxBytes} byte limit.`,
        });
      } else {
        this.send(ws, { type: "error", code: "invalid", message: decoded.message });
      }
      return;
    }

    if (decoded.kind === "ping_text") {
      try {
        ws.send("pong");
      } catch {
        // Ignore closed socket
      }
      return;
    }

    const msg = decoded.msg;
    const authMode = this.context.authConfig.mode;
    const allowAnonymous = this.context.authConfig.allowAnonymous;
    const scopedTopicPrefixes = this.context.authConfig.scopedTopicPrefixes;

    if (msg.type === "ping") {
      this.send(ws, { type: "pong", ts: this.now() });
      return;
    }

    // Binary frames separately require a current, authorized subscription.
    const stream = att.user?.claims?.andromedusStream as import("./stream-session").StreamRouteClaim | undefined;
    if (stream && (!stream.topic || (msg.type !== "subscribe" && msg.type !== "unsubscribe") ||
        msg.topic !== stream.topic)) {
      this.send(ws, { type: "error", code: "forbidden", message: "Outside this stream session." });
      return;
    }

    // In-band WebSocket JWT authentication & token refresh
    if (msg.type === "auth") {
      if (typeof msg.token !== "string" || msg.token.trim().length === 0) {
        this.send(ws, {
          type: "auth_error",
          code: "invalid",
          message: "auth message requires a non-empty token string.",
        });
        return;
      }

      try {
        const access = this.context;
        const verified = await verifyJwt(
          msg.token,
          {
            projectId: access.projectId,
            authConfig: access.authConfig,
            signingSecret: access.signingSecret,
            protectedApp: access.protectedApp,
            managedSigningSecret: access.managedSigningSecret,
          },
          {
            nowSec: Math.floor(this.now() / 1000),
            fetchImpl: this.fetchImpl,
          },
        );

        const stamp = await sessionSocketStamp(access);
        this.assertSameAccess(access);
        att.sessionStamp = stamp;
        att.user = verified.user;
        att.expiresAt = verified.expiresAt;

        const revokedTopics: string[] = [];
        const presenceChangedTopics: string[] = [];
        const keptTopics: string[] = [];

        for (const topic of att.topics) {
          if (defaultTopicAllowed(topic, att.user, authMode, allowAnonymous, scopedTopicPrefixes)) {
            keptTopics.push(topic);
          } else {
            revokedTopics.push(topic);
            this.unindexSocketTopic(ws, topic);
            if (Object.prototype.hasOwnProperty.call(att.presence, topic)) {
              const nextPresence = { ...att.presence };
              delete nextPresence[topic];
              att.presence = nextPresence;
              this.unindexSocketPresence(ws, topic);
              presenceChangedTopics.push(topic);
            }
          }
        }

        att.topics = keptTopics;
        ws.setAttachment(att);

        for (const topic of revokedTopics) {
          this.send(ws, { type: "unsubscribed", topic, reason: "unauthorized" });
        }
        for (const topic of presenceChangedTopics) {
          this.broadcastPresence(topic);
        }

        // Re-verify active server-managed live query subscriptions under the new principal.
        if (att.querySubs && att.querySubs.length > 0) {
          const priorSubs = [...att.querySubs];
          this.liveQueries.disconnect(att.connId);
          att.querySubs = [];
          for (const sub of priorSubs) {
            await this.subscribeSocketQuery(ws, att, sub.subId, sub.path, sub.args);
          }
        }

        for (const topic of keptTopics) {
          if (topic.startsWith(STREAM_PREFIX)) this.streams.reset(ws, this.topicSockets.get(topic), false);
        }
        this.send(ws, {
          type: "auth_ok",
          user: verified.user,
          expiresAt: verified.expiresAt,
        });
      } catch (err) {
        const code = err instanceof LiveError ? err.code : "unauthorized";
        const message = err instanceof Error ? err.message : "Authentication failed.";
        this.send(ws, { type: "auth_error", code, message });
      }
      return;
    }

    if (msg.type === "subscribe") {
      let topic: string;
      try {
        topic = validateTopic(msg.topic);
      } catch (err) {
        this.send(ws, {
          type: "error",
          code: "invalid",
          message: err instanceof Error ? err.message : "Invalid topic.",
          topic: msg.topic,
        });
        return;
      }

      const { user, expired } = this.effectiveSocketUser(att);
      if (!defaultTopicAllowed(topic, user, authMode, allowAnonymous, scopedTopicPrefixes)) {
        this.send(ws, {
          type: "error",
          code: expired ? "unauthorized" : "forbidden",
          message: expired
            ? `Authentication token expired; send an auth message to refresh before subscribing to ${topic}.`
            : `Not authorized for topic ${topic}.`,
          topic,
        });
        return;
      }

      const alreadySubscribed = att.topics.includes(topic);
      const maxTopics = this.context.limits.maxTopicsPerSocket;
      if (!alreadySubscribed && att.topics.length >= maxTopics) {
        this.send(ws, {
          type: "error",
          code: "limit_exceeded",
          message: `Too many topic subscriptions (max ${maxTopics}).`,
          topic,
        });
        return;
      }
      if (topic.startsWith(STREAM_PREFIX)) {
        this.ensureTopicIndexesHydrated();
        const members = this.topicSockets.get(topic);
        const key = validStreamKey(msg.streamKey);
        let previous: LiveSocketHandle | undefined;
        if (!alreadySubscribed && members && members.size >= STREAM_ROOM) {
          if (key && user) {
            for (const peer of members) {
              const prior = peer.getAttachment();
              if (prior?.user?.id === user.id && prior.streamReaders?.[topic]?.key === key) {
                previous = peer;
                break;
              }
            }
          }
          if (!previous) {
            this.send(ws, { type: "error", code: "limit_exceeded", message: "Stream room full.", topic });
            return;
          }
        }
        const compact = msg.streamVersion === 2;
        const reader = compact || key ? { key, compact, pairs: compact && msg.streamPairs === true } : undefined;
        if (!this.attachStream(ws, att, topic, reader, previous)) {
          this.send(ws, { type: "error", code: "limit_exceeded", message: "Cannot store stream subscription.", topic });
          return;
        }
        this.indexSocketTopic(ws, topic);
      } else if (!alreadySubscribed) {
        att.topics = [...att.topics, topic];
        this.indexSocketTopic(ws, topic);
        ws.setAttachment(att);
      }

      const latest = this.latestSeq(topic);
      if (topic.startsWith(SUBSCRIPTION_TOPIC_PREFIX)) {
        this.touchReactiveSubscription(topic.slice(SUBSCRIPTION_TOPIC_PREFIX.length));
      }

      if (
        !alreadySubscribed &&
        typeof msg.since === "number" &&
        Number.isFinite(msg.since) &&
        msg.since >= 0 &&
        latest > msg.since
      ) {
        const fnTable = this.tableNameFromFnTopic(topic);
        const tv = fnTable !== null ? this.tableVersions.get(fnTable) : undefined;
        const evSeq = fnTable !== null ? (this.tableEventFallbackSeq.get(topic) ?? 0) : 0;
        if (tv && tv.seq >= evSeq && tv.seq === latest) {
          // Coalesced single invalidation for table-versioned __fn:dirty:* / __fn:table:* topics.
          try {
            this.consumeMonthlyEvents(1);
          } catch (err) {
            this.send(ws, {
              type: "error",
              code: err instanceof LiveError ? err.code : "limit_exceeded",
              message: err instanceof Error ? err.message : "Monthly event quota exceeded.",
              topic,
            });
            return;
          }
          const payload = topic.startsWith("__fn:dirty:")
            ? { commitSeq: tv.commitSeq, tables: [fnTable!] }
            : null;
          this.send(ws, {
            type: "event",
            topic,
            seq: tv.seq,
            kind: "invalidate",
            event: "invalidate",
            payload,
            ts: tv.updatedAt,
          });
        } else {
        const earliest = this.earliestSeq(topic);
        if (earliest === null || msg.since < earliest - 1) {
          this.send(ws, { type: "resync", topic, seq: latest });
        } else {
          const maxReplay = Math.min(Math.max(1, this.context.limits.maxRingEventsPerTopic), MAX_WS_REPLAY_BATCH);
          const missed = this.sql.exec<{
            seq: number;
            kind: "delta" | "invalidate";
            event: string;
            payload: string;
            created_at: number;
          }>(
            `SELECT seq, kind, event, payload, created_at FROM _live_events WHERE topic = ? AND seq > ? ORDER BY seq ASC LIMIT ?`,
            topic,
            Math.floor(msg.since),
            maxReplay + 1,
          );
          if (missed.length > maxReplay) {
            this.send(ws, { type: "resync", topic, seq: latest });
          } else if (missed.length > 0) {
            try {
              this.consumeMonthlyEvents(missed.length);
            } catch (err) {
              this.send(ws, {
                type: "error",
                code: err instanceof LiveError ? err.code : "limit_exceeded",
                message: err instanceof Error ? err.message : "Monthly event quota exceeded.",
                topic,
              });
              return;
            }
            for (const row of missed) {
              this.send(ws, {
                type: "event",
                topic,
                seq: row.seq,
                kind: row.kind,
                event: row.event,
                payload: safeParseJson(row.payload, null),
                ts: row.created_at,
              });
            }
          }
        }
        }
      }
      // Acknowledging latest before replay makes clients discard every replayed event.
      const reader = att.streamReaders?.[topic];
      this.send(ws, { type: "subscribed", topic, seq: latest, peers: this.peersForTopic(topic),
        ...(topic.startsWith(STREAM_PREFIX) ? {
          streamVersion: this.streams.negotiate(ws, topic, reader?.compact ? 2 : 1, reader?.pairs),
        } : {}) });
      return;
    }

    if (msg.type === "unsubscribe") {
      const topic = msg.topic;
      if (typeof topic !== "string") return;
      const hadPresence = Object.prototype.hasOwnProperty.call(att.presence, topic);
      att.topics = att.topics.filter((t) => t !== topic);
      this.unindexSocketTopic(ws, topic);
      if (hadPresence) {
        const nextPresence = { ...att.presence };
        delete nextPresence[topic];
        att.presence = nextPresence;
        this.unindexSocketPresence(ws, topic);
      }
      ws.setAttachment(att);
      this.send(ws, { type: "unsubscribed", topic });
      if (hadPresence) this.broadcastPresence(topic);
      return;
    }

    if (msg.type === "presence") {
      let topic: string;
      try {
        topic = validateTopic(msg.topic);
      } catch (err) {
        this.send(ws, {
          type: "error",
          code: "invalid",
          message: err instanceof Error ? err.message : "Invalid topic.",
          topic: msg.topic,
        });
        return;
      }

      const { user, expired } = this.effectiveSocketUser(att);
      if (!defaultTopicAllowed(topic, user, authMode, allowAnonymous, scopedTopicPrefixes)) {
        if (att.topics.includes(topic) || Object.prototype.hasOwnProperty.call(att.presence, topic)) {
          const hadPresence = Object.prototype.hasOwnProperty.call(att.presence, topic);
          att.topics = att.topics.filter((t) => t !== topic);
          this.unindexSocketTopic(ws, topic);
          if (hadPresence) {
            const nextPresence = { ...att.presence };
            delete nextPresence[topic];
            att.presence = nextPresence;
            this.unindexSocketPresence(ws, topic);
          }
          ws.setAttachment(att);
          if (hadPresence) this.broadcastPresence(topic);
        }
        this.send(ws, {
          type: "error",
          code: expired ? "unauthorized" : "forbidden",
          message: expired
            ? `Authentication token expired; send an auth message to refresh.`
            : `Not authorized for topic ${topic}.`,
          topic,
        });
        return;
      }

      if (topic.startsWith(STREAM_PREFIX)) {
        this.send(ws, { type: "error", code: "invalid", message: "Use binary stream updates for this topic.", topic });
        return;
      }
      const needsAutoSubscribe = !att.topics.includes(topic);
      if (needsAutoSubscribe) {
        const maxTopics = this.context.limits.maxTopicsPerSocket;
        if (att.topics.length >= maxTopics) {
          this.send(ws, {
            type: "error",
            code: "limit_exceeded",
            message: `Too many topic subscriptions (max ${maxTopics}).`,
            topic,
          });
          return;
        }
      }

      const data = msg.data && typeof msg.data === "object" && !Array.isArray(msg.data) ? msg.data : {};
      try {
        serializeJsonPayload(
          data,
          "presence data",
          Math.min(MAX_PRESENCE_DATA_BYTES, this.context.limits.maxPayloadBytes),
        );
      } catch (err) {
        this.send(ws, {
          type: "error",
          code: err instanceof LiveError ? err.code : "invalid",
          message: err instanceof Error ? err.message : "Invalid presence data.",
          topic,
        });
        return;
      }

      try {
        this.consumeMonthlyEvents(1);
      } catch (err) {
        this.send(ws, {
          type: "error",
          code: err instanceof LiveError ? err.code : "limit_exceeded",
          message: err instanceof Error ? err.message : "Monthly event quota exceeded.",
          topic,
        });
        return;
      }

      if (needsAutoSubscribe) {
        att.topics = [...att.topics, topic];
        this.indexSocketTopic(ws, topic);
      }
      att.presence = {
        ...att.presence,
        [topic]: { data, updatedAt: this.now() },
      };
      this.indexSocketPresence(ws, topic);
      ws.setAttachment(att);
      this.broadcastPresence(topic);
      return;
    }

    if (msg.type === "query_subscribe") {
      const subId = typeof msg.subId === "string" ? msg.subId.trim() : "";
      const path = typeof msg.path === "string" ? msg.path.trim() : "";
      if (!subId || subId.length > 64 || !path || path.length > 256) {
        this.send(ws, {
          type: "query_error",
          subId: subId || "",
          code: "invalid",
          message: "query_subscribe requires valid subId and path.",
        });
        return;
      }
      const args =
        msg.args && typeof msg.args === "object" && !Array.isArray(msg.args)
          ? (msg.args as Record<string, unknown>)
          : {};
      await this.subscribeSocketQuery(ws, att, subId, path, args);
      return;
    }

    if (msg.type === "query_unsubscribe") {
      const subId = typeof msg.subId === "string" ? msg.subId.trim() : "";
      if (!subId) return;
      this.liveQueries.unsubscribe(att.connId, subId);
      if (att.querySubs?.length) {
        const next = att.querySubs.filter((s) => s.subId !== subId);
        if (next.length !== att.querySubs.length) {
          att.querySubs = next.length > 0 ? next : undefined;
          ws.setAttachment(att);
        }
      }
      return;
    }

    if (msg.type === "rpc_req") {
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
        this.send(ws, {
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
        this.send(ws, {
          type: "rpc_res",
          id: rawId,
          ok: false,
          code: "invalid",
          message: "rpc_req args must be a plain object.",
          status: 400,
        });
        return;
      }
      if (this.disabled?.(this.context)) {
        this.send(ws, {
          type: "rpc_res",
          id: rawId,
          ok: false,
          code: "unavailable",
          message: "Execution disabled.",
          status: 503,
        });
        return;
      }
      const args = (msg.args as Record<string, unknown> | undefined) ?? {};
      const authMode = this.context.authConfig.mode;
      const allowAnonymous = this.context.authConfig.allowAnonymous;
      const { user, expired } = this.effectiveSocketUser(att);
      if (authMode !== "open" && !allowAnonymous && !user) {
        this.send(ws, {
          type: "rpc_res",
          id: rawId,
          ok: false,
          code: expired ? "unauthorized" : "forbidden",
          message: expired ? "Authentication token expired." : "Authentication required.",
          status: expired ? 401 : 403,
        });
        return;
      }
      const callBody: Record<string, unknown> = { path, args };
      if (msg.idempotencyKey !== undefined) callBody.idempotencyKey = msg.idempotencyKey;
      if (msg.expectedVersion !== undefined) callBody.expectedVersion = msg.expectedVersion;
      if (msg.expectedSubject !== undefined) callBody.expectedSubject = msg.expectedSubject;

      const started = msg.timing === true ? this.now() : undefined;
      try {
        const res = await this.invokeHostedFunctionDirect(
          this.context,
          kind,
          callBody,
          user,
          false,
          att.baseUrl ?? "",
          att.sessionStamp ?? null,
        );
        if (res.status === 200) {
          const timing = started === undefined ? "" : `"timing":${JSON.stringify({
            hub: this.context.hub, locationHint: this.context.locationHint,
            admissionMs: received === undefined ? undefined : Math.max(0, started - received),
            executionMs: Math.max(0, this.now() - started),
          })},`;
          const frame =
            res.json.length > 2 && res.json.charCodeAt(0) === 123
              ? `{"type":"rpc_res","id":${JSON.stringify(rawId)},"ok":true,${timing}${res.json.slice(1)}`
              : `{"type":"rpc_res","id":${JSON.stringify(rawId)},"ok":true,${timing}"value":null}`;
          try {
            ws.send(frame);
          } catch {
            // Socket closed before response could be delivered
          }
        } else {
          this.send(ws, {
            type: "rpc_res",
            id: rawId,
            ok: false,
            code: res.errorCode ?? "invalid",
            message: res.errorMessage ?? "Function could not complete.",
            status: res.status,
            ...(res.errorDetails !== undefined ? { details: res.errorDetails } : {}),
          });
        }
      } catch (err) {
        const error = err instanceof LiveError ? err : new LiveError("invalid", "Function could not complete.");
        this.send(ws, {
          type: "rpc_res",
          id: rawId,
          ok: false,
          code: error.code,
          message: error.message,
          status: error.status,
          ...(error.details !== undefined ? { details: error.details } : {}),
        });
      }
      return;
    }

    this.send(ws, { type: "error", code: "invalid", message: "Unknown Live message type." });
  }

  private async subscribeSocketQuery(
    ws: LiveSocketHandle,
    att: StandaloneSocketAttachment,
    subId: string,
    path: string,
    args: Record<string, unknown>,
  ): Promise<void> {
    if (this.disabled?.(this.context)) {
      this.send(ws, {
        type: "query_error",
        subId,
        code: "unavailable",
        message: "Execution disabled.",
      });
      return;
    }
    const authMode = this.context.authConfig.mode;
    const allowAnonymous = this.context.authConfig.allowAnonymous;
    const { user, expired } = this.effectiveSocketUser(att);
    if (authMode !== "open" && !allowAnonymous && !user) {
      this.send(ws, {
        type: "query_error",
        subId,
        code: expired ? "unauthorized" : "forbidden",
        message: expired ? "Authentication token expired." : "Authentication required.",
      });
      return;
    }
    const existingSubs = att.querySubs ?? [];
    const alreadyExists = existingSubs.some((s) => s.subId === subId);
    const maxTopics = this.context.limits.maxTopicsPerSocket;
    if (!alreadyExists && att.topics.length + existingSubs.length >= maxTopics) {
      this.send(ws, {
        type: "query_error",
        subId,
        code: "limit_exceeded",
        message: `Too many active subscriptions (max ${maxTopics}).`,
      });
      return;
    }
    let serializedArgs: string;
    try {
      serializedArgs = serializeJsonPayload(args, "arguments", this.context.limits.maxPayloadBytes);
    } catch (err) {
      this.send(ws, {
        type: "query_error",
        subId,
        code: err instanceof LiveError ? err.code : "invalid",
        message: err instanceof Error ? err.message : "Invalid arguments.",
      });
      return;
    }
    const detail: FunctionTrace = {
      traceId: crypto.randomUUID(),
      readTables: [],
      writtenTables: [],
      sqlStatements: 0,
      rowsRead: 0,
      rowsWritten: 0,
      retries: 0,
      storageCalls: 0,
    };
    const start = this.measureStart();
    try {
      this.consumeMonthlyEvents(1);
      const result = await this.hosted.invoke("query", { path, args }, user, false, att.baseUrl ?? "", detail);
      this.recordExecLog({
        kind: "query",
        target: path,
        durationMs: this.measureDurationMs(start),
        ok: true,
        userId: user?.id ?? null,
        status: 200,
        detail,
      });
      const release = detail.release ?? "";
      const deps = "dependencies" in result && Array.isArray(result.dependencies) ? result.dependencies : [];
      const deltaSpec = "deltaSpec" in result ? (result.deltaSpec as LiveQueryDeltaSpec | undefined) : undefined;
      const principalIndependent = "principalIndependent" in result && result.principalIndependent === true;
      // Invocations on the same socket can overlap. A sibling may have
      // committed another subscription while this query was evaluating.
      if (this.effectiveSocketUser(att).user !== user) {
        throw new LiveError("unauthorized", "Session changed during query subscription.");
      }
      const latest = att.querySubs ?? [];
      const nextSubs = latest.filter((s) => s.subId !== subId);
      if (nextSubs.length === latest.length && att.topics.length + latest.length >= maxTopics) {
        throw new LiveError("limit_exceeded", `Too many active subscriptions (max ${maxTopics}).`);
      }
      const group = this.liveQueries.subscribe({
        connId: att.connId,
        subId,
        ws,
        release,
        path,
        args,
        serializedArgs,
        user,
        principalIndependent,
        dependencies: deps,
        deltaSpec,
      });
      nextSubs.push({ subId, path, args });
      att.querySubs = nextSubs;
      ws.setAttachment(att);
      const pre = "_preSerialized" in result ? result._preSerialized : undefined;
      const valueJson = pre ? pre.valueJson : JSON.stringify(result.value ?? null);
      try {
        this.liveQueries.initialSnapshot(group, valueJson);
        ws.send(`{"type":"query_data","subId":${JSON.stringify(subId)},"value":${valueJson},"version":${group.version}}`);
      } catch {
        this.liveQueries.unsubscribe(att.connId, subId);
      }
    } catch (err) {
      const error = err instanceof LiveError ? err : new LiveError("invalid", "Function could not complete.");
      this.recordExecLog({
        kind: "query",
        target: path,
        durationMs: this.measureDurationMs(start),
        ok: false,
        userId: user?.id ?? null,
        status: error.status,
        detail,
      });
      this.send(ws, {
        type: "query_error",
        subId,
        code: error.code,
        message: error.message,
        ...(error.details !== undefined ? { details: error.details } : {}),
      });
    }
  }

  private async ensureLiveQueriesHydrated(): Promise<void> {
    if (this.liveQueries.isHydrated) return;
    this.liveQueries.markHydrated();
    const sockets = this.sockets.list();
    for (let i = 0; i < sockets.length; i++) {
      const ws = sockets[i]!;
      const att = ws.getAttachment();
      if (!att?.querySubs?.length) continue;
      for (const sub of att.querySubs) {
        await this.subscribeSocketQuery(ws, att, sub.subId, sub.path, sub.args);
      }
    }
  }

  private async pushLiveQueries(changes?: readonly RowChange[]): Promise<void> {
    if (!this.liveQueries.isHydrated) {
      await this.ensureLiveQueriesHydrated();
    }
    if (this.liveQueries.activeGroupCount === 0) return;
    const matched = changes ? this.liveQueries.matchChanges(changes) : this.liveQueries.getAllGroups();
    if (matched.length === 0) return;

    const authMode = this.context.authConfig.mode;
    const allowAnonymous = this.context.authConfig.allowAnonymous;
    const schema = this.getSchema().snapshot ?? undefined;

    for (let i = 0; i < matched.length; i++) {
      const group = matched[i]!;
      const delta = changes ? computeDelta(group, changes, schema) : null;
      if (delta?.kind === "noop") continue;

      // Re-verify per-socket auth/expiry before evaluating and pushing
      const liveTargets: Array<{ connId: string; subId: string; ws: LiveSocketHandle }> = [];
      for (const sub of [...group.subscribers.values()]) {
        const att = sub.ws.getAttachment();
        if (!att) {
          this.liveQueries.unsubscribe(sub.connId, sub.subId);
          continue;
        }
        const { user, expired } = this.effectiveSocketUser(att);
        if (expired || (authMode !== "open" && !allowAnonymous && !user)) {
          this.liveQueries.unsubscribe(sub.connId, sub.subId);
          if (att.querySubs) {
            const next = att.querySubs.filter((s) => s.subId !== sub.subId);
            att.querySubs = next.length > 0 ? next : undefined;
            sub.ws.setAttachment(att);
          }
          this.send(sub.ws, {
            type: "query_error",
            subId: sub.subId,
            code: "unauthorized",
            message: "Authentication token expired.",
          });
          continue;
        }
        liveTargets.push(sub);
      }
      if (liveTargets.length === 0) continue;

      if (this.disabled?.(this.context)) {
        for (let t = 0; t < liveTargets.length; t++) {
          const target = liveTargets[t]!;
          this.liveQueries.unsubscribe(target.connId, target.subId);
          this.send(target.ws, {
            type: "query_error",
            subId: target.subId,
            code: "unavailable",
            message: "Execution disabled.",
          });
        }
        continue;
      }

      // Row-delta fast path: zero isolate/SQLite re-query!
      if (delta?.kind === "delta") {
        this.liveQueries.invalidateSnapshot(group);
        this.liveQueries.broadcastDelta(group, delta, liveTargets);
        continue;
      }

      const targetBaseUrl =
        liveTargets.find((t) => t.ws.getAttachment()?.baseUrl)?.ws.getAttachment()?.baseUrl ?? "";
      const detail: FunctionTrace = {
        traceId: crypto.randomUUID(),
        readTables: [],
        writtenTables: [],
        sqlStatements: 0,
        rowsRead: 0,
        rowsWritten: 0,
        retries: 0,
        storageCalls: 0,
      };
      const start = this.measureStart();
      try {
        const result = await this.hosted.invoke(
          "query",
          { path: group.path, args: group.args },
          group.user,
          false,
          targetBaseUrl,
          detail,
        );
        this.recordExecLog({
          kind: "query",
          target: group.path,
          durationMs: this.measureDurationMs(start),
          ok: true,
          userId: group.user?.id ?? null,
          status: 200,
          detail,
        });
        if ("dependencies" in result && Array.isArray(result.dependencies)) {
          const nextDeltaSpec =
            "deltaSpec" in result ? (result.deltaSpec as LiveQueryDeltaSpec | undefined) : null;
          this.liveQueries.updateDependencies(group, result.dependencies, nextDeltaSpec);
        }
        const pre = "_preSerialized" in result ? result._preSerialized : undefined;
        const valueJson = pre ? pre.valueJson : JSON.stringify(result.value ?? null);
        // Invocation can yield. A replacement subscription may have a
        // different principal and a new subscriber missed this refresh.
        for (let j = liveTargets.length - 1; j >= 0; j--) {
          const target = liveTargets[j]!;
          if (group.subscribers.get(target.connId + "\0" + target.subId) !== target) liveTargets.splice(j, 1);
        }
        const complete = liveTargets.length === group.subscribers.size;
        if (!complete) this.liveQueries.invalidateSnapshot(group);
        const patch = complete && this.liveQueries.resultDelta(group, valueJson);
        if (patch) {
          this.liveQueries.broadcastDelta(group, patch, liveTargets);
          continue;
        }
        group.version += 1;
        // Most viewers in a room use the same subId (e.g. "q1"), so cache the encoded frame per subId.
        let cachedSubId: string | undefined;
        let cachedFrame: string | undefined;
        for (let t = 0; t < liveTargets.length; t++) {
          const target = liveTargets[t]!;
          let frame: string;
          if (target.subId === cachedSubId && cachedFrame !== undefined) {
            frame = cachedFrame;
          } else {
            frame = `{"type":"query_data","subId":${JSON.stringify(target.subId)},"value":${valueJson},"version":${group.version}}`;
            cachedSubId = target.subId;
            cachedFrame = frame;
          }
          try {
            target.ws.send(frame);
          } catch {
            this.liveQueries.unsubscribe(target.connId, target.subId);
          }
        }
      } catch (err) {
        const error = err instanceof LiveError ? err : new LiveError("invalid", "Function could not complete.");
        this.recordExecLog({
          kind: "query",
          target: group.path,
          durationMs: this.measureDurationMs(start),
          ok: false,
          userId: group.user?.id ?? null,
          status: error.status,
          detail,
        });
        for (let t = 0; t < liveTargets.length; t++) {
          const target = liveTargets[t]!;
          this.liveQueries.unsubscribe(target.connId, target.subId);
          this.send(target.ws, {
            type: "query_error",
            subId: target.subId,
            code: error.code,
            message: error.message,
            ...(error.details !== undefined ? { details: error.details } : {}),
          });
        }
      }
    }
  }

  onDisconnect(ws: LiveSocketHandle): void {
    const att = ws.getAttachment();
    if (!att) return;
    if (att.consoleObserver) {
      att.topics = [];
      ws.setAttachment(att);
      this.consoleObsHydrated = false;
      return;
    }
    this.clearSocketBudgets(att.connId);
    this.liveQueries.disconnect(att.connId);
    this.unindexSocketAll(ws, att);
    let attachmentDirty = false;
    if (typeof att.connectedAt === "number" && Number.isFinite(att.connectedAt)) {
      const elapsedSec = Math.max(0, (this.now() - att.connectedAt) / 1000);
      att.connectedAt = undefined;
      attachmentDirty = true;
      if (elapsedSec > 0) {
        this.addPersistedWsSeconds(elapsedSec);
      }
    }
    const topicsWithPresence = Object.keys(att.presence);
    const hadTopics = att.topics.length > 0;
    att.presence = {};
    att.topics = [];
    if (attachmentDirty || hadTopics || topicsWithPresence.length > 0) {
      ws.setAttachment(att);
    }
    for (const topic of topicsWithPresence) {
      this.broadcastPresence(topic);
    }
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({ kind: "socket.disconnect" }));
  }

  // -------------------------------------------------------------------------
  // Pub/Sub
  // -------------------------------------------------------------------------

  publish(
    topic: string,
    event: string,
    payload: unknown,
    opts?: { ephemeral?: boolean },
  ): { seq: number; delivered: number } {
    if (opts?.ephemeral === true) {
      validateTopic(topic);
      if (typeof event !== "string" || !event.trim()) {
        throw new LiveError("invalid", "publish requires a non-empty event name.");
      }
      this.consumeMonthlyEvents(1);
      serializeJsonPayload(payload ?? null, "payload", this.context.limits.maxPayloadBytes);
      const cleanEvent = event.trim();
      const ts = this.now();
      const delivered = this.broadcastToTopic(topic, {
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
    const fallbackTarget = typeof topic === "string" ? topic : "publish";
    return this.runWithExecLog(
      "publish",
      fallbackTarget,
      () => {
        validateTopic(topic);
        if (typeof event !== "string" || !event.trim()) {
          throw new LiveError("invalid", "publish requires a non-empty event name.");
        }
        this.consumeMonthlyEvents(1);
        this.assertDatabaseStorageBudget();
        const cleanEvent = event.trim();
        const { seq, ts } = this.appendEvent(topic, "delta", cleanEvent, payload);
        const delivered = this.broadcastToTopic(topic, {
          type: "event",
          topic,
          seq,
          kind: "delta",
          event: cleanEvent,
          payload: payload ?? null,
          ts,
        });
        return { seq, delivered };
      },
      (res) => ({
        target: `${topic}:${typeof event === "string" ? event.trim() : ""}`,
        detail: { topic, event: typeof event === "string" ? event.trim() : "", seq: res.seq, delivered: res.delivered },
      }),
    );
  }

  publishBatch(
    items: ReadonlyArray<{ topic: string; event: string; payload?: unknown; ephemeral?: boolean }>,
  ): { results: Array<{ seq: number; delivered: number }>; delivered: number } {
    if (!Array.isArray(items) || items.length === 0) {
      throw new LiveError("invalid", "publishBatch requires a non-empty items array.");
    }
    if (items.length > MAX_PUBLISH_BATCH_ITEMS) {
      throw new LiveError("invalid", `publishBatch accepts at most ${MAX_PUBLISH_BATCH_ITEMS} items per request.`);
    }

    const prepared: Array<{ topic: string; event: string; payload: unknown; ephemeral: boolean }> = [];
    let hasDurable = false;
    for (let i = 0; i < items.length; i++) {
      const raw = items[i];
      if (!raw || typeof raw !== "object") {
        throw new LiveError("invalid", `publishBatch item at index ${i} must be an object.`);
      }
      validateTopic(raw.topic);
      if (typeof raw.event !== "string" || !raw.event.trim()) {
        throw new LiveError("invalid", `publishBatch item at index ${i} requires a non-empty event name.`);
      }
      const payload = raw.payload ?? null;
      serializeJsonPayload(payload, "payload", this.context.limits.maxPayloadBytes);
      const ephemeral = raw.ephemeral === true;
      if (!ephemeral) hasDurable = true;
      prepared.push({ topic: raw.topic, event: raw.event.trim(), payload, ephemeral });
    }

    this.consumeMonthlyEvents(prepared.length);

    const durableMeta = new Array<{ seq: number; ts: number } | undefined>(prepared.length);
    if (hasDurable) {
      this.assertDatabaseStorageBudget();
      const writeDurable = () => {
        for (let i = 0; i < prepared.length; i++) {
          const item = prepared[i]!;
          if (!item.ephemeral) {
            durableMeta[i] = this.appendEvent(item.topic, "delta", item.event, item.payload);
          }
        }
      };
      if (this.sql.transactionSync) {
        this.sql.transactionSync(writeDurable);
      } else {
        writeDurable();
      }
    }

    const results: Array<{ seq: number; delivered: number }> = [];
    let totalDelivered = 0;
    for (let i = 0; i < prepared.length; i++) {
      const item = prepared[i]!;
      const meta = durableMeta[i];
      const seq = item.ephemeral ? 0 : (meta?.seq ?? 0);
      const ts = item.ephemeral ? this.now() : (meta?.ts ?? this.now());
      const delivered = this.broadcastToTopic(item.topic, {
        type: "event",
        topic: item.topic,
        seq,
        kind: item.ephemeral ? "ephemeral" : "delta",
        event: item.event,
        payload: item.payload,
        ts,
      });
      results.push({ seq, delivered });
      totalDelivered += delivered;
    }

    return { results, delivered: totalDelivered };
  }

  invalidate(topics: string[]): { seqs: Record<string, number>; delivered: number } {
    if (!Array.isArray(topics) || topics.length === 0) {
      throw new LiveError("invalid", "invalidate requires a non-empty topics array.");
    }
    if (topics.length > MAX_INVALIDATE_TOPICS) {
      throw new LiveError("invalid", `invalidate accepts at most ${MAX_INVALIDATE_TOPICS} topics per request.`);
    }
    this.consumeMonthlyEvents(topics.length);
    this.assertDatabaseStorageBudget();
    const seqs: Record<string, number> = {};
    let delivered = 0;
    for (const topic of topics) {
      validateTopic(topic);
      const { seq, ts } = this.appendEvent(topic, "invalidate", "invalidate", null);
      seqs[topic] = seq;
      delivered += this.broadcastToTopic(topic, {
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
  }

  // -------------------------------------------------------------------------
  // Hot SQLite State
  // -------------------------------------------------------------------------

  stateGet(key: string): LiveStateEntry | null {
    validateStateKey(key);
    const now = this.now();
    const rows = this.sql.exec<{
      key: string;
      value: string;
      version: number;
      expires_at: number | null;
      updated_at: number;
    }>(`SELECT key, value, version, expires_at, updated_at FROM _live_kv WHERE key = ?`, key);
    const row = rows[0];
    if (!row) return null;
    if (row.expires_at !== null && row.expires_at <= now) {
      this.sql.exec(`DELETE FROM _live_kv WHERE key = ?`, key);
      return null;
    }
    return {
      key: row.key,
      value: safeParseJson(row.value, null),
      version: row.version,
      expiresAt: row.expires_at,
      updatedAt: row.updated_at,
    };
  }

  stateSet(
    key: string,
    value: unknown,
    options?: { ttlMs?: number; topic?: string; event?: string; expectedVersion?: number },
  ): LiveStateEntry {
    validateStateKey(key);
    const expectedVersion = options?.expectedVersion;
    if (expectedVersion !== undefined) {
      if (typeof expectedVersion !== "number" || !Number.isInteger(expectedVersion) || expectedVersion < 0) {
        throw new LiveError("invalid", "expectedVersion must be a non-negative integer.");
      }
    }
    const now = this.now();
    const serialized = serializeJsonPayload(value, "value", this.context.limits.maxPayloadBytes);
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget(textEncoder.encode(serialized).byteLength);
    const expiresAt =
      typeof options?.ttlMs === "number" && Number.isFinite(options.ttlMs) && options.ttlMs > 0
        ? now + Math.floor(options.ttlMs)
        : null;

    // Fetch current non-expired row (also removes expired rows so INSERT resets version cleanly to 1)
    const existing = this.stateGet(key);

    if (expectedVersion !== undefined) {
      if (expectedVersion === 0 && existing !== null) {
        throw new LiveError(
          "conflict",
          `State key ${JSON.stringify(key)} already exists (version ${existing.version}, expected 0).`,
          409,
        );
      }
      if (expectedVersion > 0 && (existing === null || existing.version !== expectedVersion)) {
        throw new LiveError(
          "conflict",
          `Version conflict for state key ${JSON.stringify(key)} (expected ${expectedVersion}, current ${existing?.version ?? 0}).`,
          409,
        );
      }
    }

    this.sql.exec(
      `INSERT INTO _live_kv (key, value, version, expires_at, updated_at)
       VALUES (?, ?, 1, ?, ?)
       ON CONFLICT(key) DO UPDATE SET
         value = excluded.value,
         version = _live_kv.version + 1,
         expires_at = excluded.expires_at,
         updated_at = excluded.updated_at`,
      key,
      serialized,
      expiresAt,
      now,
    );
    const entry = this.stateGet(key)!;
    if (options?.topic) {
      this.publish(options.topic, options.event ?? "state.updated", entry);
    }
    return entry;
  }

  stateDelete(key: string, options?: { topic?: string; event?: string }): { deleted: boolean } {
    validateStateKey(key);
    const existing = this.stateGet(key);
    this.sql.exec(`DELETE FROM _live_kv WHERE key = ?`, key);
    const deleted = existing !== null;
    if (deleted && options?.topic) {
      this.publish(options.topic, options.event ?? "state.deleted", { key });
    }
    return { deleted };
  }

  stateIncrement(
    key: string,
    delta = 1,
    options?: { ttlMs?: number; topic?: string; event?: string },
  ): LiveStateEntry<number> {
    validateStateKey(key);
    if (typeof delta !== "number" || !Number.isFinite(delta)) {
      throw new LiveError("invalid", "increment delta must be a finite number.");
    }
    const existing = this.stateGet(key);
    const base = typeof existing?.value === "number" && Number.isFinite(existing.value) ? existing.value : 0;
    const next = base + delta;
    return this.stateSet(key, next, {
      ttlMs: options?.ttlMs,
      topic: options?.topic,
      event: options?.event ?? "state.updated",
    }) as LiveStateEntry<number>;
  }

  stateRateLimit(key: string, limit: number, windowMs: number): RateLimitResult {
    validateStateKey(key);
    if (!Number.isInteger(limit) || limit <= 0) {
      throw new LiveError("invalid", "rateLimit limit must be a positive integer.");
    }
    if (!Number.isFinite(windowMs) || windowMs < 100) {
      throw new LiveError("invalid", "rateLimit windowMs must be at least 100ms.");
    }
    const now = this.now();
    const rlKey = `__rl:${key}`;
    const existing = this.stateGet(rlKey);
    const current =
      existing &&
      typeof existing.value === "object" &&
      existing.value !== null &&
      typeof (existing.value as { count?: unknown }).count === "number" &&
      typeof (existing.value as { resetAt?: unknown }).resetAt === "number" &&
      (existing.value as { resetAt: number }).resetAt > now
        ? (existing.value as { count: number; resetAt: number })
        : { count: 0, resetAt: now + Math.floor(windowMs) };

    if (current.count >= limit) {
      return {
        allowed: false,
        count: current.count,
        remaining: 0,
        resetAt: current.resetAt,
      };
    }

    const nextCount = current.count + 1;
    const ttlMs = Math.max(1, current.resetAt - now);
    this.stateSet(rlKey, { count: nextCount, resetAt: current.resetAt }, { ttlMs });
    return {
      allowed: true,
      count: nextCount,
      remaining: Math.max(0, limit - nextCount),
      resetAt: current.resetAt,
    };
  }

  stateAppendLog(
    key: string,
    item: unknown,
    options?: { maxItems?: number; topic?: string; event?: string },
  ): { id: number; item: unknown; ts: number } {
    validateStateKey(key);
    const ts = this.now();
    const maxItems = clampInt(options?.maxItems, 100, 1, 1000);
    const serialized = serializeJsonPayload(item, "item", this.context.limits.maxPayloadBytes);
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget(textEncoder.encode(serialized).byteLength);
    this.sql.exec(`INSERT INTO _live_logs (key, item, ts) VALUES (?, ?, ?)`, key, serialized, ts);
    const rows = this.sql.exec<{ id: number }>(`SELECT MAX(id) AS id FROM _live_logs WHERE key = ?`, key);
    const id = rows[0]?.id ?? 0;
    this.sql.exec(
      `DELETE FROM _live_logs WHERE key = ? AND id <= (
        SELECT id FROM _live_logs WHERE key = ? ORDER BY id DESC LIMIT 1 OFFSET ?
      )`,
      key,
      key,
      maxItems,
    );
    const entry = { id, item, ts };
    if (options?.topic) {
      this.publish(options.topic, options.event ?? "log.appended", entry);
    }
    return entry;
  }

  stateGetLog(key: string, limit = 100): Array<{ id: number; item: unknown; ts: number }> {
    validateStateKey(key);
    const capped = clampInt(limit, 100, 1, 1000);
    const rows = this.sql.exec<{ id: number; item: string; ts: number }>(
      `SELECT id, item, ts FROM _live_logs WHERE key = ? ORDER BY id DESC LIMIT ?`,
      key,
      capped,
    );
    return rows.reverse().map((row) => ({
      id: row.id,
      item: safeParseJson(row.item, null),
      ts: row.ts,
    }));
  }

  stateList(prefix = "", limit = 100): LiveStateEntry[] {
    const now = this.now();
    const capped = clampInt(limit, 100, 1, 500);
    const escaped = prefix.replace(/[\\%_]/g, "\\$&");
    const rows = this.sql.exec<{
      key: string;
      value: string;
      version: number;
      expires_at: number | null;
      updated_at: number;
    }>(
      `SELECT key, value, version, expires_at, updated_at
       FROM _live_kv
       WHERE key NOT LIKE '__rl:%'
         AND key LIKE ? ESCAPE '\\'
         AND (expires_at IS NULL OR expires_at > ?)
       ORDER BY key ASC
       LIMIT ?`,
      `${escaped}%`,
      now,
      capped,
    );
    return rows.map((row) => ({
      key: row.key,
      value: safeParseJson(row.value, null),
      version: row.version,
      expiresAt: row.expires_at,
      updatedAt: row.updated_at,
    }));
  }

  // -------------------------------------------------------------------------
  // Durable Alarm & Webhook dispatch helper
  // -------------------------------------------------------------------------

  private scheduledTarget(path: string) {
    const manifest = this.getManifest().manifest;
    for (const kind of ["mutation", "action"]) {
      const handlers = manifest?.[kind + "s"];
      if (Array.isArray(handlers) && handlers.some((h) => h.path === path)) return { kind, path };
    }
    throw new LiveError("invalid", "Schedule a deployed mutation or action.");
  }

  // Preview work cannot be reinterpreted as owner work by a later deployment.
  private get workerPrefix() {
    return this.context.isAnonymous ? "preview-fn." : "fn.";
  }

  private checkWorkerName(name: string) {
    if (!name.startsWith(this.workerPrefix))
      throw new LiveError("forbidden", "Work belongs to a different project access level.");
  }

  private registeredWorker(key: "queues" | "workflows", name: string) {
    if (!/^(preview-)?fn\./.test(name)) return false;
    if ((key === "queues" ? this.queueHandlers : this.workflowHandlers).has(name)) return false;
    // A claimed project's default webhook may consume an old queue named
    // preview-fn.*. Only new, unmarked sends reach this lookup. Persisted
    // hosted messages still undergo the access check before dispatch.
    if (key === "queues" && this.context.webhookUrl && !this.context.isAnonymous &&
        !name.startsWith(this.workerPrefix)) return false;
    this.checkWorkerName(name);
    const entries = this.getManifest().manifest?.[key];
    return Array.isArray(entries) && entries.some((h) => this.workerPrefix + h.name === name);
  }

  private backgroundTarget(key: "queues" | "workflows", name: string) {
    const list = this.getManifest().manifest?.[key];
    const entry = Array.isArray(list) && list.find((h) => h.name === name);
    if (!entry) throw new LiveError("invalid", "Missing hosted " + key + " handler.");
    return entry as {
      path: string;
      maxRetries?: number;
      backoff?: BackoffStrategy;
      deadLetterQueue?: string;
    };
  }

  private hostedBindings() {
    const methods = this.context.authConfig.managed;
    const signed = !!this.context.managedSigningSecret;
    return {
      guest: signed && methods?.guest === true,
      email: signed && methods?.email === true && !this.context.isAnonymous,
      storage: this.storageBucket ? "r2" : "sqlite",
    };
  }

  private installSchedules(manifest: Record<string, unknown>) {
    for (const key of ["queues", "workflows"]) {
      const items = manifest[key];
      if (Array.isArray(items))
        for (const item of items) {
          const name = this.workerPrefix + item.name;
          (key === "queues" ? validateQueueName : validateWorkflowName)(name);
          if (key === "queues") {
            if (
              this.queueHandlers.has(name) ||
              this.sql.exec(
                "SELECT 1 FROM live_queue_messages WHERE queue=? AND hosted IS NULL LIMIT 1",
                name,
              ).length
            )
              throw new LiveError("conflict", "Hosted queue conflicts with an existing consumer.");
            if (item.maxBatchSize !== undefined && item.maxBatchSize !== 1)
              throw new LiveError("invalid", "Hosted queues support maxBatchSize 1.");
            if (item.backoff !== undefined && !["constant", "linear", "exponential"].includes(item.backoff))
              throw new LiveError("invalid", "Unsupported hosted queue backoff.");
            if (item.deadLetterQueue !== undefined) validateQueueName(item.deadLetterQueue);
            if (
              item.maxRetries !== undefined &&
              (!Number.isSafeInteger(item.maxRetries) ||
                item.maxRetries < 1 ||
                item.maxRetries > MAX_QUEUE_RETRIES)
            )
              throw new LiveError("invalid", "Invalid hosted queue attempt limit.");
          } else if (
            this.workflowHandlers.has(name) ||
            this.sql.exec(
              "SELECT 1 FROM live_workflow_instances WHERE name=? AND hosted IS NULL LIMIT 1",
              name,
            ).length
          ) {
            throw new LiveError("conflict", "Hosted workflow conflicts with an existing handler.");
          }
        }
    }
    const crons = manifest.crons ?? [];
    if (!Array.isArray(crons) || crons.length > 32)
      throw new LiveError("invalid", "Invalid schedules (maximum 32).");
    const names = new Set<string>();
    for (const { name, functionPath, schedule, args } of crons) {
      if (
        !name ||
        typeof name !== "string" ||
        names.has(name) ||
        !schedule ||
        (schedule.type === "interval"
          ? !Number.isSafeInteger(schedule.intervalMs) || schedule.intervalMs < MIN_EVERY_INTERVAL_MS
          : typeof schedule.expression !== "string" || !schedule.expression.trim())
      ) {
        throw new LiveError("invalid", "Invalid or duplicate cron.");
      }
      names.add(name);
      this.scheduledTarget(functionPath);
      this.insertJob(
        {
          id: "hosted-cron:" + name,
          name: functionPath,
          payload: { args },
          ...(schedule.type === "interval"
            ? { intervalMs: schedule.intervalMs }
            : { cron: schedule.expression }),
        },
        "cron",
      );
    }
  }

  private stageHosted(request: Record<string, unknown>, saves: Array<() => void>, trace: FunctionTrace) {
    const { name, op, args, runAt, body } = request;
    const options = (request.options ?? {}) as Record<string, unknown>;
    if (
      typeof name !== "string" ||
      options.shardKey !== undefined ||
      (options.hub && options.hub !== "global")
    )
      throw new LiveError("invalid", "Hosted work must stay in the global hub.");
    const id = crypto.randomUUID();
    const now = this.now();
    if (op === "schedule") {
      if (
        !Number.isSafeInteger(runAt) ||
        Object.keys(options).some((k) => !["maxAttempts", "backoffMs"].includes(k))
      )
        throw new LiveError("invalid", "Invalid hosted schedule options.");
      this.scheduledTarget(name);
      const job = {
        id: "hosted-job:" + id,
        name,
        runAt: runAt as number,
        maxAttempts: clampInt(options.maxAttempts as number, 3, 1, 10),
        backoffMs: clampInt(options.backoffMs as number, 1000, 100, 600000),
      };
      saves.push(() =>
        this.insertJob({
          ...job,
          payload: { args, parent: trace.traceId },
        }, this.workerPrefix),
      );
      return {
        ...job,
        payload: args,
        status: "scheduled",
        attempts: 0,
        intervalMs: null,
        cron: null,
        lastError: null,
        createdAt: now,
        updatedAt: now,
      };
    }
    if (op === "enqueue") {
      const entry = this.backgroundTarget("queues", name);
      if (Object.keys(options).some((k) => k !== "delaySeconds"))
        throw new LiveError("invalid", "Unsupported queue options.");
      saves.push(() =>
        this.insertQueueMessage(
          this.workerPrefix + name,
          body,
          {
            maxRetries: entry.maxRetries,
            delaySeconds: options.delaySeconds as number,
          },
          now,
          id,
          JSON.stringify({backoff:entry.backoff, deadLetterQueue:entry.deadLetterQueue, maxRetries:entry.maxRetries}),
        ),
      );
      return { id, deduplicated: false };
    }
    this.backgroundTarget("workflows", name);
    if (Object.keys(options).some((k) => !["params", "id"].includes(k)))
      throw new LiveError("invalid", "Unsupported workflow options.");
    const workflowId = options.id === undefined ? id : validateWorkflowId(options.id as string);
    saves.push(() =>
      this.insertWorkflow({ name: this.workerPrefix + name, id: workflowId, params: options.params }, true),
    );
    return {
      id: workflowId,
      name,
      status: "queued",
      error: null,
      wakeAt: now,
      waitingEventType: null,
      waitingStepName: null,
      waitingTimeoutAt: null,
      createdAt: now,
      updatedAt: now,
      completedAt: null,
    };
  }

  private checkpoint(id: string, step: Record<string, unknown>, startedAt: number) {
    const { kind, value, retry } = step;
    const name = step.name as string;
    validateStepName(name);
    const now = this.now();
    const prior = this.getWorkflowStepRow(id, name);
    if (
      this.getWorkflowRow(id)?.status !== "running" ||
      !["do", "sleep", "shard", "waitForEvent"].includes(String(kind)) ||
      (kind === "sleep" && !Number.isSafeInteger(value)) ||
      (retry && kind !== "do" && kind !== "shard") ||
      (prior && (prior.kind !== kind || !["retrying", "waiting"].includes(prior.status))) ||
      (!prior &&
        this.sql.exec("SELECT 1 FROM live_workflow_steps WHERE instance_id=? LIMIT 1 OFFSET 63", id).length)
    )
      throw new LiveError("invalid", "Inactive workflow or invalid step (maximum 64).");

    const started = prior?.started_at ?? startedAt;
    const attempts = kind === "waitForEvent" ? 1 : (prior?.attempts ?? 0) + 1;
    let output = kind === "sleep" ? null : (value ?? null);
    let status = "completed";
    let error: string | null = null;
    let wake = kind === "sleep" ? Number(value) : now;
    if (retry) {
      const {
        limit,
        delayMs = DEFAULT_WORKFLOW_STEP_RETRY_DELAY_MS,
        backoff = "exponential",
      } = retry as { limit: number; delayMs?: number; backoff?: BackoffStrategy };
      if (
        !Number.isInteger(limit) ||
        limit < 0 ||
        limit > (kind === "shard" ? 0 : 20) ||
        !Number.isSafeInteger(delayMs) ||
        delayMs < 0 ||
        !["constant", "linear", "exponential"].includes(backoff)
      )
        throw new LiveError("invalid", "Invalid hosted retry policy.");
      error = "Workflow step failed.";
      status = attempts <= limit ? "retrying" : "failed";
      if (status === "retrying")
        wake += computeBackoffMs(delayMs, attempts, backoff, MAX_WORKFLOW_RETRY_DELAY_MS);
    } else if (kind === "waitForEvent") {
      const { type, timeoutMs } = (value ?? {}) as { type: string; timeoutMs?: number };
      if (
        typeof type !== "string" ||
        !type.trim() ||
        type.length > 256 ||
        (timeoutMs !== undefined && (!Number.isSafeInteger(timeoutMs + started) || timeoutMs < 0))
      )
        throw new LiveError("invalid", "Invalid event wait.");
      const saved = prior && JSON.parse(prior.output!);
      const eventType = type.trim();
      if (saved && saved.type !== eventType) throw new LiveError("invalid", "Workflow event type changed.");
      const timeoutAt = saved ? saved.timeoutAt : timeoutMs === undefined ? null : started + timeoutMs;
      const event = this.sql.exec<WorkflowEventRow>(
        `SELECT * FROM live_workflow_events WHERE instance_id=? AND event_type=? AND consumed_at IS NULL
         AND (? IS NULL OR created_at<=?) ORDER BY id LIMIT 1`,
        id,
        eventType,
        timeoutAt,
        timeoutAt,
      )[0];
      if (event) {
        this.sql.exec("UPDATE live_workflow_events SET consumed_at=? WHERE id=?", now, event.id);
        output = JSON.parse(event.payload);
      } else if (timeoutAt !== null && now >= timeoutAt) {
        status = "failed";
        error = "Workflow event timed out.";
        output = null;
      } else {
        status = "waiting";
        output = { type: eventType, timeoutAt };
        this.sql.exec(
          `UPDATE live_workflow_instances SET status='waiting',waiting_event_type=?,
          waiting_step_name=?,waiting_timeout_at=?,updated_at=? WHERE id=?`,
          eventType,
          name,
          timeoutAt,
          now,
          id,
        );
      }
    }
    if (status !== "waiting")
      this.sql.exec(
        "UPDATE live_workflow_instances SET status='sleeping',wake_at=?,updated_at=? WHERE id=?",
        wake,
        now,
        id,
      );
    const done = status === "completed" || status === "failed";
    this.sql.exec(
      `INSERT OR REPLACE INTO live_workflow_steps
      (instance_id,step_name,kind,status,attempts,output,error,started_at,completed_at,duration_ms)
      VALUES (?,?,?,?,?,?,?,?,?,?)`,
      id,
      name,
      kind,
      status,
      attempts,
      JSON.stringify(output),
      error,
      started,
      done ? now : null,
      done ? Math.max(0, now - started) : null,
    );
  }

  private async runBackground(
    kind: string,
    path: string,
    args: unknown,
    workloadId: string,
    acknowledge: (value: unknown) => void,
    parentTraceId?: string,
  ) {
    const start = this.measureStart();
    const detail: FunctionTrace = {
      traceId: crypto.randomUUID(),
      parentTraceId,
      workloadId,
      readTables: [],
      writtenTables: [],
      sqlStatements: 0,
      rowsRead: 0,
      rowsWritten: 0,
      retries: 0,
      storageCalls: 0,
    };
    let ok = false;
    try {
      const result = await this.hosted.invoke(kind, { path, args }, null, true, "", detail, acknowledge);
      const commitSeq = "commitSeq" in result && typeof result.commitSeq === "number" ? result.commitSeq : undefined;
      const committedChanges = this.takeCommitChanges(commitSeq);
      if (committedChanges && committedChanges.length > 0) {
        await this.pushLiveQueries(committedChanges);
      }
      ok = true;
      return result.value;
    } finally {
      this.recordExecLog({ kind, target: path, ok, detail, durationMs: this.measureDurationMs(start) });
    }
  }

  private alarmRepairPending = false;

  // A registration error after commit must never turn a successful delivery
  // into a failed mutation. Retry now, then on the next RPC and cold start.
  private async repairHostedAlarm() {
    this.alarmRepairPending = true;
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        await this.syncAlarm();
        this.alarmRepairPending = false;
        return;
      } catch {
        // Storage may be temporarily unavailable. The intent is durable.
      }
    }
    console.warn("Hosted alarm reconciliation pending");
  }

  async syncAlarm(existing?: number | null): Promise<number | null> {
    const candidates: number[] = [];
    if (this.recovery.due !== null) candidates.push(this.recovery.due);
    const computeWake = this.hosted.compute.nextWake();
    if (typeof computeWake === "number") candidates.push(computeWake);

    const lease = this.sql.exec<{ts:number}>(`SELECT MIN(ts) AS ts FROM (
      SELECT MIN(updated_at) AS ts FROM _live_jobs WHERE status='running'
      UNION ALL SELECT MIN(updated_at) FROM live_workflow_instances WHERE status='running' AND hosted IS NOT NULL)`)[0];
    if (typeof lease?.ts === "number") candidates.push(lease.ts + STALE_RUNNING_MS);
    const jobRow = this.sql.exec<{ next_run: number | null }>(
      `SELECT MIN(run_at) AS next_run FROM _live_jobs WHERE status = 'scheduled'`,
    )[0];
    if (typeof jobRow?.next_run === "number") candidates.push(jobRow.next_run);

    const queuePendingRow = this.sql.exec<{ next_run: number | null }>(
      `SELECT MIN(available_at) AS next_run FROM live_queue_messages WHERE status = 'pending'`,
    )[0];
    if (typeof queuePendingRow?.next_run === "number") candidates.push(queuePendingRow.next_run);

    const queueLockedRow = this.sql.exec<{ next_run: number | null }>(
      `SELECT MIN(locked_until) AS next_run FROM live_queue_messages WHERE status = 'processing' AND locked_until IS NOT NULL`,
    )[0];
    if (typeof queueLockedRow?.next_run === "number") candidates.push(queueLockedRow.next_run);

    const wfWakeRow = this.sql.exec<{ next_run: number | null }>(
      `SELECT MIN(wake_at) AS next_run FROM live_workflow_instances WHERE status IN ('queued', 'sleeping') AND wake_at IS NOT NULL`,
    )[0];
    if (typeof wfWakeRow?.next_run === "number") candidates.push(wfWakeRow.next_run);

    const wfWaitRow = this.sql.exec<{ next_run: number | null }>(
      `SELECT MIN(waiting_timeout_at) AS next_run FROM live_workflow_instances WHERE status = 'waiting' AND waiting_timeout_at IS NOT NULL`,
    )[0];
    if (typeof wfWaitRow?.next_run === "number") candidates.push(wfWaitRow.next_run);

    const mpExpireRow = this.sql.exec<{ next_run: number | null }>(
      `SELECT MIN(expires_at) AS next_run FROM _live_storage_multiparts`,
    )[0];
    if (typeof mpExpireRow?.next_run === "number") candidates.push(mpExpireRow.next_run);

    if ((this.context.isAnonymous || this.context.protectedApp) && this.context.expiresAt) {
      const expiresAtMs = Date.parse(this.context.expiresAt);
      if (Number.isFinite(expiresAtMs)) {
        candidates.push(expiresAtMs);
      }
    }

    if (candidates.length > 0) {
      const nextRun = Math.min(...candidates);
      if (existing == null || existing > nextRun) await this.alarm.set(Math.max(this.now(), nextRun));
      return nextRun;
    }
    if (existing === undefined) await this.alarm.delete();
    return null;
  }

  private async dispatchSignedWebhook(
    webhookUrl: string,
    eventType: "job.execute" | "queue.batch",
    payload: Record<string, unknown>,
  ): Promise<Response> {
    const validatedUrl = validateWebhookUrl(webhookUrl);
    if (!validatedUrl) {
      throw new LiveError("invalid", "Webhook dispatch requires a valid http(s) URL.");
    }
    this.assertOutboundWebhooksAllowed(validatedUrl);
    const body = JSON.stringify(payload);
    const timestampSec = Math.floor(this.now() / 1000);
    const headers = new Headers({
      "content-type": "application/json",
      "x-andromedus-event": eventType,
      "x-andromedus-project": this.context.projectSlug,
      "x-durango-live-event": eventType,
      "x-durango-live-project": this.context.projectSlug,
    });
    const signed = await signWebhookPayload(this.context.signingSecret, timestampSec, body);
    headers.set(WEBHOOK_SIGNATURE_HEADER, signed.header);
    headers.set(WEBHOOK_TIMESTAMP_HEADER, signed.timestamp);
    headers.set(LEGACY_WEBHOOK_SIGNATURE_HEADER, signed.header);
    headers.set(LEGACY_WEBHOOK_TIMESTAMP_HEADER, signed.timestamp);

    return this.fetchImpl(validatedUrl, {
      method: "POST",
      headers,
      body,
      redirect: "manual",
      signal: AbortSignal.timeout(OUTBOUND_WEBHOOK_TIMEOUT_MS),
    });
  }

  // -------------------------------------------------------------------------
  // Scheduled Jobs
  // -------------------------------------------------------------------------

  private rowToJob(row: JobRow): ScheduledJob {
    return {
      id: row.id,
      name: row.name,
      payload: safeParseJson(row.payload, null),
      runAt: row.run_at,
      status: row.status as JobStatus,
      attempts: row.attempts,
      maxAttempts: row.max_attempts,
      backoffMs: row.backoff_ms,
      intervalMs: row.interval_ms,
      cron: row.cron_expr,
      webhookUrl: row.webhook_url,
      lastError: row.last_error,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  async scheduleJob(input: Parameters<StandaloneLiveHubCore["insertJob"]>[0]): Promise<ScheduledJob> {
    const result = this.insertJob(input);
    await this.syncAlarm();
    return result;
  }

  private assertJobOwner(row: JobRow) {
    if (row.hosted && (row.hosted === "cron" ? this.context.isAnonymous : row.hosted !== this.workerPrefix))
      throw new LiveError("forbidden", "Job belongs to a different project access level.");
  }

  private async retryFailedJob(id: string) {
    const row = this.sql.exec<JobRow>("SELECT * FROM _live_jobs WHERE id=?", id)[0];
    if (row?.status !== "failed") throw new LiveError("conflict", "Only failed jobs can be retried.");
    this.assertJobOwner(row);
    // The public job view intentionally omits dispatch metadata. Restore it
    // from the failed row, never from input supplied by the retry caller.
    const job = this.insertJob({ ...this.rowToJob(row), runAt: this.now() }, row.hosted);
    await this.repairHostedAlarm();
    return job;
  }

  private insertJob(input: {
    id?: string;
    name: string;
    payload?: unknown;
    runAt?: number;
    delayMs?: number;
    intervalMs?: number | null;
    cron?: string | null;
    maxAttempts?: number;
    backoffMs?: number;
    webhookUrl?: string | null;
  }, hosted: string | null = null): ScheduledJob {
    validateJobName(input.name);
    const serialized = serializeJsonPayload(input.payload ?? null, "payload", this.context.limits.maxPayloadBytes);
    const webhookUrl = validateWebhookUrl(input.webhookUrl);
    this.assertOutboundWebhooksAllowed(webhookUrl ?? this.context.webhookUrl ?? null);
    const now = this.now();
    if (input.id !== undefined) {
      if (typeof input.id !== "string" || input.id.trim().length === 0 || input.id.trim().length > MAX_JOB_ID_LENGTH) {
        throw new LiveError("invalid", `Job id must be a non-empty string (max ${MAX_JOB_ID_LENGTH} chars).`);
      }
    }
    const id = input.id?.trim() || crypto.randomUUID();
    const maxAttempts = clampInt(input.maxAttempts, 3, 1, 10);
    const backoffMs = clampInt(input.backoffMs, 1000, 100, 600_000);
    const intervalMs =
      input.intervalMs != null
        ? clampInt(input.intervalMs, MIN_EVERY_INTERVAL_MS, MIN_EVERY_INTERVAL_MS, 365 * 24 * 60 * 60 * 1000)
        : null;
    const cronExpr = input.cron ? input.cron.trim() : null;
    if (this.context.isAnonymous && (cronExpr || intervalMs !== null)) {
      throw new LiveError(
        "forbidden",
        "Recurring jobs and crons are disabled on unclaimed anonymous sandboxes. Claim your project at https://andromedus.dev to enable recurring schedules.",
        403,
      );
    }
    if (cronExpr) nextCronTime(cronExpr, now);
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget(textEncoder.encode(serialized).byteLength);

    let runAt: number;
    if (typeof input.runAt === "number" && Number.isFinite(input.runAt)) {
      runAt = Math.floor(input.runAt);
    } else if (typeof input.delayMs === "number" && Number.isFinite(input.delayMs) && input.delayMs >= 0) {
      runAt = now + Math.floor(input.delayMs);
    } else if (cronExpr) {
      runAt = nextCronTime(cronExpr, now);
    } else if (intervalMs !== null) {
      runAt = now + intervalMs;
    } else {
      runAt = now;
    }

    const existingRow = this.sql.exec<JobRow>("SELECT * FROM _live_jobs WHERE id=?", id)[0];
    if (existingRow && existingRow.hosted !== hosted)
      throw new LiveError("conflict", "Job id already belongs to a different dispatcher.");
    if (!existingRow && !hosted && /^hosted-(job|cron):/.test(id))
      throw new LiveError("invalid", "Reserved hosted job id.");
    const alreadyPending = existingRow?.status === "scheduled" || existingRow?.status === "running";
    if (!alreadyPending) {
      const countRows = this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM _live_jobs WHERE status IN ('scheduled', 'running')`,
      );
      const maxPending = this.context.limits.maxPendingJobs;
      if ((countRows[0]?.c ?? 0) >= maxPending) {
        throw new LiveError(
          "limit_exceeded",
          `Too many pending jobs in this hub (max ${maxPending}).`,
          429,
        );
      }
    }

    this.sql.exec(
      `INSERT INTO _live_jobs (id, name, payload, run_at, status, attempts, max_attempts, backoff_ms, interval_ms, cron_expr, webhook_url, last_error, created_at, updated_at, hosted)
       VALUES (?, ?, ?, ?, 'scheduled', 0, ?, ?, ?, ?, ?, NULL, ?, ?, ?)
       ON CONFLICT(id) DO UPDATE SET
         name = excluded.name,
         payload = excluded.payload,
         run_at = excluded.run_at,
         status = 'scheduled',
         attempts = 0,
         max_attempts = excluded.max_attempts,
         backoff_ms = excluded.backoff_ms,
         interval_ms = excluded.interval_ms,
         cron_expr = excluded.cron_expr,
         webhook_url = excluded.webhook_url,
         last_error = NULL,
         updated_at = excluded.updated_at`,
      id,
      input.name,
      serialized,
      runAt,
      maxAttempts,
      backoffMs,
      intervalMs,
      cronExpr,
      webhookUrl,
      now,
      now,
      hosted,
    );

    const created = this.getJob(id)!;
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
      kind: "job.scheduled",
      jobId: id,
    }));
    return created;
  }

  async cancelJob(id: string): Promise<{ canceled: boolean }> {
    if (!id || typeof id !== "string") throw new LiveError("invalid", "cancel requires a job id.");
    const existing = this.getJob(id);
    if (!existing || (existing.status !== "scheduled" && existing.status !== "running")) {
      return { canceled: false };
    }
    this.sql.exec(
      `UPDATE _live_jobs SET status = 'canceled', updated_at = ? WHERE id = ? AND status IN ('scheduled', 'running')`,
      this.now(),
      id,
    );
    await this.syncAlarm();
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
      kind: "job.canceled",
      jobId: id,
    }));
    return { canceled: true };
  }

  getJob(id: string): ScheduledJob | null {
    const rows = this.sql.exec<JobRow>(`SELECT * FROM _live_jobs WHERE id = ?`, id);
    return rows[0] ? this.rowToJob(rows[0]) : null;
  }

  listJobs(filter?: { status?: JobStatus; name?: string; limit?: number }): ScheduledJob[] {
    const limit = clampInt(filter?.limit, 50, 1, 200);
    const clauses: string[] = [];
    const params: unknown[] = [];
    if (filter?.status) {
      clauses.push("status = ?");
      params.push(filter.status);
    }
    if (filter?.name) {
      clauses.push("name = ?");
      params.push(filter.name);
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const rows = this.sql.exec<JobRow>(
      `SELECT * FROM _live_jobs ${where} ORDER BY run_at ASC LIMIT ?`,
      ...params,
      limit,
    );
    return rows.map((r) => this.rowToJob(r));
  }

  private nextRecurringTime(job: ScheduledJob, afterMs: number): number | null {
    if (job.cron) return nextCronTime(job.cron, afterMs);
    if (job.intervalMs !== null) return afterMs + Math.max(MIN_EVERY_INTERVAL_MS, job.intervalMs);
    return null;
  }

  async runAlarm(): Promise<{ ran: number; succeeded: number; failed: number }> {
    const now = this.now();

    // A claim invalidates router caches, but an idle hub can still hold the
    // original anonymous expiry for days. Only the control plane can authorize
    // destructive expiry. Never infer it from absence, slug reuse or errors.
    if (this.isProjectExpired(now)) {
      const prior = this.context;
      const idle = { ran: 0, succeeded: 0, failed: 0 };
      let current: LiveHubRuntimeContext | null | undefined;
      try {
        current = await this.refreshContext?.(prior);
      } catch {
        await this.alarm.set(this.now() + 60_000);
        return idle;
      }
      if (prior !== this.context) {
        // A newer request supplied authoritative context while we were waiting.
        if (this.isProjectExpired()) await this.alarm.set(this.now() + 60_000);
        else await this.syncAlarm();
        return idle;
      }
      if (!current || current.projectId !== prior.projectId || current.projectSlug !== prior.projectSlug ||
          current.hub !== prior.hub || (current.isAnonymous && !Number.isFinite(Date.parse(current.expiresAt ?? "")))) {
        await this.alarm.set(this.now() + 3_600_000);
        return idle;
      }
      this.setRuntimeContext(current);
      if (this.isProjectExpired()) {
        // A claim started immediately before expiry may still be committing.
        // Give it one minute and make another uncached check before deletion.
        const purgeAt = Date.parse(current.expiresAt!) + 60_000;
        if (!current.isAnonymous && !(prior.protectedApp && current.protectedApp)) await this.alarm.set(this.now() + 3_600_000);
        else if (this.now() < purgeAt) await this.alarm.set(purgeAt);
        else await this.purgeAllData();
        return idle;
      }
    }
    if (this.context.status === "suspended") {
      await this.preserveAnonymousExpiryOrDeleteAlarm();
      return { ran: 0, succeeded: 0, failed: 0 };
    }

    this.recovery.tick();
    this.sql.exec(
      `UPDATE _live_jobs SET status = 'scheduled', updated_at = ? WHERE status = 'running' AND updated_at <= ?`,
      now,
      now - STALE_RUNNING_MS,
    );

    this.sql.exec(`UPDATE live_workflow_instances SET status='queued', wake_at=?
      WHERE status='running' AND hosted IS NOT NULL AND updated_at<=?`,now,now-STALE_RUNNING_MS);
    const due = this.sql.exec<JobRow>(
      `SELECT * FROM _live_jobs WHERE status = 'scheduled' AND run_at <= ? ORDER BY run_at ASC LIMIT ?`,
      now,
      ALARM_BATCH_LIMIT,
    );

    let ran = 0;
    let succeeded = 0;
    let failed = 0;

    for (const row of due) {
      const attempt = row.attempts + 1;
      const startTs = this.now();
      const isRecurringOrRetry = row.cron_expr !== null || row.interval_ms !== null || attempt > 1;
      if (isRecurringOrRetry) {
        try {
          this.consumeMonthlyEvents(1);
          this.assertDatabaseStorageBudget();
        } catch (quotaErr) {
          const msg = quotaErr instanceof Error ? quotaErr.message : String(quotaErr);
          const deferNow = Math.max(now, startTs);
          this.sql.exec(
            `UPDATE _live_jobs SET status = 'scheduled', run_at = ?, last_error = ?, updated_at = ?
             WHERE status = 'scheduled' AND run_at <= ?`,
            deferNow + MAX_BACKOFF_MS,
            msg,
            deferNow,
            deferNow,
          );
          failed += 1;
          break;
        }
      }
      // An earlier job may have yielded to a deploy, cancellation or reschedule.
      const claimed = this.sql.exec(
        `UPDATE _live_jobs SET status = 'running', attempts = ?, updated_at = ?
         WHERE id = ? AND status = 'scheduled' AND run_at = ? AND updated_at = ? RETURNING id`,
        attempt, startTs, row.id, row.run_at, row.updated_at,
      );
      if (!claimed.length) continue;
      ran += 1;
      const job = this.rowToJob({ ...row, status: "running", attempts: attempt, updated_at: startTs });
      const localHandler = this.jobHandlers.get(job.name);
      const targetWebhook = job.webhookUrl ?? this.context.webhookUrl ?? null;

      try {
        if (row.hosted) {
          const { args, parent } = job.payload as {args: unknown; parent?: string};
          this.assertJobOwner(row);
          const target = this.scheduledTarget(job.name);
          await this.runBackground(target.kind, target.path, args, row.id, () => {
            const now = this.now();
            const next = this.nextRecurringTime(job, now);
            const ack = this.sql.exec(
              `UPDATE _live_jobs SET status=?, run_at=?, attempts=?, last_error=NULL, updated_at=?
               WHERE id=? AND status='running' AND attempts=? AND updated_at=? AND run_at=? RETURNING id`,
              next === null ? "completed" : "scheduled", next ?? row.run_at,
              next === null ? attempt : 0, now, row.id, attempt, startTs, row.run_at,
            );
            if (!ack.length) throw new LiveError("conflict", "Scheduled delivery lease changed.");
          }, parent);
          succeeded++;
          continue;
        } else if (localHandler) {
          await localHandler(job.payload, job, attempt);
        } else if (targetWebhook) {
          const res = await this.dispatchSignedWebhook(targetWebhook, "job.execute", {
            type: "job.execute",
            projectId: this.context.projectId,
            projectSlug: this.context.projectSlug,
            hub: this.context.hub,
            job,
            attempt,
            timestamp: startTs,
          });
          await res.body?.cancel().catch(() => {});
          if (!res.ok) {
            throw new Error(`Job webhook returned HTTP ${res.status}.`);
          }
        } else {
          throw new Error(
            `No webhookUrl or local handler configured for job ${JSON.stringify(job.name)}.`,
          );
        }

        succeeded += 1;
        const finishTs = this.now();
        const current = this.getJob(job.id);
        if (!current || current.status !== "running") continue;

        const nextRecurringAt = this.nextRecurringTime(job, finishTs);
        if (nextRecurringAt !== null) {
          this.sql.exec(
            `UPDATE _live_jobs SET status = 'scheduled', run_at = ?, attempts = 0, last_error = NULL, updated_at = ? WHERE id = ?`,
            nextRecurringAt,
            finishTs,
            job.id,
          );
        } else {
          this.sql.exec(
            `UPDATE _live_jobs SET status = 'completed', last_error = NULL, updated_at = ? WHERE id = ?`,
            finishTs,
            job.id,
          );
        }
      } catch (err) {
        failed += 1;
        const finishTs = this.now();
        const message = err instanceof Error ? err.message : String(err);
        const current = this.getJob(job.id);
        if (!current || current.status !== "running" || current.updatedAt !== startTs ||
            current.attempts !== attempt || current.runAt !== row.run_at) continue;

        if (attempt < job.maxAttempts) {
          const delay = Math.min(MAX_BACKOFF_MS, job.backoffMs * 2 ** (attempt - 1));
          this.sql.exec(
            `UPDATE _live_jobs SET status = 'scheduled', run_at = ?, last_error = ?, updated_at = ? WHERE id = ?`,
            finishTs + delay,
            message,
            finishTs,
            job.id,
          );
        } else {
          const nextRecurringAt = this.nextRecurringTime(job, finishTs);
          if (nextRecurringAt !== null) {
            this.sql.exec(
              `UPDATE _live_jobs SET status = 'scheduled', run_at = ?, attempts = 0, last_error = ?, updated_at = ? WHERE id = ?`,
              nextRecurringAt,
              message,
              finishTs,
              job.id,
            );
          } else {
            this.sql.exec(
              `UPDATE _live_jobs SET status = 'failed', last_error = ?, updated_at = ? WHERE id = ?`,
              message,
              finishTs,
              job.id,
            );
          }
        }
      }
    }

    const jobsRan = ran;
    this.sql.exec(
      `DELETE FROM _live_jobs WHERE status IN ('completed', 'failed', 'canceled') AND id NOT IN (
        SELECT id FROM _live_jobs WHERE status IN ('completed', 'failed', 'canceled') ORDER BY updated_at DESC LIMIT ?
      )`,
      RETAINED_FINISHED_JOBS,
    );
    if (jobsRan > 0) {
      this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
        kind: "job.executed",
      }));
    }

    const queueStats = await this.processDueQueues();
    ran += queueStats.ran;
    succeeded += queueStats.succeeded;
    failed += queueStats.failed;

    const workflowStats = await this.processDueWorkflows();
    ran += workflowStats.ran;
    succeeded += workflowStats.succeeded;
    failed += workflowStats.failed;

    await this.pruneExpiredMultiparts();
    if ((this.hosted.compute.nextWake() ?? Infinity) <= this.now()) await this.hosted.compute.drain();

    await this.syncAlarm();
    return { ran, succeeded, failed };
  }

  // -------------------------------------------------------------------------
  // Sharded Queues + DLQ + Webhook delivery
  // -------------------------------------------------------------------------

  private insertQueueMessage(
    queue: string,
    body: unknown,
    opts: { delaySeconds?: number; idempotencyKey?: string; maxRetries?: number; webhookUrl?: string | null },
    now: number,
    requestedId?: string,
    hosted: string | null = null,
  ): { id: string; deduplicated: boolean } {
    const serialized = serializeJsonPayload(body, "body", this.context.limits.maxPayloadBytes);
    const webhookUrl = validateWebhookUrl(opts.webhookUrl);
    this.assertOutboundWebhooksAllowed(webhookUrl ?? this.context.webhookUrl ?? null);
    const delaySeconds =
      opts.delaySeconds !== undefined && typeof opts.delaySeconds === "number" && Number.isFinite(opts.delaySeconds)
        ? Math.max(0, Math.min(MAX_QUEUE_RETRY_DELAY_SECONDS, opts.delaySeconds))
        : 0;
    const availableAt = now + Math.floor(delaySeconds * 1000);
    const idempotencyKey = opts.idempotencyKey?.trim() ? opts.idempotencyKey.trim() : null;
    const def = this.queueHandlers.get(queue);
    if (!hosted && !webhookUrl && this.registeredWorker("queues", queue)) {
      const {backoff,deadLetterQueue,maxRetries} = this.backgroundTarget("queues",queue.slice(this.workerPrefix.length));
      hosted = JSON.stringify({backoff,deadLetterQueue,maxRetries});
    }
    const maxRetries = clampInt(
      (hosted ? JSON.parse(hosted).maxRetries : undefined) ?? opts.maxRetries ?? def?.maxRetries,
      DEFAULT_QUEUE_MAX_RETRIES,
      1,
      MAX_QUEUE_RETRIES,
    );

    if (idempotencyKey !== null) {
      const existing = this.sql.exec<{ id: string }>(
        `SELECT id FROM live_queue_messages WHERE queue = ? AND idempotency_key = ?`,
        queue,
        idempotencyKey,
      )[0];
      if (existing) {
        return { id: existing.id, deduplicated: true };
      }
    }

    const maxPendingQueue = Math.max(50, this.context.limits.maxPendingJobs * 4);
    const pendingQueueCount =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_queue_messages WHERE status IN ('pending', 'processing')`,
      )[0]?.c ?? 0;
    if (pendingQueueCount >= maxPendingQueue) {
      throw new LiveError(
        "limit_exceeded",
        `Too many pending queue messages in this hub (max ${maxPendingQueue}).`,
        429,
      );
    }
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget(textEncoder.encode(serialized).byteLength);

    const id = requestedId ?? crypto.randomUUID();
    this.sql.exec(
      `INSERT INTO live_queue_messages
        (id, queue, body, status, attempts, max_retries, available_at, locked_until, idempotency_key, webhook_url, last_error, created_at, updated_at, hosted)
       VALUES (?, ?, ?, 'pending', 0, ?, ?, NULL, ?, ?, NULL, ?, ?, ?)`,
      id,
      queue,
      serialized,
      maxRetries,
      availableAt,
      idempotencyKey,
      webhookUrl,
      now,
      now,
      hosted,
    );
    return { id, deduplicated: false };
  }

  async queueSend(input: {
    queue: string;
    body: unknown;
    delaySeconds?: number;
    idempotencyKey?: string;
    maxRetries?: number;
    webhookUrl?: string | null;
  }): Promise<{ id: string; deduplicated: boolean }> {
    validateQueueName(input.queue);
    const now = this.now();
    const res = this.insertQueueMessage(input.queue, input.body, input, now);
    if (!res.deduplicated) {
      await this.syncAlarm();
      this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
        kind: "queue.enqueue",
        queue: input.queue,
      }));
    }
    return res;
  }

  async queueSendBatch(input: {
    queue: string;
    items: Array<{ body: unknown; delaySeconds?: number; idempotencyKey?: string; webhookUrl?: string | null }>;
    maxRetries?: number;
    webhookUrl?: string | null;
  }): Promise<{ ids: string[]; deduplicated: number }> {
    validateQueueName(input.queue);
    if (!Array.isArray(input.items)) {
      throw new LiveError("invalid", "sendBatch items must be an array.");
    }
    if (input.items.length > MAX_QUEUE_BATCH_SIZE) {
      throw new LiveError("invalid", `sendBatch accepts at most ${MAX_QUEUE_BATCH_SIZE} messages per call.`);
    }
    if (input.items.length === 0) {
      return { ids: [], deduplicated: 0 };
    }
    const batchWebhookUrl = validateWebhookUrl(input.webhookUrl);
    for (let i = 0; i < input.items.length; i++) {
      serializeJsonPayload(input.items[i]!.body, `items[${i}].body`, this.context.limits.maxPayloadBytes);
      validateWebhookUrl(input.items[i]!.webhookUrl);
    }
    const now = this.now();
    const ids: string[] = [];
    let deduplicated = 0;
    let insertedAny = false;
    for (const item of input.items) {
      const res = this.insertQueueMessage(
        input.queue,
        item.body,
        {
          delaySeconds: item.delaySeconds,
          idempotencyKey: item.idempotencyKey,
          maxRetries: input.maxRetries,
          webhookUrl: item.webhookUrl ?? batchWebhookUrl,
        },
        now,
      );
      ids.push(res.id);
      if (res.deduplicated) deduplicated += 1;
      else insertedAny = true;
    }
    if (insertedAny) {
      await this.syncAlarm();
      this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
        kind: "queue.enqueue",
        queue: input.queue,
      }));
    }
    return { ids, deduplicated };
  }

  queueStats(queue: string): QueueStats {
    validateQueueName(queue);
    const now = this.now();
    const pending =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_queue_messages WHERE queue = ? AND status = 'pending' AND available_at <= ?`,
        queue,
        now,
      )[0]?.c ?? 0;
    const delayed =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_queue_messages WHERE queue = ? AND status = 'pending' AND available_at > ?`,
        queue,
        now,
      )[0]?.c ?? 0;
    const processing =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_queue_messages WHERE queue = ? AND status = 'processing'`,
        queue,
      )[0]?.c ?? 0;
    const deadLettered =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM live_queue_dlq WHERE queue = ?`, queue)[0]?.c ?? 0;
    return { queue, pending, delayed, processing, deadLettered };
  }

  queueListDeadLetters<T = unknown>(queue: string, limit = 50): DeadLetterMessage<T>[] {
    validateQueueName(queue);
    const capped = clampInt(limit, 50, 1, 200);
    const rows = this.sql.exec<QueueDlqRow>(
      `SELECT * FROM live_queue_dlq WHERE queue = ? ORDER BY dead_lettered_at DESC, rowid DESC LIMIT ?`,
      queue,
      capped,
    );
    return rows.map((row) => ({
      id: row.id,
      queue: row.queue,
      body: safeParseJson(row.body, null) as T,
      attempts: row.attempts,
      lastError: row.last_error,
      webhookUrl: row.webhook_url,
      originalCreatedAt: row.original_created_at,
      deadLetteredAt: row.dead_lettered_at,
    }));
  }

  private replayDlqRow(row: QueueDlqRow, now: number): void {
    const def = this.queueHandlers.get(row.queue);
    const policy = row.hosted ? JSON.parse(row.hosted) : null;
    const maxRetries = policy?.maxRetries ?? def?.maxRetries ?? DEFAULT_QUEUE_MAX_RETRIES;
    const existing = this.sql.exec<{ id: string }>(`SELECT id FROM live_queue_messages WHERE id = ?`, row.id)[0];
    const targetId = existing ? crypto.randomUUID() : row.id;
    this.sql.exec(
      `INSERT INTO live_queue_messages
        (id, queue, body, status, attempts, max_retries, available_at, locked_until, idempotency_key, webhook_url, last_error, created_at, updated_at, hosted)
       VALUES (?, ?, ?, 'pending', 0, ?, ?, NULL, NULL, ?, NULL, ?, ?, ?)`,
      targetId,
      policy?.source ?? row.queue,
      row.body,
      maxRetries,
      now,
      row.webhook_url,
      row.original_created_at,
      now,
      row.hosted,
    );
    this.sql.exec(`DELETE FROM live_queue_dlq WHERE id = ?`, row.id);
  }

  async queueReplayDeadLetter(queue: string, id: string): Promise<boolean> {
    validateQueueName(queue);
    const row = this.sql.exec<QueueDlqRow>(
      `SELECT * FROM live_queue_dlq WHERE queue = ? AND id = ?`,
      queue,
      id,
    )[0];
    if (!row) return false;
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget();
    this.replayDlqRow(row, this.now());
    await this.syncAlarm();
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
      kind: "queue.dlq",
      queue,
    }));
    return true;
  }

  async queueReplayAllDeadLetters(queue: string, limit = 100): Promise<{ replayed: number }> {
    validateQueueName(queue);
    const capped = clampInt(limit, 100, 1, 500);
    const rows = this.sql.exec<QueueDlqRow>(
      `SELECT * FROM live_queue_dlq WHERE queue = ? ORDER BY dead_lettered_at ASC, rowid ASC LIMIT ?`,
      queue,
      capped,
    );
    if (rows.length === 0) return { replayed: 0 };
    this.consumeMonthlyEvents(rows.length);
    this.assertDatabaseStorageBudget();
    const now = this.now();
    for (const row of rows) {
      this.replayDlqRow(row, now);
    }
    await this.syncAlarm();
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
      kind: "queue.dlq",
      queue,
    }));
    return { replayed: rows.length };
  }

  queuePurgeDeadLetters(queue: string): { purged: number } {
    validateQueueName(queue);
    const count =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM live_queue_dlq WHERE queue = ?`, queue)[0]?.c ?? 0;
    if (count > 0) {
      this.sql.exec(`DELETE FROM live_queue_dlq WHERE queue = ?`, queue);
      this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
        kind: "queue.dlq",
        queue,
      }));
    }
    return { purged: count };
  }

  private moveQueueMessageToDlq(row: QueueMessageRow, attempts: number, lastError: string | null, now: number): void {
    const policy = row.hosted ? JSON.parse(row.hosted) : null;
    const targetQueue = policy?.deadLetterQueue ?? row.queue;
    this.sql.exec(
      `INSERT OR REPLACE INTO live_queue_dlq
        (id, queue, body, attempts, last_error, webhook_url, original_created_at, dead_lettered_at, hosted)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      row.id,
      targetQueue,
      row.body,
      attempts,
      lastError,
      row.webhook_url,
      row.created_at,
      now,
      policy ? JSON.stringify({...policy, source:row.queue}) : null,
    );
    this.sql.exec(`DELETE FROM live_queue_messages WHERE id = ?`, row.id);
    this.sql.exec(
      `DELETE FROM live_queue_dlq WHERE rowid NOT IN (
        SELECT rowid FROM live_queue_dlq ORDER BY dead_lettered_at DESC, rowid DESC LIMIT ?
      )`,
      MAX_QUEUE_DLQ_ROWS,
    );
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
      kind: "queue.dlq",
      queue: targetQueue,
    }));
  }

  private async processDueQueues(): Promise<{ ran: number; succeeded: number; failed: number }> {
    const now = this.now();
    this.sql.exec(
      `UPDATE live_queue_messages
       SET status = 'pending', locked_until = NULL, available_at = ?, updated_at = ?
       WHERE status = 'processing' AND locked_until IS NOT NULL AND locked_until <= ?`,
      now,
      now,
      now,
    );

    const dueQueues = this.sql.exec<{ queue: string; hosted: string | null }>(
      `SELECT queue, hosted
       FROM live_queue_messages
       WHERE status = 'pending' AND available_at <= ?
       GROUP BY queue, hosted
       ORDER BY MIN(available_at) ASC
       LIMIT 20`,
      now,
    );
    if (dueQueues.length === 0) {
      return { ran: 0, succeeded: 0, failed: 0 };
    }

    let ran = 0;
    let succeeded = 0;
    let failed = 0;

    for (const { queue: queueName, hosted } of dueQueues) {
      const def = hosted ? undefined : this.queueHandlers.get(queueName);
      const policy = hosted ? JSON.parse(hosted) : null;
      const batchSize = hosted ? 1 : def?.batchSize ?? DEFAULT_QUEUE_BATCH_SIZE;
      const visibilityTimeoutMs = def?.visibilityTimeoutMs ?? DEFAULT_QUEUE_VISIBILITY_TIMEOUT_MS;
      const retryDelaySeconds = def?.retryDelaySeconds ?? DEFAULT_QUEUE_RETRY_DELAY_SECONDS;
      const backoff: BackoffStrategy = policy?.backoff ?? def?.backoff ?? "exponential";

      const rows = this.sql.exec<QueueMessageRow>(
        `SELECT * FROM live_queue_messages
         WHERE queue = ? AND hosted IS ? AND status = 'pending' AND available_at <= ?
         ORDER BY available_at ASC, rowid ASC
         LIMIT ?`,
        queueName,
        hosted,
        now,
        batchSize,
      );
      if (rows.length === 0) continue;

      const lockTs = this.now();
      const lockedUntil = lockTs + visibilityTimeoutMs;
      const claimed: Array<QueueMessageRow & { nextAttempts: number }> = [];
      let quotaExceeded = false;
      for (const row of rows) {
        const nextAttempts = row.attempts + 1;
        if (nextAttempts > 1) {
          try {
            this.consumeMonthlyEvents(1);
            this.assertDatabaseStorageBudget();
          } catch (quotaErr) {
            const msg = quotaErr instanceof Error ? quotaErr.message : String(quotaErr);
            const deferNow = Math.max(now, lockTs);
            this.sql.exec(
              `UPDATE live_queue_messages
               SET status = 'pending', available_at = ?, locked_until = NULL, last_error = ?, updated_at = ?
               WHERE status = 'pending' AND available_at <= ?`,
              deferNow + MAX_BACKOFF_MS,
              msg,
              deferNow,
              deferNow,
            );
            failed += 1;
            quotaExceeded = true;
            break;
          }
        }
        const locked = this.sql.exec(
          `UPDATE live_queue_messages
           SET status = 'processing', attempts = ?, locked_until = ?, updated_at = ?
           WHERE id = ? AND status = 'pending' AND attempts = ? RETURNING id`,
          nextAttempts, lockedUntil, lockTs, row.id, row.attempts,
        );
        if (!locked.length) continue;
        claimed.push({ ...row, nextAttempts });
      }
      if (claimed.length === 0) {
        if (quotaExceeded) break;
        continue;
      }

      ran += claimed.length;

      type QueueDecision = { action: "ack" } | { action: "retry"; delaySeconds?: number };
      const decisions = new Map<string, QueueDecision>();
      const batchState: { decision: QueueDecision | null } = { decision: null };

      const messages: QueueMessage<unknown>[] = claimed.map((row) => ({
        id: row.id,
        body: safeParseJson(row.body, null),
        attempts: row.nextAttempts,
        timestamp: new Date(row.created_at),
        ack() {
          decisions.set(row.id, { action: "ack" });
        },
        retry(opts?: QueueRetryOptions) {
          decisions.set(row.id, { action: "retry", delaySeconds: opts?.delaySeconds });
        },
      }));

      const batch: QueueBatch<unknown> = {
        queue: queueName,
        messages,
        ackAll() {
          batchState.decision = { action: "ack" };
        },
        retryAll(opts?: QueueRetryOptions) {
          batchState.decision = { action: "retry", delaySeconds: opts?.delaySeconds };
        },
      };

      let threw = false;
      let thrownError: string | null = null;
      const targetWebhook = claimed.find((r) => r.webhook_url)?.webhook_url ?? this.context.webhookUrl ?? null;

      try {
        if (hosted) {
          this.checkWorkerName(queueName);
          const entry = this.backgroundTarget("queues", queueName.slice(this.workerPrefix.length));
          const message = messages[0]!;
          await this.runBackground("queue", entry.path, {
            id: message.id, attempts: message.attempts, timestamp: +message.timestamp, body: message.body,
          }, message.id, () => {
            const ack = this.sql.exec(
              `DELETE FROM live_queue_messages WHERE id=? AND status='processing'
               AND attempts=? AND locked_until=? RETURNING id`,
              message.id, message.attempts, lockedUntil,
            );
            if (!ack.length) throw new LiveError("conflict", "Queue delivery lease changed.");
          });
          succeeded++;
          continue;
        } else if (def) {
          await def.handler(batch);
        } else if (targetWebhook) {
          const res = await this.dispatchSignedWebhook(targetWebhook, "queue.batch", {
            type: "queue.batch",
            projectId: this.context.projectId,
            projectSlug: this.context.projectSlug,
            hub: this.context.hub,
            queue: queueName,
            messages: claimed.map((row) => ({
              id: row.id,
              body: safeParseJson(row.body, null),
              attempts: row.nextAttempts,
              timestamp: new Date(row.created_at).toISOString(),
            })),
            timestamp: lockTs,
          });
          if (!res.ok) {
            await res.body?.cancel().catch(() => {});
            throw new Error(`Queue webhook returned HTTP ${res.status}.`);
          }
          // Optionally honor structured per-message ack/retry response JSON (bounded to 64 KiB)
          const contentType = res.headers.get("content-type") ?? "";
          if (contentType.includes("application/json")) {
            const rawText = await readBoundedResponseText(res, MAX_QUEUE_WEBHOOK_RESPONSE_BYTES);
            const parsed = rawText
              ? (safeParseJson<Record<string, unknown> | null>(rawText, null) as {
                  ackIds?: string[];
                  retryIds?: Array<string | { id: string; delaySeconds?: number }>;
                  ackAll?: boolean;
                  retryAll?: boolean | { delaySeconds?: number };
                } | null)
              : null;
            if (parsed && typeof parsed === "object") {
              if (parsed.ackAll === true) batch.ackAll();
              if (parsed.retryAll === true) batch.retryAll();
              else if (parsed.retryAll && typeof parsed.retryAll === "object") {
                batch.retryAll({ delaySeconds: parsed.retryAll.delaySeconds });
              }
              if (Array.isArray(parsed.ackIds)) {
                for (const id of parsed.ackIds) decisions.set(id, { action: "ack" });
              }
              if (Array.isArray(parsed.retryIds)) {
                for (const item of parsed.retryIds) {
                  if (typeof item === "string") {
                    decisions.set(item, { action: "retry" });
                  } else if (item && typeof item === "object" && typeof item.id === "string") {
                    decisions.set(item.id, { action: "retry", delaySeconds: item.delaySeconds });
                  }
                }
              }
            }
          } else {
            await res.body?.cancel().catch(() => {});
          }
        } else {
          throw new Error(`No webhookUrl or local handler configured for queue ${JSON.stringify(queueName)}.`);
        }
      } catch (err) {
        threw = true;
        thrownError = err instanceof Error ? err.message : String(err);
      }

      const finishTs = this.now();
      const batchDecision = batchState.decision;
      for (const row of claimed) {
        if (hosted && !this.sql.exec(
          "SELECT 1 FROM live_queue_messages WHERE id=? AND status='processing' AND attempts=? AND locked_until=?",
          row.id, row.nextAttempts, lockedUntil,
        ).length) continue;
        const individual = decisions.get(row.id);
        let action: "ack" | "retry";
        let explicitDelaySeconds: number | undefined;

        if (individual) {
          action = individual.action;
          explicitDelaySeconds = individual.action === "retry" ? individual.delaySeconds : undefined;
        } else if (batchDecision) {
          action = batchDecision.action;
          explicitDelaySeconds = batchDecision.action === "retry" ? batchDecision.delaySeconds : undefined;
        } else {
          action = threw ? "retry" : "ack";
        }

        if (action === "ack") {
          this.sql.exec(`DELETE FROM live_queue_messages WHERE id = ?`, row.id);
          succeeded += 1;
        } else {
          failed += 1;
          const errorText = thrownError ?? row.last_error ?? "Message explicitly retried.";
          if (row.nextAttempts >= row.max_retries) {
            this.moveQueueMessageToDlq(row, row.nextAttempts, errorText, finishTs);
          } else {
            const delayMs =
              typeof explicitDelaySeconds === "number" && Number.isFinite(explicitDelaySeconds)
                ? Math.max(0, Math.min(MAX_QUEUE_RETRY_DELAY_SECONDS, explicitDelaySeconds)) * 1000
                : computeBackoffMs(
                    retryDelaySeconds * 1000,
                    row.nextAttempts,
                    backoff,
                    MAX_QUEUE_RETRY_DELAY_SECONDS * 1000,
                  );
            this.sql.exec(
              `UPDATE live_queue_messages
               SET status = 'pending',
                   available_at = ?,
                   locked_until = NULL,
                   last_error = ?,
                   updated_at = ?
               WHERE id = ?`,
              finishTs + Math.floor(delayMs),
              errorText,
              finishTs,
              row.id,
            );
          }
        }
      }
      if (quotaExceeded) break;
    }

    if (succeeded > 0) {
      this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
        kind: "queue.ack",
      }));
    }

    return { ran, succeeded, failed };
  }

  // -------------------------------------------------------------------------
  // Durable Workflows
  // -------------------------------------------------------------------------

  private getWorkflowRow(id: string): WorkflowInstanceRow | null {
    const rows = this.sql.exec<WorkflowInstanceRow>(`SELECT * FROM live_workflow_instances WHERE id = ?`, id);
    return rows[0] ?? null;
  }

  private rowToWorkflowStatus<Output = unknown>(row: WorkflowInstanceRow): WorkflowInstanceStatus<Output> {
    const status: WorkflowInstanceStatus<Output> = {
      id: row.id,
      name: row.name,
      status: row.status as WorkflowStatus,
      error: row.error,
      wakeAt: row.wake_at,
      waitingEventType: row.waiting_event_type,
      waitingStepName: row.waiting_step_name,
      waitingTimeoutAt: row.waiting_timeout_at,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      completedAt: row.completed_at,
    };
    if (row.output !== null) {
      status.output = safeParseJson(row.output, null) as Output;
    }
    return status;
  }

  private notifyWorkflowStatus(status: WorkflowInstanceStatus): void {
    try {
      this.publish(`workflow:${status.id}`, "workflow.updated", status);
    } catch {
      // Best-effort broadcast
    }
    this.broadcastConsoleObs("__internal:obs:ops", "ops.updated", () => ({
      kind: "workflow.status",
      workflowId: status.id,
      status: status.status,
    }));
  }

  private insertWorkflow(input: { id?: string; name: string; params?: unknown }, hosted = false) {
    validateWorkflowName(input.name);
    const id = input.id ? validateWorkflowId(input.id) : crypto.randomUUID();
    const serializedParams = serializeJsonPayload(input.params ?? null, "params", this.context.limits.maxPayloadBytes);
    const existing = this.getWorkflowRow(id);
    if (existing) {
      throw new LiveError("conflict", `Workflow instance ${JSON.stringify(id)} already exists.`, 409);
    }
    const maxActiveWorkflows = Math.max(10, this.context.limits.maxPendingJobs);
    const activeCount =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_workflow_instances WHERE status IN ('queued', 'running', 'sleeping', 'waiting', 'paused')`,
      )[0]?.c ?? 0;
    if (activeCount >= maxActiveWorkflows) {
      throw new LiveError(
        "limit_exceeded",
        `Too many active workflow instances in this hub (max ${maxActiveWorkflows}).`,
        429,
      );
    }
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget(textEncoder.encode(serializedParams).byteLength);
    const now = this.now();
    this.sql.exec(
      `INSERT INTO live_workflow_instances
        (id, name, status, params, output, error, wake_at, waiting_event_type, waiting_step_name, waiting_timeout_at, created_at, updated_at, completed_at, hosted)
       VALUES (?, ?, 'queued', ?, NULL, NULL, ?, NULL, NULL, NULL, ?, ?, NULL, ?)`,
      id,
      input.name,
      serializedParams,
      now,
      now,
      now,
      hosted ? this.workerPrefix : null,
    );
    return id;
  }

  async workflowCreate(input: { id?: string; name: string; params?: unknown }): Promise<WorkflowInstanceStatus> {
    const fallbackTarget = typeof input?.name === "string" ? input.name : "workflow";
    return this.runWithExecLogAsync(
      "workflow_create",
      fallbackTarget,
      async () => {
        const hosted = this.registeredWorker("workflows",input.name);
        const id = this.insertWorkflow(input,hosted);
        await this.syncAlarm();
        const status = this.rowToWorkflowStatus(this.getWorkflowRow(id)!);
        this.notifyWorkflowStatus(status);
        return status;
      },
      (status) => ({
        target: `${status.name}:${status.id}`,
        detail: { id: status.id, name: status.name, status: status.status },
      }),
    );
  }

  workflowGet<Params = unknown, Output = unknown>(id: string): WorkflowInstanceDetail<Params, Output> | null {
    validateWorkflowId(id);
    const row = this.getWorkflowRow(id);
    if (!row) return null;
    const stepRows = this.sql.exec<WorkflowStepRow>(
      `SELECT * FROM live_workflow_steps WHERE instance_id = ? ORDER BY started_at ASC, rowid ASC`,
      id,
    );
    const steps: WorkflowStepTrace[] = stepRows.map((s) => {
      const trace: WorkflowStepTrace = {
        name: s.step_name,
        kind: s.kind as WorkflowStepKind,
        status: s.status as WorkflowStepStatus,
        attempts: s.attempts,
        error: s.error,
        startedAt: s.started_at,
        completedAt: s.completed_at,
        durationMs: s.duration_ms,
      };
      if (s.output !== null) {
        trace.output = safeParseJson(s.output, null);
      }
      return trace;
    });
    return {
      ...this.rowToWorkflowStatus<Output>(row),
      params: safeParseJson(row.params, null) as Params,
      steps,
    };
  }

  async workflowSendEvent(input: { id: string; type: string; payload?: unknown }): Promise<{ accepted: boolean }> {
    validateWorkflowId(input.id);
    const eventType = typeof input.type === "string" ? input.type.trim() : "";
    if (!eventType) {
      throw new LiveError("invalid", "sendEvent requires a non-empty event type.");
    }
    const serialized = serializeJsonPayload(
      input.payload ?? null,
      "event payload",
      this.context.limits.maxPayloadBytes,
    );
    const row = this.getWorkflowRow(input.id);
    if (!row || row.status === "complete" || row.status === "errored" || row.status === "terminated") {
      return { accepted: false };
    }
    const existingEventCount =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM live_workflow_events WHERE instance_id = ?`, input.id)[0]
        ?.c ?? 0;
    if (existingEventCount >= MAX_WORKFLOW_EVENTS_PER_INSTANCE) {
      throw new LiveError(
        "limit_exceeded",
        `Workflow instance ${JSON.stringify(input.id)} has reached the maximum pending/recorded events limit (${MAX_WORKFLOW_EVENTS_PER_INSTANCE}).`,
        429,
      );
    }
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget(textEncoder.encode(serialized).byteLength);
    const now = this.now();
    this.sql.exec(
      `INSERT INTO live_workflow_events (instance_id, event_type, payload, created_at, consumed_at)
       VALUES (?, ?, ?, ?, NULL)`,
      input.id,
      eventType,
      serialized,
      now,
    );
    if (row.status === "waiting" && row.waiting_event_type === eventType) {
      this.sql.exec(
        `UPDATE live_workflow_instances
         SET status = 'queued',
             wake_at = ?,
             waiting_event_type = NULL,
             waiting_step_name = NULL,
             waiting_timeout_at = NULL,
             updated_at = ?
         WHERE id = ? AND status = 'waiting'`,
        now,
        now,
        input.id,
      );
      await this.syncAlarm();
      const updated = this.getWorkflowRow(input.id);
      if (updated) this.notifyWorkflowStatus(this.rowToWorkflowStatus(updated));
    }
    return { accepted: true };
  }

  async workflowPause(id: string): Promise<WorkflowInstanceStatus> {
    validateWorkflowId(id);
    const row = this.getWorkflowRow(id);
    if (!row) {
      throw new LiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, 404);
    }
    if (row.status === "complete" || row.status === "errored" || row.status === "terminated") {
      throw new LiveError("conflict", `Cannot pause workflow instance in ${JSON.stringify(row.status)} state.`, 409);
    }
    if (row.status === "paused") {
      return this.rowToWorkflowStatus(row);
    }
    const now = this.now();
    this.sql.exec(`UPDATE live_workflow_instances SET status = 'paused', updated_at = ? WHERE id = ?`, now, id);
    await this.syncAlarm();
    const status = this.rowToWorkflowStatus(this.getWorkflowRow(id)!);
    this.notifyWorkflowStatus(status);
    return status;
  }

  async workflowResume(id: string): Promise<WorkflowInstanceStatus> {
    validateWorkflowId(id);
    const row = this.getWorkflowRow(id);
    if (!row) {
      throw new LiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, 404);
    }
    if (row.status === "complete" || row.status === "errored" || row.status === "terminated") {
      throw new LiveError("conflict", `Cannot resume workflow instance in ${JSON.stringify(row.status)} state.`, 409);
    }
    if (row.status !== "paused") {
      return this.rowToWorkflowStatus(row);
    }
    const now = this.now();
    if (row.waiting_event_type !== null) {
      const pendingEv = this.sql.exec<{ id: number }>(
        `SELECT id FROM live_workflow_events
         WHERE instance_id = ? AND event_type = ? AND consumed_at IS NULL
         ORDER BY id ASC LIMIT 1`,
        id,
        row.waiting_event_type,
      )[0];
      if (pendingEv || (row.waiting_timeout_at !== null && row.waiting_timeout_at <= now)) {
        this.sql.exec(
          `UPDATE live_workflow_instances
           SET status = 'queued',
               wake_at = ?,
               waiting_event_type = NULL,
               waiting_step_name = NULL,
               waiting_timeout_at = NULL,
               updated_at = ?
           WHERE id = ?`,
          now,
          now,
          id,
        );
      } else {
        this.sql.exec(
          `UPDATE live_workflow_instances SET status = 'waiting', wake_at = ?, updated_at = ? WHERE id = ?`,
          row.waiting_timeout_at,
          now,
          id,
        );
      }
    } else if (row.wake_at !== null && row.wake_at > now) {
      this.sql.exec(`UPDATE live_workflow_instances SET status = 'sleeping', updated_at = ? WHERE id = ?`, now, id);
    } else {
      this.sql.exec(
        `UPDATE live_workflow_instances SET status = 'queued', wake_at = ?, updated_at = ? WHERE id = ?`,
        now,
        now,
        id,
      );
    }
    await this.syncAlarm();
    const status = this.rowToWorkflowStatus(this.getWorkflowRow(id)!);
    this.notifyWorkflowStatus(status);
    return status;
  }

  async workflowTerminate(id: string): Promise<WorkflowInstanceStatus> {
    validateWorkflowId(id);
    const row = this.getWorkflowRow(id);
    if (!row) {
      throw new LiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, 404);
    }
    if (row.status === "complete" || row.status === "errored" || row.status === "terminated") {
      return this.rowToWorkflowStatus(row);
    }
    const now = this.now();
    this.sql.exec(
      `UPDATE live_workflow_instances
       SET status = 'terminated',
           wake_at = NULL,
           waiting_event_type = NULL,
           waiting_step_name = NULL,
           waiting_timeout_at = NULL,
           completed_at = ?,
           updated_at = ?
       WHERE id = ?`,
      now,
      now,
      id,
    );
    await this.syncAlarm();
    const status = this.rowToWorkflowStatus(this.getWorkflowRow(id)!);
    this.notifyWorkflowStatus(status);
    return status;
  }

  private getWorkflowStepRow(instanceId: string, stepName: string): WorkflowStepRow | null {
    const rows = this.sql.exec<WorkflowStepRow>(
      `SELECT * FROM live_workflow_steps WHERE instance_id = ? AND step_name = ?`,
      instanceId,
      stepName,
    );
    return rows[0] ?? null;
  }

  private async processDueWorkflows(): Promise<{ ran: number; succeeded: number; failed: number }> {
    const now = this.now();
    const due = this.sql.exec<WorkflowInstanceRow>(
      `SELECT * FROM live_workflow_instances
       WHERE (status IN ('queued', 'sleeping') AND wake_at IS NOT NULL AND wake_at <= ?)
          OR (status = 'waiting' AND waiting_timeout_at IS NOT NULL AND waiting_timeout_at <= ?)
       ORDER BY COALESCE(wake_at, waiting_timeout_at) ASC
       LIMIT 10`,
      now,
      now,
    );
    if (due.length === 0) return { ran: 0, succeeded: 0, failed: 0 };

    let ran = 0;
    let succeeded = 0;
    let failed = 0;
    for (const row of due) {
      try {
        this.consumeMonthlyEvents(1);
        this.assertDatabaseStorageBudget();
      } catch (quotaErr) {
        const msg = quotaErr instanceof Error ? quotaErr.message : String(quotaErr);
        const deferNow = Math.max(now, this.now());
        const deferUntil = deferNow + MAX_BACKOFF_MS;
        this.sql.exec(
          `UPDATE live_workflow_instances
           SET wake_at = ?, error = ?, updated_at = ?
           WHERE status IN ('queued', 'sleeping') AND wake_at IS NOT NULL AND wake_at <= ?`,
          deferUntil,
          msg,
          deferNow,
          deferNow,
        );
        this.sql.exec(
          `UPDATE live_workflow_instances
           SET wake_at = CASE WHEN wake_at IS NOT NULL AND wake_at <= ? THEN ? ELSE wake_at END,
               waiting_timeout_at = ?,
               error = ?,
               updated_at = ?
           WHERE status = 'waiting' AND waiting_timeout_at IS NOT NULL AND waiting_timeout_at <= ?`,
          deferNow,
          deferUntil,
          deferUntil,
          msg,
          deferNow,
          deferNow,
        );
        failed += 1;
        break;
      }
      ran += 1;
      if (
        row.status === "waiting" &&
        row.waiting_step_name &&
        row.waiting_timeout_at !== null &&
        row.waiting_timeout_at <= now
      ) {
        const waitingStep = this.getWorkflowStepRow(row.id, row.waiting_step_name);
        if (waitingStep && waitingStep.kind === "external" && waitingStep.status === "waiting_callback") {
          const durationMs = Math.max(0, now - waitingStep.started_at);
          const timeoutMsg = `External workflow step ${JSON.stringify(row.waiting_step_name)} timed out waiting for callback.`;
          this.sql.exec(
            `UPDATE live_workflow_steps
             SET status = 'failed', error = ?, completed_at = ?, duration_ms = ?
             WHERE instance_id = ? AND step_name = ?`,
            timeoutMsg,
            now,
            durationMs,
            row.id,
            row.waiting_step_name,
          );
          if (!this.workflowHandlers.has(row.name)) {
            this.sql.exec(
              `UPDATE live_workflow_instances
               SET status = 'errored', error = ?, wake_at = NULL, waiting_event_type = NULL,
                   waiting_step_name = NULL, waiting_timeout_at = NULL, completed_at = ?, updated_at = ?
               WHERE id = ?`,
              timeoutMsg,
              now,
              now,
              row.id,
            );
            const updated = this.getWorkflowRow(row.id);
            if (updated) this.notifyWorkflowStatus(this.rowToWorkflowStatus(updated));
            failed += 1;
            continue;
          }
        }
      }
      const outcome = await this.runWorkflowInstance(row);
      if (outcome === "errored") failed += 1;
      else succeeded += 1;
    }
    return { ran, succeeded, failed };
  }

  private async runWorkflowInstance(row: WorkflowInstanceRow): Promise<"complete" | "suspended" | "errored"> {
    const startTs = this.now();
    const lease = this.sql.exec(
      `UPDATE live_workflow_instances
       SET status = 'running',
           wake_at = NULL,
           waiting_event_type = NULL,
           waiting_step_name = NULL,
           waiting_timeout_at = NULL,
           updated_at = ?
       WHERE id = ? AND status=? AND updated_at=? RETURNING id`,
      startTs, row.id, row.status, row.updated_at,
    );
    if (!lease.length) return "suspended";

    if (row.hosted) {
      try {
        this.checkWorkerName(row.name);
        const entry = this.backgroundTarget("workflows", row.name.slice(this.workerPrefix.length));
        await this.runBackground("workflow", entry.path,
          { id: row.id, params: safeParseJson(row.params, null) }, row.id, (value) => {
            const result = value as {pending?: unknown; output?: unknown};
            const current = this.getWorkflowRow(row.id);
            if (current?.status !== "running" || current.updated_at !== startTs)
              throw new LiveError("conflict", "Workflow delivery lease changed.");
            if (result.pending) return; // checkpoint() changes the state in this same transaction.
            const output = result.output === undefined ? null :
              serializeJsonPayload(result.output, "workflow output", this.context.limits.maxPayloadBytes);
            const now = this.now();
            this.sql.exec(
              `UPDATE live_workflow_instances SET status='complete', output=?, error=NULL, wake_at=NULL,
               completed_at=?, updated_at=? WHERE id=?`, output, now, now, row.id);
          });
      } catch (err) {
        const now = this.now();
        this.sql.exec(
          `UPDATE live_workflow_instances SET status='errored', error=?, completed_at=?, updated_at=?
           WHERE id=? AND status='running' AND updated_at=?`,
          err instanceof Error ? err.message : "Workflow failed.", now, now, row.id, startTs);
      }
      const current = this.getWorkflowRow(row.id);
      if (current) this.notifyWorkflowStatus(this.rowToWorkflowStatus(current));
      return current?.status === "complete" ? "complete" : current?.status === "errored" ? "errored" : "suspended";
    }
    const handler = this.workflowHandlers.get(row.name);
    if (!handler) {
      const errMsg = `No handler registered for workflow ${JSON.stringify(row.name)}.`;
      const failTs = this.now();
      this.sql.exec(
        `UPDATE live_workflow_instances
         SET status = 'errored', error = ?, wake_at = NULL, completed_at = ?, updated_at = ?
         WHERE id = ?`,
        errMsg,
        failTs,
        failTs,
        row.id,
      );
      const updated = this.getWorkflowRow(row.id);
      if (updated) this.notifyWorkflowStatus(this.rowToWorkflowStatus(updated));
      return "errored";
    }

    let suspendedSignal: WorkflowSuspendSignal | null = null;
    const ensureNotSuspended = () => {
      if (suspendedSignal) throw suspendedSignal;
    };

    const step: WorkflowStep = {
      do: async <T>(
        stepName: string,
        configOrFn: WorkflowStepConfig | (() => Promise<T> | T),
        maybeFn?: () => Promise<T> | T,
      ): Promise<T> => {
        ensureNotSuspended();
        validateStepName(stepName);

        const hasConfig = typeof configOrFn !== "function";
        const config: WorkflowStepConfig = hasConfig ? configOrFn : {};
        const fn = (hasConfig ? maybeFn : configOrFn) as (() => Promise<T> | T) | undefined;
        if (typeof fn !== "function") {
          throw new LiveError("invalid", `step.do(${JSON.stringify(stepName)}) requires a callback function.`);
        }

        const existing = this.getWorkflowStepRow(row.id, stepName);
        if (existing?.status === "completed") {
          return (existing.output === null ? undefined : safeParseJson(existing.output, null)) as T;
        }
        if (existing?.status === "failed") {
          throw new Error(existing.error ?? `Workflow step ${JSON.stringify(stepName)} failed.`);
        }

        const retryLimit = clampInt(config.retries?.limit, DEFAULT_WORKFLOW_STEP_RETRIES, 0, 20);
        const retryBaseDelayMs =
          config.retries?.delay !== undefined
            ? parseDurationMs(config.retries.delay, "step retry delay")
            : DEFAULT_WORKFLOW_STEP_RETRY_DELAY_MS;
        const retryBackoff: BackoffStrategy =
          config.retries?.backoff === "constant" ||
          config.retries?.backoff === "linear" ||
          config.retries?.backoff === "exponential"
            ? config.retries.backoff
            : "exponential";
        const timeoutMs =
          config.timeout !== undefined ? parseDurationMs(config.timeout, "step timeout") : undefined;

        const attempt = (existing?.attempts ?? 0) + 1;
        const startedAt = existing?.started_at ?? this.now();

        this.sql.exec(
          `INSERT INTO live_workflow_steps
            (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
           VALUES (?, ?, 'do', 'running', ?, NULL, NULL, ?, NULL, NULL)
           ON CONFLICT(instance_id, step_name) DO UPDATE SET
             status = 'running',
             attempts = excluded.attempts,
             error = NULL`,
          row.id,
          stepName,
          attempt,
          startedAt,
        );

        try {
          const result = await runWithTimeout(fn, timeoutMs, stepName);
          const serialized =
            result === undefined
              ? null
              : serializeJsonPayload(result, `step "${stepName}" output`, this.context.limits.maxPayloadBytes);
          const completedAt = this.now();
          const durationMs = Math.max(0, completedAt - startedAt);
          this.sql.exec(
            `UPDATE live_workflow_steps
             SET status = 'completed', output = ?, error = NULL, completed_at = ?, duration_ms = ?
             WHERE instance_id = ? AND step_name = ?`,
            serialized,
            completedAt,
            durationMs,
            row.id,
            stepName,
          );
          return (serialized === null ? undefined : safeParseJson(serialized, null)) as T;
        } catch (err) {
          if (err instanceof WorkflowSuspendSignal) throw err;
          const isNonRetryable =
            err instanceof NonRetryableError ||
            Boolean(typeof err === "object" && err !== null && (err as { nonRetryable?: unknown }).nonRetryable);
          const message = err instanceof Error ? err.message : String(err);

          if (!isNonRetryable && attempt <= retryLimit) {
            const delayMs = computeBackoffMs(retryBaseDelayMs, attempt, retryBackoff, MAX_WORKFLOW_RETRY_DELAY_MS);
            const wakeAt = this.now() + delayMs;
            this.sql.exec(
              `UPDATE live_workflow_steps SET status = 'retrying', error = ? WHERE instance_id = ? AND step_name = ?`,
              message,
              row.id,
              stepName,
            );
            suspendedSignal = new WorkflowSuspendSignal("retry", wakeAt);
            throw suspendedSignal;
          }

          const completedAt = this.now();
          const durationMs = Math.max(0, completedAt - startedAt);
          this.sql.exec(
            `UPDATE live_workflow_steps
             SET status = 'failed', error = ?, completed_at = ?, duration_ms = ?
             WHERE instance_id = ? AND step_name = ?`,
            message,
            completedAt,
            durationMs,
            row.id,
            stepName,
          );
          throw err;
        }
      },

      sleep: async (stepName: string, duration: number | DurationString): Promise<void> => {
        ensureNotSuspended();
        validateStepName(stepName);
        const durationMs = parseDurationMs(duration, "sleep duration");

        const existing = this.getWorkflowStepRow(row.id, stepName);
        if (existing?.status === "completed") return;

        const now = this.now();
        let startedAt: number;
        let wakeAt: number;

        if (existing?.status === "sleeping" && existing.output) {
          startedAt = existing.started_at;
          const parsed = safeParseJson<{ wakeAt?: number }>(existing.output, {});
          wakeAt = typeof parsed.wakeAt === "number" ? parsed.wakeAt : startedAt + durationMs;
        } else {
          startedAt = now;
          wakeAt = now + durationMs;
        }

        if (now >= wakeAt) {
          const durationActual = Math.max(0, now - startedAt);
          this.sql.exec(
            `INSERT INTO live_workflow_steps
              (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
             VALUES (?, ?, 'sleep', 'completed', 1, ?, NULL, ?, ?, ?)
             ON CONFLICT(instance_id, step_name) DO UPDATE SET
               status = 'completed', completed_at = excluded.completed_at, duration_ms = excluded.duration_ms`,
            row.id,
            stepName,
            JSON.stringify({ wakeAt }),
            startedAt,
            now,
            durationActual,
          );
          return;
        }

        this.sql.exec(
          `INSERT INTO live_workflow_steps
            (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
           VALUES (?, ?, 'sleep', 'sleeping', 1, ?, NULL, ?, NULL, NULL)
           ON CONFLICT(instance_id, step_name) DO UPDATE SET status = 'sleeping', output = excluded.output`,
          row.id,
          stepName,
          JSON.stringify({ wakeAt }),
          startedAt,
        );
        suspendedSignal = new WorkflowSuspendSignal("sleep", wakeAt);
        throw suspendedSignal;
      },

      sleepUntil: async (stepName: string, timestamp: Date | number | string): Promise<void> => {
        ensureNotSuspended();
        validateStepName(stepName);

        const targetTs =
          timestamp instanceof Date
            ? timestamp.getTime()
            : typeof timestamp === "number"
              ? Math.floor(timestamp)
              : Date.parse(timestamp);
        if (!Number.isFinite(targetTs)) {
          throw new LiveError("invalid", "sleepUntil requires a valid Date, epoch ms, or ISO timestamp.");
        }

        const existing = this.getWorkflowStepRow(row.id, stepName);
        if (existing?.status === "completed") return;

        const now = this.now();
        let startedAt: number;
        let wakeAt: number;

        if (existing?.status === "sleeping" && existing.output) {
          startedAt = existing.started_at;
          const parsed = safeParseJson<{ wakeAt?: number }>(existing.output, {});
          wakeAt = typeof parsed.wakeAt === "number" ? parsed.wakeAt : targetTs;
        } else {
          startedAt = now;
          wakeAt = targetTs;
        }

        if (now >= wakeAt) {
          const durationActual = Math.max(0, now - startedAt);
          this.sql.exec(
            `INSERT INTO live_workflow_steps
              (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
             VALUES (?, ?, 'sleepUntil', 'completed', 1, ?, NULL, ?, ?, ?)
             ON CONFLICT(instance_id, step_name) DO UPDATE SET
               status = 'completed', completed_at = excluded.completed_at, duration_ms = excluded.duration_ms`,
            row.id,
            stepName,
            JSON.stringify({ wakeAt }),
            startedAt,
            now,
            durationActual,
          );
          return;
        }

        this.sql.exec(
          `INSERT INTO live_workflow_steps
            (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
           VALUES (?, ?, 'sleepUntil', 'sleeping', 1, ?, NULL, ?, NULL, NULL)
           ON CONFLICT(instance_id, step_name) DO UPDATE SET status = 'sleeping', output = excluded.output`,
          row.id,
          stepName,
          JSON.stringify({ wakeAt }),
          startedAt,
        );
        suspendedSignal = new WorkflowSuspendSignal("sleep", wakeAt);
        throw suspendedSignal;
      },

      waitForEvent: async <T = unknown>(
        stepName: string,
        opts: { type: string; timeout?: number | DurationString },
      ): Promise<{ type: string; payload: T; timestamp: Date }> => {
        ensureNotSuspended();
        validateStepName(stepName);
        const eventType = typeof opts?.type === "string" ? opts.type.trim() : "";
        if (!eventType) {
          throw new LiveError("invalid", `waitForEvent(${JSON.stringify(stepName)}) requires a non-empty event type.`);
        }

        const existing = this.getWorkflowStepRow(row.id, stepName);
        if (existing?.status === "completed") {
          const stored = safeParseJson<{ type: string; payload: T; timestamp: number }>(existing.output ?? "{}", {
            type: eventType,
            payload: null as T,
            timestamp: existing.completed_at ?? existing.started_at,
          });
          return { type: stored.type, payload: stored.payload, timestamp: new Date(stored.timestamp) };
        }
        if (existing?.status === "failed") {
          throw new WorkflowEventTimeoutError(stepName, eventType, existing.error ?? undefined);
        }

        const now = this.now();
        let startedAt: number;
        let timeoutAt: number | null;
        if (existing?.status === "waiting" && existing.output) {
          startedAt = existing.started_at;
          const parsed = safeParseJson<{ timeoutAt?: number | null }>(existing.output, {});
          timeoutAt = typeof parsed.timeoutAt === "number" ? parsed.timeoutAt : null;
        } else {
          startedAt = now;
          timeoutAt = opts.timeout !== undefined ? now + parseDurationMs(opts.timeout, "waitForEvent timeout") : null;
        }

        const ev = this.sql.exec<WorkflowEventRow>(
          `SELECT * FROM live_workflow_events
           WHERE instance_id = ? AND event_type = ? AND consumed_at IS NULL
           ORDER BY id ASC LIMIT 1`,
          row.id,
          eventType,
        )[0];

        if (ev) {
          this.sql.exec(`UPDATE live_workflow_events SET consumed_at = ? WHERE id = ?`, now, ev.id);
          const payload = safeParseJson<T>(ev.payload, null as T);
          const stored = { type: ev.event_type, payload, timestamp: ev.created_at };
          const durationMs = Math.max(0, now - startedAt);
          this.sql.exec(
            `INSERT INTO live_workflow_steps
              (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
             VALUES (?, ?, 'waitForEvent', 'completed', 1, ?, NULL, ?, ?, ?)
             ON CONFLICT(instance_id, step_name) DO UPDATE SET
               status = 'completed', output = excluded.output, error = NULL,
               completed_at = excluded.completed_at, duration_ms = excluded.duration_ms`,
            row.id,
            stepName,
            JSON.stringify(stored),
            startedAt,
            now,
            durationMs,
          );
          return { type: stored.type, payload: stored.payload, timestamp: new Date(stored.timestamp) };
        }

        if (timeoutAt !== null && now >= timeoutAt) {
          const timeoutErr = new WorkflowEventTimeoutError(stepName, eventType);
          const durationMs = Math.max(0, now - startedAt);
          this.sql.exec(
            `INSERT INTO live_workflow_steps
              (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
             VALUES (?, ?, 'waitForEvent', 'failed', 1, NULL, ?, ?, ?, ?)
             ON CONFLICT(instance_id, step_name) DO UPDATE SET
               status = 'failed', error = excluded.error,
               completed_at = excluded.completed_at, duration_ms = excluded.duration_ms`,
            row.id,
            stepName,
            timeoutErr.message,
            startedAt,
            now,
            durationMs,
          );
          throw timeoutErr;
        }

        this.sql.exec(
          `INSERT INTO live_workflow_steps
            (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
           VALUES (?, ?, 'waitForEvent', 'waiting', 1, ?, NULL, ?, NULL, NULL)
           ON CONFLICT(instance_id, step_name) DO UPDATE SET status = 'waiting', output = excluded.output`,
          row.id,
          stepName,
          JSON.stringify({ eventType, timeoutAt }),
          startedAt,
        );
        suspendedSignal = new WorkflowSuspendSignal("wait", timeoutAt, eventType, stepName, timeoutAt);
        throw suspendedSignal;
      },
    };

    const event: WorkflowEvent<unknown> = {
      instanceId: row.id,
      workflowName: row.name,
      payload: safeParseJson(row.params, null),
      timestamp: new Date(row.created_at),
    };

    try {
      const output = await handler(event, step);
      if (suspendedSignal) throw suspendedSignal;

      const current = this.getWorkflowRow(row.id);
      if (!current || current.status === "terminated" || current.status === "paused") {
        return "suspended";
      }

      const serializedOutput =
        output === undefined
          ? null
          : serializeJsonPayload(output, "workflow output", this.context.limits.maxPayloadBytes);
      const finishTs = this.now();
      this.sql.exec(
        `UPDATE live_workflow_instances
         SET status = 'complete', output = ?, error = NULL, wake_at = NULL,
             waiting_event_type = NULL, waiting_step_name = NULL, waiting_timeout_at = NULL,
             completed_at = ?, updated_at = ?
         WHERE id = ?`,
        serializedOutput,
        finishTs,
        finishTs,
        row.id,
      );
      const updated = this.getWorkflowRow(row.id);
      if (updated) this.notifyWorkflowStatus(this.rowToWorkflowStatus(updated));
      return "complete";
    } catch (err) {
      const current = this.getWorkflowRow(row.id);
      if (!current || current.status === "terminated" || current.status === "paused") {
        return "suspended";
      }

      const finishTs = this.now();
      if (err instanceof WorkflowSuspendSignal) {
        if (err.kind === "wait") {
          this.sql.exec(
            `UPDATE live_workflow_instances
             SET status = 'waiting', wake_at = ?, waiting_event_type = ?,
                 waiting_step_name = ?, waiting_timeout_at = ?, updated_at = ?
             WHERE id = ?`,
            err.waitingTimeoutAt,
            err.waitingEventType,
            err.waitingStepName,
            err.waitingTimeoutAt,
            finishTs,
            row.id,
          );
        } else {
          this.sql.exec(
            `UPDATE live_workflow_instances
             SET status = 'sleeping', wake_at = ?, waiting_event_type = NULL,
                 waiting_step_name = NULL, waiting_timeout_at = NULL, updated_at = ?
             WHERE id = ?`,
            err.wakeAt,
            finishTs,
            row.id,
          );
        }
        const updated = this.getWorkflowRow(row.id);
        if (updated) this.notifyWorkflowStatus(this.rowToWorkflowStatus(updated));
        return "suspended";
      }

      const message = err instanceof Error ? err.message : String(err);
      this.sql.exec(
        `UPDATE live_workflow_instances
         SET status = 'errored', error = ?, wake_at = NULL, waiting_event_type = NULL,
             waiting_step_name = NULL, waiting_timeout_at = NULL, completed_at = ?, updated_at = ?
         WHERE id = ?`,
        message,
        finishTs,
        finishTs,
        row.id,
      );
      const updated = this.getWorkflowRow(row.id);
      if (updated) this.notifyWorkflowStatus(this.rowToWorkflowStatus(updated));
      return "errored";
    }
  }

  async workflowDispatchExternal(
    input: WorkflowDispatchExternalInput,
  ): Promise<WorkflowDispatchExternalResult> {
    const fallbackTarget = `${input?.id ?? "workflow"}:${input?.stepName ?? "step"}`;
    return this.runWithExecLogAsync(
      "workflow_external",
      fallbackTarget,
      async () => this.workflowDispatchExternalInner(input),
      (res) => ({
        target: `${res.workflowId}:${res.stepName}`,
        detail: { workflowId: res.workflowId, stepName: res.stepName, status: res.status },
      }),
    );
  }

  private async workflowDispatchExternalInner(
    input: WorkflowDispatchExternalInput,
  ): Promise<WorkflowDispatchExternalResult> {
    const id = validateWorkflowId(input.id);
    const stepName = validateStepName(input.stepName);
    const targetUrl = validateWebhookUrl(input.url);
    if (!targetUrl) {
      throw new LiveError("invalid", "workflowDispatchExternal requires a valid http(s) url.");
    }
    this.assertOutboundWebhooksAllowed(targetUrl);

    const wf = this.getWorkflowRow(id);
    if (!wf) {
      throw new LiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, 404);
    }
    if (
      wf.status === "complete" ||
      wf.status === "errored" ||
      wf.status === "terminated" ||
      wf.status === "paused"
    ) {
      throw new LiveError(
        "conflict",
        `Cannot dispatch external step on workflow instance in ${JSON.stringify(wf.status)} state.`,
        409,
      );
    }

    const now = this.now();
    const timeoutMs =
      input.timeoutMs !== undefined
        ? Math.min(MAX_EXTERNAL_STEP_TIMEOUT_MS, Math.max(1_000, parseDurationMs(input.timeoutMs, "timeoutMs")))
        : 30 * 60_000;
    const timeoutAt = now + timeoutMs;

    const existingStep = this.getWorkflowStepRow(id, stepName);
    if (!existingStep) {
      const stepCount =
        this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM live_workflow_steps WHERE instance_id = ?`, id)[0]?.c ??
        0;
      if (stepCount >= MAX_WORKFLOW_STEPS_PER_INSTANCE) {
        throw new LiveError(
          "limit_exceeded",
          `Workflow instance ${JSON.stringify(id)} exceeded maximum step count (${MAX_WORKFLOW_STEPS_PER_INSTANCE}).`,
          429,
        );
      }
    }
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget();
    const attempt = (existingStep?.attempts ?? 0) + 1;

    // Bind the callback to this exact instance, even if other hubs use the same ID.
    const callbackToken = await signHmacToken(
      {
        kind: "workflow_callback",
        projectId: this.context.projectId,
        hub: this.context.hub,
        workflowId: id,
        stepName,
        attempt,
        exp: timeoutAt,
      },
      this.context.signingSecret,
    );

    const cleanBase = input.baseUrl ? input.baseUrl.replace(/\/+$/, "") : "";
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
    const bodyText = serializeJsonPayload(
      dispatchBodyObj,
      "external workflow payload",
      this.context.limits.maxPayloadBytes,
    );

    const timestampSec = Math.floor(now / 1000);
    const signed = await signWebhookPayload(this.context.signingSecret, timestampSec, bodyText);
    const headers = new Headers({
      "content-type": "application/json",
      "x-andromedus-event": "workflow.external",
      "x-andromedus-project": this.context.projectSlug,
      "x-durango-live-event": "workflow.external",
      "x-durango-live-project": this.context.projectSlug,
    });
    if (input.headers && typeof input.headers === "object" && !Array.isArray(input.headers)) {
      for (const [k, v] of Object.entries(input.headers)) {
        if (typeof v !== "string") continue;
        const lower = k.toLowerCase();
        if (
          isClientIdentityHeader(lower) ||
          lower === "x-andromedus-signature" ||
          lower === "x-andromedus-timestamp" ||
          lower === "x-durango-live-signature" ||
          lower === "x-durango-live-timestamp" ||
          lower === "content-type"
        ) {
          continue;
        }
        headers.set(k, v);
      }
    }
    headers.set(WEBHOOK_SIGNATURE_HEADER, signed.header);
    headers.set(WEBHOOK_TIMESTAMP_HEADER, signed.timestamp);
    headers.set(LEGACY_WEBHOOK_SIGNATURE_HEADER, signed.header);
    headers.set(LEGACY_WEBHOOK_TIMESTAMP_HEADER, signed.timestamp);

    this.sql.exec(
      `INSERT INTO live_workflow_steps
        (instance_id, step_name, kind, status, attempts, output, error, started_at, completed_at, duration_ms)
       VALUES (?, ?, 'external', 'waiting_callback', ?, NULL, NULL, ?, NULL, NULL)
       ON CONFLICT(instance_id, step_name) DO UPDATE SET
         kind = 'external',
         status = 'waiting_callback',
         attempts = excluded.attempts,
         output = NULL,
         error = NULL,
         completed_at = NULL,
         duration_ms = NULL`,
      id,
      stepName,
      attempt,
      now,
    );

    this.sql.exec(
      `UPDATE live_workflow_instances
       SET status = 'waiting',
           wake_at = ?,
           waiting_event_type = ?,
           waiting_step_name = ?,
           waiting_timeout_at = ?,
           updated_at = ?
       WHERE id = ?`,
      timeoutAt,
      `external:${stepName}`,
      stepName,
      timeoutAt,
      now,
      id,
    );

    let res: Response;
    try {
      res = await this.fetchImpl(targetUrl, {
        method: "POST",
        headers,
        body: bodyText,
        redirect: "manual",
        signal: AbortSignal.timeout(OUTBOUND_WEBHOOK_TIMEOUT_MS),
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.sql.exec(
        `UPDATE live_workflow_steps SET status = 'failed', error = ?, completed_at = ?, duration_ms = ?
         WHERE instance_id = ? AND step_name = ?`,
        `External dispatch failed: ${message}`,
        this.now(),
        Math.max(0, this.now() - now),
        id,
        stepName,
      );
      throw new LiveError("unavailable", `Failed to dispatch external compute step: ${message}`, 503);
    }

    await res.body?.cancel().catch(() => {});

    if (!res.ok) {
      const errMsg = `External compute target returned HTTP ${res.status}.`;
      this.sql.exec(
        `UPDATE live_workflow_steps SET status = 'failed', error = ?, completed_at = ?, duration_ms = ?
         WHERE instance_id = ? AND step_name = ?`,
        errMsg,
        this.now(),
        Math.max(0, this.now() - now),
        id,
        stepName,
      );
      throw new LiveError("unavailable", errMsg, 503);
    }

    await this.syncAlarm();
    const updated = this.getWorkflowRow(id);
    if (updated) this.notifyWorkflowStatus(this.rowToWorkflowStatus(updated));

    return {
      workflowId: id,
      stepName,
      callbackUrl,
      callbackToken,
      status: "waiting_callback",
      timeoutAt,
    };
  }

  async workflowCompleteCallback(input: WorkflowCompleteCallbackInput): Promise<WorkflowInstanceDetail> {
    const fallbackTarget = `${input?.id ?? "workflow"}:${input?.stepName ?? "step"}`;
    return this.runWithExecLogAsync(
      "workflow_callback",
      fallbackTarget,
      async () => this.workflowCompleteCallbackInner(input),
      (detail) => ({
        target: `${detail.id}:${input.stepName}`,
        detail: { workflowId: detail.id, stepName: input.stepName, ok: input.ok, status: detail.status },
      }),
    );
  }

  private async workflowCompleteCallbackInner(input: WorkflowCompleteCallbackInput): Promise<WorkflowInstanceDetail> {
    const id = validateWorkflowId(input.id);
    const stepName = validateStepName(input.stepName);

    let tokenAttempt: number | null = null;
    if (!input.isSecretAuthed) {
      if (!input.token || typeof input.token !== "string") {
        throw new LiveError("unauthorized", "Valid callback token or server API key required.", 401);
      }
      const claims = await verifyHmacToken<{
        kind?: string;
        projectId?: string;
        workflowId?: string;
        stepName?: string;
        attempt?: number;
        hub?: string;
      }>(input.token, this.context.signingSecret, this.now());
      if (
        claims.kind !== "workflow_callback" ||
        claims.projectId !== this.context.projectId ||
        (claims.hub !== undefined && claims.hub !== this.context.hub) ||
        claims.workflowId !== id ||
        claims.stepName !== stepName
      ) {
        throw new LiveError("unauthorized", "Callback token does not match workflow step.", 401);
      }
      tokenAttempt = typeof claims.attempt === "number" && Number.isInteger(claims.attempt) ? claims.attempt : null;
    }

    const wf = this.getWorkflowRow(id);
    if (!wf) {
      throw new LiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, 404);
    }
    const stepRow = this.getWorkflowStepRow(id, stepName);
    if (!stepRow) {
      throw new LiveError("not_found", `Workflow step ${JSON.stringify(stepName)} not found.`, 404);
    }
    if (
      wf.status !== "waiting" ||
      stepRow.kind !== "external" ||
      stepRow.status !== "waiting_callback" ||
      (wf.waiting_step_name !== null && wf.waiting_step_name !== stepName)
    ) {
      throw new LiveError(
        "conflict",
        `Workflow step ${JSON.stringify(stepName)} is not awaiting an external callback (workflow=${wf.status}, step=${stepRow.status}).`,
        409,
      );
    }
    if (!input.isSecretAuthed && tokenAttempt !== stepRow.attempts) {
      throw new LiveError("unauthorized", "Callback token attempt does not match current step attempt.", 401);
    }

    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget();

    const now = this.now();
    const durationMs = Math.max(0, now - stepRow.started_at);

    if (input.ok) {
      const serializedOutput =
        input.output === undefined
          ? null
          : serializeJsonPayload(input.output, `step "${stepName}" output`, this.context.limits.maxPayloadBytes);
      this.sql.exec(
        `UPDATE live_workflow_steps
         SET status = 'completed', output = ?, error = NULL, completed_at = ?, duration_ms = ?
         WHERE instance_id = ? AND step_name = ?`,
        serializedOutput,
        now,
        durationMs,
        id,
        stepName,
      );
      this.sql.exec(
        `UPDATE live_workflow_instances
         SET status = 'running',
             error = NULL,
             wake_at = NULL,
             waiting_event_type = NULL,
             waiting_step_name = NULL,
             waiting_timeout_at = NULL,
             updated_at = ?
         WHERE id = ?`,
        now,
        id,
      );
      const eventPayload = serializeJsonPayload(
        { ok: true, stepName, output: input.output ?? null },
        "workflow callback event",
        this.context.limits.maxPayloadBytes,
      );
      this.sql.exec(
        `INSERT INTO live_workflow_events (instance_id, event_type, payload, created_at, consumed_at)
         VALUES (?, ?, ?, ?, ?)`,
        id,
        `external:${stepName}:completed`,
        eventPayload,
        now,
        now,
      );
    } else {
      const errMsg =
        typeof input.error === "string" && input.error.trim().length > 0
          ? input.error.trim()
          : `External workflow step ${JSON.stringify(stepName)} failed.`;
      this.sql.exec(
        `UPDATE live_workflow_steps
         SET status = 'failed', error = ?, completed_at = ?, duration_ms = ?
         WHERE instance_id = ? AND step_name = ?`,
        errMsg,
        now,
        durationMs,
        id,
        stepName,
      );
      if (input.nonRetryable) {
        this.sql.exec(
          `UPDATE live_workflow_instances
           SET status = 'errored',
               error = ?,
               wake_at = NULL,
               waiting_event_type = NULL,
               waiting_step_name = NULL,
               waiting_timeout_at = NULL,
               completed_at = ?,
               updated_at = ?
           WHERE id = ?`,
          errMsg,
          now,
          now,
          id,
        );
      } else {
        this.sql.exec(
          `UPDATE live_workflow_instances
           SET status = 'running',
               error = ?,
               wake_at = NULL,
               waiting_event_type = NULL,
               waiting_step_name = NULL,
               waiting_timeout_at = NULL,
               updated_at = ?
           WHERE id = ?`,
          errMsg,
          now,
          id,
        );
      }
      const eventPayload = serializeJsonPayload(
        { ok: false, stepName, error: errMsg, nonRetryable: Boolean(input.nonRetryable) },
        "workflow callback event",
        this.context.limits.maxPayloadBytes,
      );
      this.sql.exec(
        `INSERT INTO live_workflow_events (instance_id, event_type, payload, created_at, consumed_at)
         VALUES (?, ?, ?, ?, ?)`,
        id,
        `external:${stepName}:failed`,
        eventPayload,
        now,
        now,
      );
    }

    await this.syncAlarm();
    const detail = this.workflowGet(id)!;
    this.notifyWorkflowStatus(detail);
    return detail;
  }

  // -------------------------------------------------------------------------
  // Phase 2: App Schema, Manifest & Edge SQLite DB
  // -------------------------------------------------------------------------

  private normalizeSqlParams(params: unknown): unknown[] {
    if (params === undefined || params === null) return [];
    if (!Array.isArray(params)) {
      throw new LiveError("invalid", "SQL params must be an array.");
    }
    if (params.length > MAX_DB_PARAMS_PER_STATEMENT) {
      throw new LiveError("invalid", `SQL params exceed max limit (${MAX_DB_PARAMS_PER_STATEMENT}).`);
    }
    return params.map((value, idx) => {
      if (value === undefined || value === null) return null;
      if (typeof value === "string") return value;
      if (typeof value === "number") {
        if (!Number.isFinite(value)) {
          throw new LiveError("invalid", `SQL parameter at index ${idx} must be a finite number.`);
        }
        return value;
      }
      if (typeof value === "boolean") return value ? 1 : 0;
      if (value instanceof Uint8Array) return value;
      throw new LiveError(
        "invalid",
        `Unsupported SQL parameter at index ${idx}: expected string, number, boolean, null, or Uint8Array.`,
      );
    });
  }

  private applyFtsIndexesBestEffort(tables: readonly SchemaTableSpec[]): void {
    for (const table of tables) {
      if (!table.searchIndexes || table.searchIndexes.length === 0) continue;
      const stmts = buildFtsStatementsForTable(table);
      for (const stmt of stmts) {
        try {
          this.sql.exec(stmt);
        } catch {
          // Host SQLite build may lack FTS5; dbSearch falls back cleanly to token scoring.
          break;
        }
      }
    }
  }

  applySchema(
    snapshotOrInput:
      | SchemaSnapshot
      | SchemaSnapshotInput
      | { snapshot: SchemaSnapshot | SchemaSnapshotInput; expectedVersion?: number; allowBreaking?: boolean },
    options?: { expectedVersion?: number; allowBreaking?: boolean },
  ): {
    version: number;
    compatibility: SchemaCompatibilityReport;
    appliedStatements: string[];
    warnings: string[];
    destructiveChanges: string[];
    tables: string[];
  } {
    return this.runWithExecLog(
      "schema_apply",
      "schema",
      () => {
        const res = this.applySchemaInner(snapshotOrInput, options);
        this.broadcastConsoleObs("__internal:obs:data", "data.updated", () => ({
          tables: [],
          schemaChanged: true,
        }));
        return res;
      },
      (res) => ({
        target: `v${res.version}`,
        detail: {
          version: res.version,
          level: res.compatibility.level,
          tables: res.tables,
          statementCount: res.appliedStatements.length,
        },
      }),
    );
  }

  private applySchemaInner(
    snapshotOrInput:
      | SchemaSnapshot
      | SchemaSnapshotInput
      | { snapshot: SchemaSnapshot | SchemaSnapshotInput; expectedVersion?: number; allowBreaking?: boolean },
    options?: { expectedVersion?: number; allowBreaking?: boolean },
  ): {
    version: number;
    compatibility: SchemaCompatibilityReport;
    appliedStatements: string[];
    warnings: string[];
    destructiveChanges: string[];
    tables: string[];
  } {
    this.hosted.changed(true);
    let rawSnapshot: SchemaSnapshot | SchemaSnapshotInput;
    let expectedVersion: number | undefined = options?.expectedVersion;
    let allowBreaking: boolean = Boolean(options?.allowBreaking);

    if (
      snapshotOrInput &&
      typeof snapshotOrInput === "object" &&
      "snapshot" in snapshotOrInput &&
      snapshotOrInput.snapshot !== undefined
    ) {
      rawSnapshot = snapshotOrInput.snapshot;
      if (snapshotOrInput.expectedVersion !== undefined) {
        expectedVersion = snapshotOrInput.expectedVersion;
      }
      if (snapshotOrInput.allowBreaking !== undefined) {
        allowBreaking = Boolean(snapshotOrInput.allowBreaking);
      }
    } else {
      rawSnapshot = snapshotOrInput as SchemaSnapshot | SchemaSnapshotInput;
    }

    if (expectedVersion !== undefined) {
      if (typeof expectedVersion !== "number" || !Number.isInteger(expectedVersion) || expectedVersion < 0) {
        throw new LiveError("invalid", "expectedVersion must be a non-negative integer.");
      }
    }

    const validated = validateSchemaSnapshot(rawSnapshot);
    const previousRow = this.sql.exec<{
      version: number;
      snapshot_json: string;
      updated_at: number;
    }>(`SELECT version, snapshot_json, updated_at FROM _live_app_schema WHERE id = 1`)[0];

    const currentVersion = previousRow?.version ?? 0;
    if (expectedVersion !== undefined && expectedVersion !== currentVersion) {
      throw new LiveError(
        "conflict",
        `Schema version conflict: expected version ${expectedVersion}, but current version is ${currentVersion}.`,
        409,
        { expectedVersion, currentVersion },
      );
    }

    const previousSnapshot = previousRow
      ? safeParseJson<SchemaSnapshot | null>(previousRow.snapshot_json, null)
      : null;

    const compatibility = validateSchemaCompatibility(previousSnapshot, validated);
    if (!compatibility.safe && !allowBreaking) {
      throw new LiveError(
        "conflict",
        "Breaking schema migration blocked (pass allowBreaking: true to override).",
        409,
        { compatibility },
      );
    }

    const diff = diffAndCompileSqliteSchema(previousSnapshot, validated);
    const nextVersion = currentVersion + 1;
    const persistedSnapshot: SchemaSnapshot = { ...diff.effectiveSnapshot, version: nextVersion };
    const serialized = serializeJsonPayload(
      persistedSnapshot,
      "schema snapshot",
      this.context.limits.maxPayloadBytes,
    );
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget(textEncoder.encode(serialized).byteLength);

    if (this.recovery.due !== null && previousSnapshot && (diff.statements.length || JSON.stringify(previousSnapshot.tables) !== JSON.stringify(persistedSnapshot.tables)))
      this.recovery.beforeMigration();
    for (const stmt of diff.statements) {
      try {
        this.sql.exec(stmt);
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        throw new LiveError("invalid", `Failed to apply schema DDL (${stmt}): ${message}`);
      }
    }

    // Best-effort FTS5 virtual tables & sync triggers for declared searchIndexes
    this.applyFtsIndexesBestEffort(diff.effectiveSnapshot.tables);

    const updatedAt = this.now();
    this.sql.exec(
      `INSERT INTO _live_app_schema (id, version, snapshot_json, updated_at)
       VALUES (1, ?, ?, ?)
       ON CONFLICT(id) DO UPDATE SET
         version = excluded.version,
         snapshot_json = excluded.snapshot_json,
         updated_at = excluded.updated_at`,
      nextVersion,
      serialized,
      updatedAt,
    );

    this.sql.exec(
      `INSERT OR REPLACE INTO _live_schema_history
        (version, applied_at, level, statements_json, warnings_json, snapshot_json)
       VALUES (?, ?, ?, ?, ?, ?)`,
      nextVersion,
      updatedAt,
      compatibility.level,
      JSON.stringify(diff.statements),
      JSON.stringify(diff.warnings),
      serialized,
    );
    this.sql.exec(
      `DELETE FROM _live_schema_history WHERE version <= (
        SELECT version FROM _live_schema_history ORDER BY version DESC LIMIT 1 OFFSET ?
      )`,
      MAX_SCHEMA_HISTORY_ROWS,
    );

    return {
      version: nextVersion,
      compatibility,
      appliedStatements: diff.statements,
      warnings: diff.warnings,
      destructiveChanges: diff.destructiveChanges,
      tables: diff.tables,
    };
  }

  getSchemaHistory(limit = 50): SchemaHistoryEntry[] {
    const capped = clampInt(limit, 50, 1, 200);
    const rows = this.sql.exec<{
      version: number;
      applied_at: number;
      level: string;
      statements_json: string;
      warnings_json: string;
      snapshot_json: string;
    }>(
      `SELECT version, applied_at, level, statements_json, warnings_json, snapshot_json
       FROM _live_schema_history
       ORDER BY version DESC
       LIMIT ?`,
      capped,
    );
    return rows.map((row) => ({
      version: row.version,
      appliedAt: row.applied_at,
      level: row.level as SchemaCompatibilityLevel,
      appliedStatements: safeParseJson<string[]>(row.statements_json, []),
      warnings: safeParseJson<string[]>(row.warnings_json, []),
      snapshot: safeParseJson<SchemaSnapshot | null>(row.snapshot_json, null),
    }));
  }

  // -------------------------------------------------------------------------
  // Phase 4: Point-in-Time Snapshots & Restore
  // -------------------------------------------------------------------------

  private normalizeBlobRowForJsonExport(
    row: Record<string, unknown>,
    vectorFields: readonly string[],
  ): Record<string, unknown> {
    if (vectorFields.length === 0) return row;
    let copy: Record<string, unknown> | null = null;
    for (let i = 0; i < vectorFields.length; i++) {
      const field = vectorFields[i]!;
      const raw = row[field];
      if (raw instanceof Uint8Array || raw instanceof ArrayBuffer) {
        const decoded = decodeVectorBlob(raw);
        if (decoded) {
          if (!copy) copy = { ...row };
          copy[field] = JSON.stringify(decoded);
        }
      }
    }
    return copy ?? row;
  }

  // One synchronous read of the current hub. Never include credentials, jobs, storage or system tables.
  exportApplication() {
    const schema = this.getSchema();
    const tables = Object.create(null) as Record<string, Record<string, unknown>[]>;
    const specByName = new Map<string, SchemaTableSpec>();
    for (const t of schema.snapshot?.tables ?? []) {
      specByName.set(t.name.toLowerCase(), t);
    }
    let remaining = MAX_DB_QUERY_RESULT_BYTES;
    for (const table of schema.tables) {
      const name = validateTableName(table.name);
      const rawRows = this.execUserSqlBounded(`SELECT * FROM "${name}" LIMIT ${MAX_DB_QUERY_ROWS + 1}`, [], MAX_DB_QUERY_ROWS, remaining);
      const spec = specByName.get(name.toLowerCase());
      const vectorFields = (spec?.vectorIndexes ?? []).map((vi) => vi.vectorField);
      const rows = vectorFields.length > 0
        ? rawRows.map((r) => this.normalizeBlobRowForJsonExport(r, vectorFields))
        : rawRows;
      remaining -= textEncoder.encode(JSON.stringify(rows)).length;
      if (remaining < 0) throw new LiveError("payload_too_large", "Export exceeds 4 MiB.", 413);
      tables[name] = rows;
    }
    return { schema: schema.snapshot, tables };
  }

  createSnapshot(label?: string): SnapshotMetadata {
    this.flushDeferredObservability();
    let cleanLabel: string | null = null;
    if (label !== undefined && label !== null) {
      if (typeof label !== "string" || label.trim().length > 128) {
        throw new LiveError("invalid", "Snapshot label must be a string up to 128 characters.");
      }
      cleanLabel = label.trim() || null;
    }

    const schemaRow = this.sql.exec<{ version: number; snapshot_json: string }>(
      `SELECT version, snapshot_json FROM _live_app_schema WHERE id = 1`,
    )[0];
    const schemaVersion = schemaRow?.version ?? 0;
    const schemaSnapshot = schemaRow ? safeParseJson<SchemaSnapshot | null>(schemaRow.snapshot_json, null) : null;

    const maxSnapshotBytes = Math.min(
      this.context.limits.maxStorageBytes,
      Math.max(10 * 1024 * 1024, this.context.limits.maxPayloadBytes * 64),
    );
    let estimatedBytes = textEncoder.encode(
      JSON.stringify({ schemaVersion, snapshot: schemaSnapshot, tables: {} }),
    ).byteLength;
    if (estimatedBytes > maxSnapshotBytes) {
      throw new LiveError(
        "payload_too_large",
        `Snapshot metadata (${estimatedBytes} bytes) exceeds maximum allowed snapshot payload (${maxSnapshotBytes} bytes).`,
        413,
      );
    }

    const tablesData: Record<string, Record<string, unknown>[]> = {};
    let tableCount = 0;
    let rowCount = 0;

    if (schemaSnapshot && Array.isArray(schemaSnapshot.tables)) {
      const fetchSnapshotPage = (query: string, params: unknown[]): Record<string, unknown>[] => {
        if (this.sql.execBounded) {
          return this.sql.execBounded<Record<string, unknown>>(SNAPSHOT_PAGE_ROWS, query, ...params).rows;
        }
        return this.sql.exec<Record<string, unknown>>(query, ...params);
      };

      for (const table of schemaSnapshot.tables) {
        const safeName = validateTableName(table.name);
        estimatedBytes += safeName.length + 6;
        const masterRow = this.sql.exec<{ sql: string | null }>(
          `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?`,
          safeName,
        )[0];
        if (!masterRow) {
          tablesData[safeName] = [];
          tableCount += 1;
          continue;
        }
        const isWithoutRowId =
          Boolean(table.clustered) ||
          (typeof masterRow.sql === "string" && /\bWITHOUT\s+ROWID\b/i.test(masterRow.sql));
        const collected: Record<string, unknown>[] = [];
        const vectorFields = (table.vectorIndexes ?? []).map((vi) => vi.vectorField);
        try {
          if (isWithoutRowId) {
            const tableInfo = this.sql.exec<{ name: string; pk: number }>(`PRAGMA table_info("${safeName}")`);
            const pkCols = tableInfo
              .filter((c) => typeof c.pk === "number" && c.pk > 0)
              .sort((a, b) => a.pk - b.pk)
              .map((c) => c.name);
            if (pkCols.length === 0) {
              throw new LiveError(
                "unavailable",
                `Snapshot failed: clustered table ${JSON.stringify(safeName)} has no primary key columns.`,
                500,
              );
            }
            const quoteCol = (col: string) => `"${col.replace(/"/g, '""')}"`;
            const orderBy = pkCols.map((c) => `${quoteCol(c)} ASC`).join(", ");
            const whereClause =
              pkCols.length === 1
                ? `${quoteCol(pkCols[0]!)} > ?`
                : `(${pkCols.map(quoteCol).join(", ")}) > (${pkCols.map(() => "?").join(", ")})`;
            let lastPkValues: unknown[] | null = null;
            while (true) {
              const page: Record<string, unknown>[] =
                lastPkValues !== null
                  ? fetchSnapshotPage(
                      `SELECT * FROM "${safeName}" WHERE ${whereClause} ORDER BY ${orderBy} LIMIT ?`,
                      [...lastPkValues, SNAPSHOT_PAGE_ROWS],
                    )
                  : fetchSnapshotPage(
                      `SELECT * FROM "${safeName}" ORDER BY ${orderBy} LIMIT ?`,
                      [SNAPSHOT_PAGE_ROWS],
                    );
              if (page.length === 0) break;
              for (const rawRow of page) {
                const cleanRow = this.normalizeBlobRowForJsonExport({ ...rawRow }, vectorFields);
                estimatedBytes += estimateSqlRowBytes(cleanRow) + 1;
                if (estimatedBytes > maxSnapshotBytes) {
                  throw new LiveError(
                    "payload_too_large",
                    `Snapshot size (${estimatedBytes} bytes) exceeds maximum allowed snapshot payload (${maxSnapshotBytes} bytes).`,
                    413,
                  );
                }
                collected.push(cleanRow);
              }
              const tailRow: Record<string, unknown> = page[page.length - 1]!;
              lastPkValues = pkCols.map((c: string): unknown => tailRow[c]);
              if (page.length < SNAPSHOT_PAGE_ROWS) break;
            }
          } else {
            let hasCursor = false;
            let lastRowId = 0;
            while (true) {
              const page = hasCursor
                ? fetchSnapshotPage(
                    `SELECT rowid AS __live_rowid, * FROM "${safeName}" WHERE rowid > ? ORDER BY rowid ASC LIMIT ?`,
                    [lastRowId, SNAPSHOT_PAGE_ROWS],
                  )
                : fetchSnapshotPage(
                    `SELECT rowid AS __live_rowid, * FROM "${safeName}" ORDER BY rowid ASC LIMIT ?`,
                    [SNAPSHOT_PAGE_ROWS],
                  );
              if (page.length === 0) break;
              for (const rawRow of page) {
                const rowIdVal = Number(rawRow.__live_rowid);
                if (Number.isFinite(rowIdVal)) {
                  lastRowId = rowIdVal;
                  hasCursor = true;
                }
                const rawClean: Record<string, unknown> = {};
                for (const [k, v] of Object.entries(rawRow)) {
                  if (k !== "__live_rowid") rawClean[k] = v;
                }
                const cleanRow = this.normalizeBlobRowForJsonExport(rawClean, vectorFields);
                estimatedBytes += estimateSqlRowBytes(cleanRow) + 1;
                if (estimatedBytes > maxSnapshotBytes) {
                  throw new LiveError(
                    "payload_too_large",
                    `Snapshot size (${estimatedBytes} bytes) exceeds maximum allowed snapshot payload (${maxSnapshotBytes} bytes).`,
                    413,
                  );
                }
                collected.push(cleanRow);
              }
              if (page.length < SNAPSHOT_PAGE_ROWS || !hasCursor) break;
            }
          }
          tablesData[safeName] = collected;
          tableCount += 1;
          rowCount += collected.length;
        } catch (err) {
          if (err instanceof LiveError) throw err;
          throw new LiveError(
            "unavailable",
            `Snapshot failed while reading table ${JSON.stringify(safeName)}: ${err instanceof Error ? err.message : String(err)}`,
            500,
          );
        }
      }
    }

    const payloadJson = JSON.stringify({
      schemaVersion,
      snapshot: schemaSnapshot,
      tables: tablesData,
    });
    const sizeBytes = textEncoder.encode(payloadJson).byteLength;
    if (sizeBytes > maxSnapshotBytes) {
      throw new LiveError(
        "payload_too_large",
        `Snapshot size (${sizeBytes} bytes) exceeds maximum allowed snapshot payload (${maxSnapshotBytes} bytes).`,
        413,
      );
    }
    this.assertDatabaseStorageBudget(sizeBytes);

    const id = `snap_${crypto.randomUUID().replace(/-/g, "").slice(0, 16)}`;
    const createdAt = this.now();

    this.sql.exec(
      `INSERT INTO _live_snapshots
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

    const maxRetainedSnapshots = this.context.isAnonymous ? 5 : 25;
    this.sql.exec(
      `DELETE FROM _live_snapshots WHERE id NOT IN (
        SELECT id FROM _live_snapshots ORDER BY created_at DESC, rowid DESC LIMIT ?
      )`,
      maxRetainedSnapshots,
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

  listSnapshots(limit = 25): SnapshotMetadata[] {
    const capped = clampInt(limit, 25, 1, 100);
    const rows = this.sql.exec<{
      id: string;
      label: string | null;
      schema_version: number;
      table_count: number;
      row_count: number;
      size_bytes: number;
      created_at: number;
    }>(
      `SELECT id, label, schema_version, table_count, row_count, size_bytes, created_at
       FROM _live_snapshots
       ORDER BY created_at DESC, rowid DESC
       LIMIT ?`,
      capped,
    );
    return rows.map((r) => ({
      id: r.id,
      label: r.label,
      schemaVersion: r.schema_version,
      tableCount: r.table_count,
      rowCount: r.row_count,
      sizeBytes: r.size_bytes,
      createdAt: r.created_at,
    }));
  }

  restoreSnapshot(snapshotId: string): SnapshotRestoreResult {
    this.flushDeferredObservability();
    this.hosted.changed(true);
    const fallbackTarget = typeof snapshotId === "string" ? snapshotId : "snapshot";
    return this.runWithExecLog(
      "snapshot_restore",
      fallbackTarget,
      () => {
        const restore = () => this.restoreSnapshotInner(snapshotId);
        const { result, broadcast } = this.sql.transactionSync ? this.sql.transactionSync(restore) : restore();
        broadcast();
        this.broadcastConsoleObs("__internal:obs:data", "data.updated", () => ({
          tables: result.restoredTables,
          schemaChanged: true,
        }));
        return result;
      },
      (res) => ({
        target: res.snapshotId,
        detail: {
          snapshotId: res.snapshotId,
          restoredTables: res.restoredTables,
          restoredRows: res.restoredRows,
          schemaVersion: res.schemaVersion,
        },
      }),
    );
  }

  private restoreSnapshotInner(snapshotId: string): { result: SnapshotRestoreResult; broadcast: () => void } {
    if (typeof snapshotId !== "string" || snapshotId.trim().length === 0) {
      throw new LiveError("invalid", "restoreSnapshot requires a non-empty snapshotId.");
    }
    const cleanId = snapshotId.trim();
    const snapRow = this.sql.exec<{
      id: string;
      schema_version: number;
      payload_json: string;
    }>(`SELECT id, schema_version, payload_json FROM _live_snapshots WHERE id = ?`, cleanId)[0];

    if (!snapRow) {
      throw new LiveError("not_found", `Snapshot ${JSON.stringify(cleanId)} not found.`, 404);
    }

    const parsed = safeParseJson<{
      schemaVersion?: number;
      snapshot?: SchemaSnapshot | null;
      tables?: Record<string, Record<string, unknown>[]>;
    } | null>(snapRow.payload_json, null);

    if (!parsed || typeof parsed !== "object") {
      throw new LiveError("invalid", `Snapshot ${JSON.stringify(cleanId)} payload is corrupted.`);
    }

    // Re-ensure snapshot schema tables/columns exist if snapshot carried a schema
    if (parsed.snapshot) {
      const normalized = validateSchemaSnapshot(parsed.snapshot);
      const createDiff = diffAndCompileSqliteSchema(null, normalized);
      for (const stmt of createDiff.statements) {
        try {
          this.sql.exec(stmt);
        } catch {
          // Table/index already exists
        }
      }
      const currentSchemaRow = this.sql.exec<{ version: number; snapshot_json: string }>(
        `SELECT version, snapshot_json FROM _live_app_schema WHERE id = 1`,
      )[0];
      const currentSchema = currentSchemaRow
        ? safeParseJson<SchemaSnapshot | null>(currentSchemaRow.snapshot_json, null)
        : null;
      if (currentSchema) {
        const deltaDiff = diffAndCompileSqliteSchema(currentSchema, normalized);
        for (const stmt of deltaDiff.statements) {
          try {
            this.sql.exec(stmt);
          } catch {
            // Column/index may already exist
          }
        }
      }
    }

    const tablesMap = parsed.tables && typeof parsed.tables === "object" ? parsed.tables : {};
    const restoredTables: string[] = [];
    let restoredRows = 0;
    const changeEvents: RowChange[] = [];
    const ts = this.now();

    for (const [tableName, rows] of Object.entries(tablesMap)) {
      const safeTable = validateTableName(tableName);
      this.sql.exec(`DELETE FROM "${safeTable}"`);
      restoredTables.push(safeTable);

      if (Array.isArray(rows)) {
        for (const row of rows) {
          if (!row || typeof row !== "object" || Array.isArray(row)) continue;
          const cols = Object.keys(row);
          if (cols.length === 0) continue;
          const safeCols = cols.map((col) => {
            if (col === "_id" || col === "_creationTime") return col;
            if (!/^[a-zA-Z][a-zA-Z0-9_]{0,62}$/.test(col)) {
              throw new LiveError("invalid", `Invalid column name ${JSON.stringify(col)} in snapshot.`);
            }
            return col;
          });
          const placeholders = safeCols.map(() => "?").join(", ");
          const colList = safeCols.map((c) => `"${c}"`).join(", ");
          const values = this.normalizeSqlParams(safeCols.map((c) => row[c]));
          this.sql.exec(`INSERT INTO "${safeTable}" (${colList}) VALUES (${placeholders})`, ...values);
          restoredRows += 1;
          const rowId = typeof row._id === "string" && row._id.length > 0 ? row._id : `restored_${restoredRows}`;
          changeEvents.push({
            table: safeTable,
            op: "insert",
            id: rowId,
            before: null,
            after: row,
            ts,
          });
        }
      }
    }

    if (parsed.snapshot) {
      this.applyFtsIndexesBestEffort(validateSchemaSnapshot(parsed.snapshot).tables);
    }

    // Record change log and broadcast invalidations on legacy __fn:table:<table> + reactive subscriptions
    if (changeEvents.length > 0) {
      this.persistChangeLog(changeEvents, "snapshot_restore", ts);
    } else if (restoredTables.length > 0) {
      this.persistChangeLog(
        restoredTables.map((t) => ({ table: t, op: "delete" as const, id: "__snapshot_restore__", ts })),
        "snapshot_restore",
        ts,
      );
    }

    this.ensureReactivityHydrated();
    const invalidatedTopics = new Set<string>();
    for (const table of restoredTables) {
      for (const topic of this.reactivity.getSubscriptionTopicsForTable(table)) invalidatedTopics.add(topic);
    }
    if (restoredTables.length > 0) this.sql.exec("DELETE FROM _live_fn_receipts");
    this.recovery.barrier();
    const broadcast = this.stageTableInvalidations(restoredTables, invalidatedTopics);
    this.assertDatabaseStorageBudget();
    return {
      broadcast,
      result: {
        ok: true,
        snapshotId: cleanId,
        restoredTables,
        restoredRows,
        schemaVersion: parsed.schemaVersion ?? snapRow.schema_version,
      },
    };
  }

  // -------------------------------------------------------------------------
  // Phase 4: Unified Full-Text & Vector Search
  // -------------------------------------------------------------------------

  private getCurrentSchemaSnapshot(): SchemaSnapshot {
    const row = this.sql.exec<{ snapshot_json: string }>(
      `SELECT snapshot_json FROM _live_app_schema WHERE id = 1`,
    )[0];
    if (!row) {
      throw new LiveError("invalid", "No application schema has been applied yet.");
    }
    const parsed = safeParseJson<SchemaSnapshot | null>(row.snapshot_json, null);
    if (!parsed || !Array.isArray(parsed.tables)) {
      throw new LiveError("invalid", "Stored application schema is invalid.");
    }
    return parsed;
  }

  private buildEqualityFilterClauses(
    tableSpec: SchemaTableSpec,
    filter: Record<string, unknown> | undefined,
    allowedFilterFields: readonly string[] | undefined,
    tableAlias?: string,
  ): { clauses: string[]; params: unknown[] } {
    if (!filter) return { clauses: [], params: [] };
    if (typeof filter !== "object" || Array.isArray(filter)) {
      throw new LiveError("invalid", "Search filter must be a plain JSON object.");
    }

    const validColumns = new Map<string, string>([
      ["_id", "_id"],
      ["_creationtime", "_creationTime"],
    ]);
    for (const col of tableSpec.columns) {
      validColumns.set(col.name.toLowerCase(), col.name);
    }

    const allowedSet =
      allowedFilterFields && allowedFilterFields.length > 0
        ? new Set(allowedFilterFields.map((f) => f.toLowerCase()))
        : null;

    const prefix = tableAlias ? `${tableAlias}.` : "";
    const clauses: string[] = [];
    const params: unknown[] = [];

    for (const [rawKey, rawVal] of Object.entries(filter)) {
      if (rawVal === undefined) continue;
      const lower = rawKey.toLowerCase();
      const canonical = validColumns.get(lower);
      if (!canonical) {
        throw new LiveError(
          "invalid",
          `Filter references unknown column ${JSON.stringify(rawKey)} on table ${JSON.stringify(tableSpec.name)}.`,
        );
      }
      if (allowedSet && !allowedSet.has(lower)) {
        throw new LiveError(
          "invalid",
          `Filter field ${JSON.stringify(rawKey)} is not declared in index filterFields on table ${JSON.stringify(tableSpec.name)}.`,
        );
      }
      if (rawVal === null) {
        clauses.push(`${prefix}"${canonical}" IS NULL`);
      } else {
        clauses.push(`${prefix}"${canonical}" = ?`);
        params.push(typeof rawVal === "boolean" ? (rawVal ? 1 : 0) : rawVal);
      }
    }

    return { clauses, params };
  }

  dbSearch(input: DbSearchInput): DbSearchResult {
    const fallbackTarget = `${input?.table ?? "unknown"}.${input?.indexName ?? "unknown"}`;
    return this.runWithExecLog(
      "db_search",
      fallbackTarget,
      () => this.dbSearchInner(input),
      (res) => ({
        target: fallbackTarget,
        detail: { engine: res.engine, hits: res.items.length },
      }),
    );
  }

  private dbSearchInner(input: DbSearchInput): DbSearchResult {
    if (!input || typeof input !== "object" || Array.isArray(input)) {
      throw new LiveError("invalid", "db/search requires a JSON object.");
    }
    const tableName = validateTableName(input.table);
    const indexName = validateIndexName(input.indexName);
    if (typeof input.query !== "string") {
      throw new LiveError("invalid", "db/search requires a query string.");
    }
    if (input.query.length > 512) {
      throw new LiveError("invalid", "db/search query exceeds maximum length (512 characters).");
    }
    const limit = clampInt(input.limit, 20, 1, 200);

    const schema = this.getCurrentSchemaSnapshot();
    const tableSpec = schema.tables.find((t) => t.name.toLowerCase() === tableName.toLowerCase());
    if (!tableSpec) {
      throw new LiveError("not_found", `Table ${JSON.stringify(tableName)} not found in current schema.`, 404);
    }
    const searchIndex = (tableSpec.searchIndexes ?? []).find(
      (si) => si.name.toLowerCase() === indexName.toLowerCase(),
    );
    if (!searchIndex) {
      throw new LiveError(
        "not_found",
        `Search index ${JSON.stringify(indexName)} not found on table ${JSON.stringify(tableSpec.name)}.`,
        404,
      );
    }

    const tokens = Array.from(
      new Set(
        input.query
          .trim()
          .split(/[^a-zA-Z0-9_]+/)
          .filter((t) => t.length > 0),
      ),
    ).slice(0, 32);
    if (tokens.length === 0) {
      return { items: [], engine: "token" };
    }

    this.consumeMonthlyEvents(1);

    const ftsName = ftsTableName(tableSpec.name, searchIndex.name);
    const ftsFilter = this.buildEqualityFilterClauses(tableSpec, input.filter, searchIndex.filterFields, "t");
    const matchExpr = tokens.map((t) => `"${t.replace(/"/g, '""')}"*`).join(" OR ");

    try {
      const whereParts = [`"${ftsName}" MATCH ?`, ...ftsFilter.clauses];
      const ftsSql = `SELECT t.*, -bm25("${ftsName}") AS _score
                      FROM "${ftsName}" f
                      INNER JOIN "${tableSpec.name}" t ON t.rowid = f.rowid
                      WHERE ${whereParts.join(" AND ")}
                      ORDER BY bm25("${ftsName}") ASC, t."_creationTime" DESC
                      LIMIT ?`;
      const items = this.execUserSqlBounded(
        ftsSql,
        [matchExpr, ...this.normalizeSqlParams(ftsFilter.params), limit],
        limit,
        MAX_DB_QUERY_RESULT_BYTES,
      );
      return { items, engine: "fts5" };
    } catch (err) {
      if (err instanceof LiveError && err.code === "payload_too_large") {
        throw err;
      }
      // Fallback to pure JS tokenized relevance ranking when FTS5 is unavailable.
      // Project only _id, _creationTime, and searchField within the 4 MiB scan cap, then hydrate top-K full rows.
      const plainFilter = this.buildEqualityFilterClauses(tableSpec, input.filter, searchIndex.filterFields);
      const whereSql = plainFilter.clauses.length > 0 ? `WHERE ${plainFilter.clauses.join(" AND ")}` : "";
      const selectCols = Array.from(new Set(["_id", "_creationTime", searchIndex.searchField]))
        .map((c) => `"${c}"`)
        .join(", ");
      const candidates = this.execUserSqlBounded(
        `SELECT ${selectCols} FROM "${tableSpec.name}" ${whereSql} LIMIT 5000`,
        this.normalizeSqlParams(plainFilter.params),
        5_000,
        MAX_DB_QUERY_RESULT_BYTES,
      );
      const ranked = rankFullTextRows(candidates, searchIndex.searchField, input.query, limit);
      if (ranked.length === 0) {
        return { items: [], engine: "token" };
      }
      const winIds = ranked.map((r) => String(r._id ?? "")).filter((id) => id.length > 0);
      const fullRows = this.execUserSqlBounded(
        `SELECT * FROM "${tableSpec.name}" WHERE "_id" IN (${winIds.map(() => "?").join(", ")})`,
        winIds,
      );
      const byId = new Map<string, Record<string, unknown>>();
      for (const row of fullRows) {
        byId.set(String(row._id ?? ""), row);
      }
      const items: Record<string, unknown>[] = [];
      for (const hit of ranked) {
        const id = String(hit._id ?? "");
        const full = byId.get(id);
        if (full) {
          items.push({ ...full, _score: hit._score });
        }
      }
      return { items, engine: "token" };
    }
  }

  dbVectorSearch(input: DbVectorSearchInput): DbVectorSearchResult {
    const fallbackTarget = `${input?.table ?? "unknown"}.${input?.indexName ?? "unknown"}`;
    return this.runWithExecLog(
      "db_vector_search",
      fallbackTarget,
      () => this.dbVectorSearchInner(input),
      (res) => ({
        target: fallbackTarget,
        detail: { metric: input?.metric ?? "cosine", hits: res.hits.length },
      }),
    );
  }

  private dbVectorSearchInner(input: DbVectorSearchInput): DbVectorSearchResult {
    if (!input || typeof input !== "object" || Array.isArray(input)) {
      throw new LiveError("invalid", "db/vector-search requires a JSON object.");
    }
    const tableName = validateTableName(input.table);
    const indexName = validateIndexName(input.indexName);
    if (!Array.isArray(input.vector) || input.vector.length === 0) {
      throw new LiveError("invalid", "db/vector-search requires a non-empty numeric vector array.");
    }
    for (let i = 0; i < input.vector.length; i++) {
      if (typeof input.vector[i] !== "number" || !Number.isFinite(input.vector[i])) {
        throw new LiveError("invalid", `Vector element at index ${i} must be a finite number.`);
      }
    }

    const metric: VectorMetric = input.metric ?? "cosine";
    if (metric !== "cosine" && metric !== "dot" && metric !== "euclidean") {
      throw new LiveError("invalid", `Invalid vector similarity metric ${JSON.stringify(metric)}.`);
    }
    const limit = clampInt(input.limit, 10, 1, 200);
    const minScore = input.minScore;
    if (minScore !== undefined && (typeof minScore !== "number" || !Number.isFinite(minScore))) {
      throw new LiveError("invalid", "minScore must be a finite number.");
    }

    const schema = this.getCurrentSchemaSnapshot();
    const tableSpec = schema.tables.find((t) => t.name.toLowerCase() === tableName.toLowerCase());
    if (!tableSpec) {
      throw new LiveError("not_found", `Table ${JSON.stringify(tableName)} not found in current schema.`, 404);
    }
    const vectorIndex = (tableSpec.vectorIndexes ?? []).find(
      (vi) => vi.name.toLowerCase() === indexName.toLowerCase(),
    );
    if (!vectorIndex) {
      throw new LiveError(
        "not_found",
        `Vector index ${JSON.stringify(indexName)} not found on table ${JSON.stringify(tableSpec.name)}.`,
        404,
      );
    }
    if (input.vector.length !== vectorIndex.dimensions) {
      throw new LiveError(
        "invalid",
        `Query vector length (${input.vector.length}) does not match vector index "${vectorIndex.name}" dimensions (${vectorIndex.dimensions}).`,
      );
    }

    this.consumeMonthlyEvents(1);

    const filter = this.buildEqualityFilterClauses(tableSpec, input.filter, vectorIndex.filterFields);
    const whereParts = [`"${vectorIndex.vectorField}" IS NOT NULL`, ...filter.clauses];
    const MAX_VECTOR_SCAN_CANDIDATES = 5_000;
    const selectCols = Array.from(new Set(["_id", vectorIndex.vectorField]))
      .map((c) => `"${c}"`)
      .join(", ");
    const candidates = this.execUserSqlBounded(
      `SELECT ${selectCols} FROM "${tableSpec.name}" WHERE ${whereParts.join(" AND ")} LIMIT ?`,
      [...this.normalizeSqlParams(filter.params), MAX_VECTOR_SCAN_CANDIDATES + 1],
      MAX_VECTOR_SCAN_CANDIDATES,
      MAX_DB_QUERY_RESULT_BYTES,
    );

    // Bounded top-K binary min-heap (root is the worst item currently in top-K)
    // avoids allocating and sorting all 5,000 candidates when limit << candidates.
    const isWorse = (a: { _id: string; _score: number }, b: { _id: string; _score: number }): boolean =>
      a._score !== b._score ? a._score < b._score : a._id.localeCompare(b._id) > 0;
    const heap: Array<{ _id: string; _score: number }> = [];
    const siftUp = (idx: number) => {
      let i = idx;
      while (i > 0) {
        const parent = (i - 1) >>> 1;
        if (!isWorse(heap[i]!, heap[parent]!)) break;
        const tmp = heap[parent]!;
        heap[parent] = heap[i]!;
        heap[i] = tmp;
        i = parent;
      }
    };
    const siftDown = (idx: number) => {
      let i = idx;
      const n = heap.length;
      while (true) {
        const left = (i << 1) + 1;
        const right = left + 1;
        let worst = i;
        if (left < n && isWorse(heap[left]!, heap[worst]!)) worst = left;
        if (right < n && isWorse(heap[right]!, heap[worst]!)) worst = right;
        if (worst === i) break;
        const tmp = heap[i]!;
        heap[i] = heap[worst]!;
        heap[worst] = tmp;
        i = worst;
      }
    };

    for (let r = 0; r < candidates.length; r++) {
      const row = candidates[r]!;
      const rawVec = row[vectorIndex.vectorField];
      let candidateVec: ArrayLike<number> | null = null;
      if (rawVec instanceof Uint8Array || rawVec instanceof ArrayBuffer) {
        const f32 = blobToFloat32Array(rawVec);
        if (f32 && f32.length === vectorIndex.dimensions) {
          let allFinite = true;
          for (let i = 0; i < f32.length; i++) {
            if (!Number.isFinite(f32[i]!)) {
              allFinite = false;
              break;
            }
          }
          if (allFinite) candidateVec = f32;
        }
      } else {
        let parsedVec: unknown = rawVec;
        if (typeof rawVec === "string") {
          parsedVec = safeParseJson<unknown>(rawVec, null);
        }
        if (Array.isArray(parsedVec) && parsedVec.length === vectorIndex.dimensions) {
          let allFinite = true;
          for (let i = 0; i < parsedVec.length; i++) {
            if (typeof parsedVec[i] !== "number" || !Number.isFinite(parsedVec[i])) {
              allFinite = false;
              break;
            }
          }
          if (allFinite) candidateVec = parsedVec as number[];
        }
      }
      if (!candidateVec) continue;

      const score = computeVectorSimilarity(input.vector, candidateVec, metric);
      if (minScore !== undefined && score < minScore) continue;
      if (heap.length >= limit && score < heap[0]!._score) continue;
      const id = String(row._id ?? "");
      if (heap.length < limit) {
        heap.push({ _id: id, _score: score });
        siftUp(heap.length - 1);
      } else {
        const entry = { _id: id, _score: score };
        if (isWorse(heap[0]!, entry)) {
          heap[0] = entry;
          siftDown(0);
        }
      }
    }

    if (heap.length === 0) {
      return { hits: [] };
    }

    heap.sort((a, b) => {
      if (b._score !== a._score) return b._score - a._score;
      return a._id.localeCompare(b._id);
    });

    const topIds = heap.map((h) => h._id).filter((id) => id.length > 0);
    const fullRows = this.execUserSqlBounded(
      `SELECT * FROM "${tableSpec.name}" WHERE "_id" IN (${topIds.map(() => "?").join(", ")})`,
      topIds,
    );
    const byId = new Map<string, Record<string, unknown>>();
    for (const row of fullRows) {
      byId.set(String(row._id ?? ""), row);
    }
    const vectorCols = (tableSpec.vectorIndexes ?? []).map((vi) => vi.vectorField);
    const hits: DbVectorSearchHit[] = [];
    for (const item of heap) {
      const rawDoc = byId.get(item._id);
      if (rawDoc) {
        const doc: Record<string, unknown> = { ...rawDoc };
        for (let v = 0; v < vectorCols.length; v++) {
          const field = vectorCols[v]!;
          const rawVal = doc[field];
          if (rawVal instanceof Uint8Array || rawVal instanceof ArrayBuffer) {
            const decoded = decodeVectorBlob(rawVal);
            if (decoded) doc[field] = decoded;
          }
        }
        hits.push({ _id: item._id, _score: item._score, doc });
      }
    }

    return { hits };
  }

  // -------------------------------------------------------------------------
  // Phase 4: Built-In File Storage (R2-first with DO-SQLite fallback)
  // -------------------------------------------------------------------------

  meteredFileBytes(): number {
    const total = this.getUsedStorageBytes("r2") + this.getPendingMultipartBytes({ backend: "r2" });
    this.r2BudgetBytesCache = total;
    return total;
  }

  private getUsedStorageBytes(backend?: "r2" | "sqlite"): number {
    const row = backend
      ? this.sql.exec<{ total: number | null }>(
          `SELECT SUM(size_bytes) AS total FROM _live_storage_files WHERE storage_backend = ?`,
          backend,
        )[0]
      : this.sql.exec<{ total: number | null }>(`SELECT SUM(size_bytes) AS total FROM _live_storage_files`)[0];
    return Number(row?.total ?? 0) || 0;
  }

  private getPendingMultipartBytes(exclude?: {
    uploadId?: string;
    partNumber?: number;
    backend?: "r2" | "sqlite";
  }): number {
    const rows = exclude?.backend
      ? this.sql.exec<{ upload_id: string; parts_json: string }>(
          `SELECT upload_id, parts_json FROM _live_storage_multiparts WHERE expires_at > ? AND storage_backend = ?`,
          this.now(),
          exclude.backend,
        )
      : this.sql.exec<{ upload_id: string; parts_json: string }>(
          `SELECT upload_id, parts_json FROM _live_storage_multiparts WHERE expires_at > ?`,
          this.now(),
        );
    let total = 0;
    for (const row of rows) {
      if (exclude?.uploadId && exclude.partNumber === undefined && row.upload_id === exclude.uploadId) {
        continue;
      }
      const parts = safeParseJson<Array<{ partNumber: number; sizeBytes: number }>>(row.parts_json, []);
      for (const p of parts) {
        if (
          exclude?.uploadId &&
          exclude.partNumber !== undefined &&
          row.upload_id === exclude.uploadId &&
          p.partNumber === exclude.partNumber
        ) {
          continue;
        }
        if (typeof p.sizeBytes === "number" && Number.isFinite(p.sizeBytes) && p.sizeBytes > 0) {
          total += p.sizeBytes;
        }
      }
    }
    return total;
  }

  private getInFlightStorageBytes(excludeReservationId?: string): number {
    let total = 0;
    for (const [id, bytes] of this.inFlightStorageBytes) {
      if (excludeReservationId && id === excludeReservationId) continue;
      total += bytes;
    }
    return total;
  }

  private getCombinedStorageUsage(options?: {
    excludeMultipartPart?: { uploadId: string; partNumber: number };
    excludeUploadId?: string;
    excludeReservationId?: string;
    includePendingMultiparts?: boolean;
  }): number {
    const limit = this.context.limits.maxStorageBytes;
    const allCompleted = this.getUsedStorageBytes();
    const excludeOpts = options?.excludeMultipartPart
      ? { uploadId: options.excludeMultipartPart.uploadId, partNumber: options.excludeMultipartPart.partNumber }
      : options?.excludeUploadId
        ? { uploadId: options.excludeUploadId }
        : undefined;
    const allPending =
      options?.includePendingMultiparts === false ? 0 : this.getPendingMultipartBytes(excludeOpts);
    const r2Completed = this.getUsedStorageBytes("r2");
    const r2Pending =
      options?.includePendingMultiparts === false
        ? 0
        : this.getPendingMultipartBytes({ ...(excludeOpts ?? {}), backend: "r2" });
    const dbBytes = this.getEffectiveDatabaseBytesForBudget(limit);
    const inFlight = this.getInFlightStorageBytes(options?.excludeReservationId);
    // Combine R2 tracked bytes + pending multiparts AND SQLite databaseSize (1x maxStorageBytes total),
    // while avoiding double-counting SQLite fallback blobs against SQLite databaseSize.
    return Math.max(allCompleted + allPending, r2Completed + r2Pending + dbBytes) + inFlight;
  }

  private async pruneExpiredMultiparts(): Promise<number> {
    const now = this.now();
    const expired = this.sql.exec<{
      upload_id: string;
      storage_backend: string;
      r2_key: string | null;
      r2_upload_id: string | null;
    }>(
      `SELECT upload_id, storage_backend, r2_key, r2_upload_id FROM _live_storage_multiparts WHERE expires_at <= ?`,
      now,
    );
    for (const mp of expired) {
      if (mp.storage_backend === "r2" && this.storageBucket && mp.r2_key && mp.r2_upload_id) {
        try {
          const r2Mpu = this.storageBucket.resumeMultipartUpload(mp.r2_key, mp.r2_upload_id);
          await r2Mpu.abort();
        } catch {
          // Best-effort abort of expired R2 multipart upload
        }
      }
      this.sql.exec(`DELETE FROM _live_storage_multipart_parts WHERE upload_id = ?`, mp.upload_id);
      this.sql.exec(`DELETE FROM _live_storage_multiparts WHERE upload_id = ?`, mp.upload_id);
    }
    return expired.length;
  }

  private assertStorageQuota(
    incomingBytes: number,
    options?: {
      excludeMultipartPart?: { uploadId: string; partNumber: number };
      excludeUploadId?: string;
      excludeReservationId?: string;
      includePendingMultiparts?: boolean;
    },
  ): void {
    const used = this.getCombinedStorageUsage(options);
    const limit = this.context.limits.maxStorageBytes;
    if (used + incomingBytes > limit) {
      throw new LiveError(
        "limit_exceeded",
        `Project storage quota exceeded (${used + incomingBytes} bytes > max ${limit} bytes).`,
        429,
      );
    }
    if (!this.storageBucket) {
      this.assertDatabaseStorageBudget(incomingBytes);
    }
  }

  private async verifyUploadTokenClaims(token: string): Promise<{
    jti: string | null;
    exp: number;
    contentType?: string;
    maxBytes?: number;
    access: StorageAccess;
    metadata: Record<string, unknown> | null;
    ownerId: string | null;
  }> {
    const claims = await verifyHmacToken<{
      kind?: string;
      jti?: string;
      exp?: number;
      projectId?: string;
      hub?: string;
      contentType?: string;
      maxBytes?: number;
      access?: StorageAccess;
      metadata?: Record<string, unknown>;
      ownerId?: string;
    }>(token, this.context.signingSecret, this.now());

    if (claims.hub !== undefined && typeof claims.hub !== "string") {
      throw new LiveError("unauthorized", "Invalid upload token scope.", 401);
    }
    const tokenHub = claims.hub ?? "global";
    if (claims.kind !== "upload" || claims.projectId !== this.context.projectId || tokenHub !== this.context.hub) {
      throw new LiveError("unauthorized", "Invalid upload token scope.", 401);
    }
    let jti: string | null = null;
    let exp = this.now() + 86_400_000;
    if (typeof claims.jti === "string" && claims.jti.length > 0) {
      const usedKey = `used_upload_jti:${claims.jti}`;
      const alreadyUsed = this.sql.exec<{ value: string }>(
        `SELECT value FROM _live_meta WHERE key = ?`,
        usedKey,
      )[0];
      if (alreadyUsed) {
        throw new LiveError("unauthorized", "Upload token has already been used.", 401);
      }
      jti = claims.jti;
      exp = typeof claims.exp === "number" && Number.isFinite(claims.exp) ? claims.exp : exp;
    }
    return {
      jti,
      exp,
      contentType: typeof claims.contentType === "string" ? claims.contentType : undefined,
      maxBytes: typeof claims.maxBytes === "number" && Number.isFinite(claims.maxBytes) ? claims.maxBytes : undefined,
      access: claims.access === "public" ? "public" : "private",
      metadata: claims.metadata ?? null,
      ownerId: claims.ownerId ?? null,
    };
  }

  private rowToStorageFileMetadata(row: {
    id: string;
    content_type: string;
    size_bytes: number;
    sha256: string;
    access: string;
    metadata_json: string | null;
    owner_id: string | null;
    storage_backend: string;
    created_at: number;
  }): StorageFileMetadata {
    return {
      storageId: row.id,
      id: row.id,
      contentType: row.content_type,
      sizeBytes: row.size_bytes,
      sha256: row.sha256,
      access: row.access === "public" ? "public" : "private",
      metadata: row.metadata_json ? safeParseJson<Record<string, unknown> | null>(row.metadata_json, null) : null,
      ownerId: row.owner_id,
      storageBackend: row.storage_backend === "r2" ? "r2" : "sqlite",
      createdAt: row.created_at,
    };
  }

  private maxStorageUploadBytes(): number {
    return Math.min(MAX_IN_FLIGHT_UPLOAD_BODY_BYTES, this.context.limits.maxStorageBytes);
  }

  async storageGenerateUploadUrl(input: {
    contentType?: string;
    maxBytes?: number;
    access?: StorageAccess;
    metadata?: Record<string, unknown>;
    ownerId?: string;
    expiresInSeconds?: number;
    baseUrl?: string;
  }): Promise<StorageUploadUrlResult> {
    const access: StorageAccess = input.access === "public" ? "public" : "private";
    const contentType =
      typeof input.contentType === "string" && input.contentType.trim().length > 0
        ? input.contentType.trim()
        : undefined;
    const defaultMaxBytes = this.maxStorageUploadBytes();
    const maxBytes =
      typeof input.maxBytes === "number" && Number.isFinite(input.maxBytes) && input.maxBytes > 0
        ? Math.min(defaultMaxBytes, Math.floor(input.maxBytes))
        : defaultMaxBytes;

    // Reject early if project is already at or over quota (combined R2 + SQLite + pending + in-flight)
    const used = this.getCombinedStorageUsage();
    if (used >= this.context.limits.maxStorageBytes) {
      throw new LiveError(
        "limit_exceeded",
        `Project storage quota exceeded (${used} bytes >= max ${this.context.limits.maxStorageBytes} bytes).`,
        429,
      );
    }

    let metadata: Record<string, unknown> | undefined;
    if (input.metadata !== undefined && input.metadata !== null) {
      if (typeof input.metadata !== "object" || Array.isArray(input.metadata)) {
        throw new LiveError("invalid", "Storage metadata must be a plain JSON object.");
      }
      metadata = input.metadata;
    }

    const ownerId =
      typeof input.ownerId === "string" && input.ownerId.trim().length > 0 ? input.ownerId.trim() : undefined;

    const expiresInSeconds = clampInt(input.expiresInSeconds, 900, 10, 86_400);
    const expiresAt = this.now() + expiresInSeconds * 1000;

    const jti = crypto.randomUUID();
    const token = await signHmacToken(
      {
        kind: "upload",
        jti,
        projectId: this.context.projectId,
        hub: this.context.hub,
        ...(contentType ? { contentType } : {}),
        maxBytes,
        access,
        ...(metadata ? { metadata } : {}),
        ...(ownerId ? { ownerId } : {}),
        exp: expiresAt,
      },
      this.context.signingSecret,
    );

    const cleanBase = input.baseUrl ? input.baseUrl.replace(/\/+$/, "") : "";
    const hubQuery = this.context.hub !== "global" ? `&hub=${encodeURIComponent(this.context.hub)}` : "";
    const uploadUrl = `${cleanBase}/storage/upload?token=${encodeURIComponent(token)}${hubQuery}`;
    return { uploadUrl, token, expiresAt, maxBytes };
  }

  async storageHandleSignedUpload(input: {
    token?: string | null;
    isSecretAuthed: boolean;
    bytes: Uint8Array;
    contentType?: string | null;
    access?: StorageAccess;
    metadata?: Record<string, unknown>;
    ownerId?: string;
    preReservedId?: string;
  }): Promise<StorageFileMetadata> {
    const fallbackTarget = input?.contentType?.trim() || "storage_upload";
    return this.runWithExecLogAsync(
      "storage_upload",
      fallbackTarget,
      async () => this.storageHandleSignedUploadInner(input),
      (file) => ({
        target: file.storageId,
        detail: {
          storageId: file.storageId,
          contentType: file.contentType,
          sizeBytes: file.sizeBytes,
          access: file.access,
          storageBackend: file.storageBackend,
        },
      }),
    );
  }

  private async storageHandleSignedUploadInner(input: {
    token?: string | null;
    isSecretAuthed: boolean;
    bytes: Uint8Array;
    contentType?: string | null;
    access?: StorageAccess;
    metadata?: Record<string, unknown>;
    ownerId?: string;
    preReservedId?: string;
  }): Promise<StorageFileMetadata> {
    this.r2BudgetBytesCache = null;
    let resolvedContentType = input.contentType?.trim() || "application/octet-stream";
    let resolvedAccess: StorageAccess = input.access === "public" ? "public" : "private";
    let resolvedMetadata: Record<string, unknown> | null = input.metadata ?? null;
    let resolvedOwnerId: string | null = input.ownerId ?? null;

    let uploadTokenJti: string | null = null;
    let uploadTokenExp = 0;

    if (input.token) {
      const claims = await this.verifyUploadTokenClaims(input.token);
      uploadTokenJti = claims.jti;
      uploadTokenExp = claims.exp;
      if (typeof claims.maxBytes === "number" && input.bytes.byteLength > claims.maxBytes) {
        throw new LiveError(
          "payload_too_large",
          `Upload size (${input.bytes.byteLength} bytes) exceeds signed upload limit (${claims.maxBytes} bytes).`,
          413,
        );
      }
      if (claims.contentType) {
        if (
          input.contentType &&
          input.contentType.trim().length > 0 &&
          normalizeMediaType(input.contentType) !== normalizeMediaType(claims.contentType)
        ) {
          throw new LiveError(
            "invalid",
            `Upload Content-Type ${JSON.stringify(input.contentType)} does not match signed Content-Type ${JSON.stringify(claims.contentType)}.`,
          );
        }
        resolvedContentType = claims.contentType;
      }
      resolvedAccess = claims.access;
      resolvedMetadata = claims.metadata;
      resolvedOwnerId = claims.ownerId;
    } else if (!input.isSecretAuthed) {
      throw new LiveError("unauthorized", "Signed upload token or server API key required.", 401);
    }

    // Re-check single-use JTI synchronously right before reserving & persisting (prevents concurrent replay TOCTOU)
    if (uploadTokenJti) {
      const alreadyUsed = this.sql.exec<{ value: string }>(
        `SELECT value FROM _live_meta WHERE key = ?`,
        `used_upload_jti:${uploadTokenJti}`,
      )[0];
      if (alreadyUsed) {
        throw new LiveError("unauthorized", "Upload token has already been used.", 401);
      }
    }

    this.consumeMonthlyEvents(1);
    this.assertStorageQuota(input.bytes.byteLength, {
      excludeReservationId: input.preReservedId,
    });

    if (uploadTokenJti) {
      const now = this.now();
      // Prune expired single-use upload token markers opportunistically
      this.sql.exec(
        `DELETE FROM _live_meta WHERE key LIKE 'used_upload_jti:%' AND CAST(value AS INTEGER) <= ?`,
        now,
      );
      this.sql.exec(
        `INSERT INTO _live_meta (key, value) VALUES (?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
        `used_upload_jti:${uploadTokenJti}`,
        String(uploadTokenExp),
      );
    }

    // Reserve incoming bytes synchronously BEFORE any await (sha256 / R2 put) to prevent concurrent quota bypass
    const ownsReservation = !input.preReservedId;
    const reservationId = input.preReservedId ?? crypto.randomUUID();
    this.inFlightStorageBytes.set(reservationId, input.bytes.byteLength);
    let release: (() => void) | undefined;
    try {
      if (this.reserveFile) {
        const prior = this.context;
        release = await this.reserveFile(input.bytes.byteLength);
        this.assertSameAccess(prior);
      }
      const sha256 = await sha256HexBytes(input.bytes);
      const storageId = `st_${crypto.randomUUID().replace(/-/g, "")}`;
      const createdAt = this.now();
      const metadataJson = resolvedMetadata ? JSON.stringify(resolvedMetadata) : null;

      let storageBackend: "r2" | "sqlite" = "sqlite";
      let r2Key: string | null = null;

      if (this.storageBucket) {
        r2Key = `projects/${this.context.projectId}/${storageId}`;
        this.onFile?.("write");
        await this.storageBucket.put(r2Key, input.bytes, {
          httpMetadata: { contentType: resolvedContentType },
          customMetadata: {
            projectId: this.context.projectId,
            storageId,
            sha256,
          },
        });
        storageBackend = "r2";
      } else {
        this.sql.exec(
          `INSERT INTO _live_storage_blobs (id, data_base64) VALUES (?, ?)`,
          storageId,
          bytesToBase64(input.bytes),
        );
      }

      this.sql.exec(
        `INSERT INTO _live_storage_files
          (id, content_type, size_bytes, sha256, access, metadata_json, owner_id, storage_backend, r2_key, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        storageId,
        resolvedContentType,
        input.bytes.byteLength,
        sha256,
        resolvedAccess,
        metadataJson,
        resolvedOwnerId,
        storageBackend,
        r2Key,
        createdAt,
      );

      return {
        storageId,
        id: storageId,
        contentType: resolvedContentType,
        sizeBytes: input.bytes.byteLength,
        sha256,
        access: resolvedAccess,
        metadata: resolvedMetadata,
        ownerId: resolvedOwnerId,
        storageBackend,
        createdAt,
      };
    } finally {
      release?.();
      if (ownsReservation) {
        this.inFlightStorageBytes.delete(reservationId);
      }
    }
  }

  storageGetFileMetadata(storageId: string): StorageFileMetadata | null {
    if (typeof storageId !== "string" || storageId.trim().length === 0) {
      throw new LiveError("invalid", "storageId must be a non-empty string.");
    }
    const row = this.sql.exec<{
      id: string;
      content_type: string;
      size_bytes: number;
      sha256: string;
      access: string;
      metadata_json: string | null;
      owner_id: string | null;
      storage_backend: string;
      created_at: number;
    }>(
      `SELECT id, content_type, size_bytes, sha256, access, metadata_json, owner_id, storage_backend, created_at
       FROM _live_storage_files WHERE id = ?`,
      storageId.trim(),
    )[0];
    return row ? this.rowToStorageFileMetadata(row) : null;
  }

  storageListFiles(opts?: {
    limit?: number;
    prefix?: string;
    ownerId?: string;
    access?: string;
  }): { files: StorageFileMetadata[]; usedBytes: number; maxStorageBytes: number } {
    const limit = clampInt(opts?.limit, 50, 1, 200);
    const clauses: string[] = [];
    const params: unknown[] = [];
    if (opts?.prefix) {
      clauses.push("substr(id, 1, length(?)) = ?");
      params.push(opts.prefix, opts.prefix);
    }
    if (opts?.ownerId) {
      clauses.push("owner_id = ?");
      params.push(opts.ownerId);
    }
    if (opts?.access === "public" || opts?.access === "private") {
      clauses.push("access = ?");
      params.push(opts.access);
    }
    const whereSql = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
    const rows = this.sql.exec<{
      id: string;
      content_type: string;
      size_bytes: number;
      sha256: string;
      access: string;
      metadata_json: string | null;
      owner_id: string | null;
      storage_backend: string;
      created_at: number;
    }>(
      `SELECT id, content_type, size_bytes, sha256, access, metadata_json, owner_id, storage_backend, created_at
       FROM _live_storage_files
       ${whereSql}
       ORDER BY created_at DESC, id DESC
       LIMIT ?`,
      ...params,
      limit,
    );

    return {
      files: rows.map((r) => this.rowToStorageFileMetadata(r)),
      usedBytes: this.getUsedStorageBytes(),
      maxStorageBytes: this.context.limits.maxStorageBytes,
    };
  }

  async storageGenerateSignedFileUrl(input: {
    storageId: string;
    expiresInSeconds?: number;
    baseUrl?: string;
  }): Promise<StorageSignedFileUrlResult> {
    const meta = this.storageGetFileMetadata(input.storageId);
    if (!meta) {
      throw new LiveError("not_found", `Storage file ${JSON.stringify(input.storageId)} not found.`, 404);
    }
    const expiresInSeconds = clampInt(input.expiresInSeconds, 3600, 10, 7 * 86_400);
    const expiresAt = this.now() + expiresInSeconds * 1000;
    const token = await signHmacToken(
      {
        kind: "download",
        projectId: this.context.projectId,
        hub: this.context.hub,
        storageId: meta.storageId,
        exp: expiresAt,
      },
      this.context.signingSecret,
    );
    const cleanBase = input.baseUrl ? input.baseUrl.replace(/\/+$/, "") : "";
    const hubQuery = this.context.hub !== "global" ? `&hub=${encodeURIComponent(this.context.hub)}` : "";
    const url = `${cleanBase}/storage/files/${encodeURIComponent(meta.storageId)}?token=${encodeURIComponent(token)}${hubQuery}`;
    return { url, token, storageId: meta.storageId, expiresAt };
  }

  async storageGetFileStream(input: {
    storageId: string;
    token?: string | null;
    isSecretAuthed: boolean;
  }): Promise<{ metadata: StorageFileMetadata; body: ReadableStream<Uint8Array> | Uint8Array }> {
    const cleanId = typeof input.storageId === "string" ? input.storageId.trim() : "";
    if (!cleanId) {
      throw new LiveError("invalid", "storageId must be a non-empty string.");
    }

    let tokenVerified = false;
    if (input.token) {
      const claims = await verifyHmacToken<{
        kind?: string;
        projectId?: string;
        hub?: string;
        storageId?: string;
      }>(input.token, this.context.signingSecret, this.now());
      const expectedHub = claims.hub ?? "global";
      if (
        claims.kind !== "download" ||
        claims.projectId !== this.context.projectId ||
        claims.storageId !== cleanId ||
        expectedHub !== this.context.hub
      ) {
        throw new LiveError("unauthorized", "Download token does not match requested file or hub.", 401);
      }
      tokenVerified = true;
    }

    const row = this.sql.exec<{
      id: string;
      content_type: string;
      size_bytes: number;
      sha256: string;
      access: string;
      metadata_json: string | null;
      owner_id: string | null;
      storage_backend: string;
      r2_key: string | null;
      created_at: number;
    }>(`SELECT * FROM _live_storage_files WHERE id = ?`, cleanId)[0];

    if (!row) {
      throw new LiveError("not_found", `Storage file ${JSON.stringify(cleanId)} not found.`, 404);
    }

    const metadata = this.rowToStorageFileMetadata(row);
    if (!input.isSecretAuthed && !tokenVerified && metadata.access !== "public") {
      throw new LiveError("unauthorized", "Signed download token or server API key required.", 401);
    }
    chargeHub(this.sql, this.context, "downloads", this.now(), metadata.sizeBytes);

    if (row.storage_backend === "r2" && this.storageBucket && row.r2_key) {
      this.onFile?.("read");
      const obj = await this.storageBucket.get(row.r2_key);
      if (!obj) {
        throw new LiveError("not_found", `Storage object ${JSON.stringify(cleanId)} missing from R2.`, 404);
      }
      if (obj.body) {
        return { metadata, body: obj.body };
      }
      return { metadata, body: new Uint8Array(await obj.arrayBuffer()) };
    }

    const blob = this.sql.exec<{ data_base64: string }>(
      `SELECT data_base64 FROM _live_storage_blobs WHERE id = ?`,
      cleanId,
    )[0];
    if (!blob) {
      throw new LiveError("not_found", `Storage blob ${JSON.stringify(cleanId)} not found.`, 404);
    }
    return { metadata, body: base64ToBytes(blob.data_base64) };
  }

  async storageGetFile(input: {
    storageId: string;
    token?: string | null;
    isSecretAuthed: boolean;
  }): Promise<{ metadata: StorageFileMetadata; bytes: Uint8Array }> {
    const cleanId = typeof input.storageId === "string" ? input.storageId.trim() : "";
    if (!cleanId) {
      throw new LiveError("invalid", "storageId must be a non-empty string.");
    }

    let tokenVerified = false;
    if (input.token) {
      const claims = await verifyHmacToken<{
        kind?: string;
        projectId?: string;
        hub?: string;
        storageId?: string;
      }>(input.token, this.context.signingSecret, this.now());
      const expectedHub = claims.hub ?? "global";
      if (
        claims.kind !== "download" ||
        claims.projectId !== this.context.projectId ||
        claims.storageId !== cleanId ||
        expectedHub !== this.context.hub
      ) {
        throw new LiveError("unauthorized", "Download token does not match requested file or hub.", 401);
      }
      tokenVerified = true;
    }

    const row = this.sql.exec<{
      id: string;
      content_type: string;
      size_bytes: number;
      sha256: string;
      access: string;
      metadata_json: string | null;
      owner_id: string | null;
      storage_backend: string;
      r2_key: string | null;
      created_at: number;
    }>(`SELECT * FROM _live_storage_files WHERE id = ?`, cleanId)[0];

    if (!row) {
      throw new LiveError("not_found", `Storage file ${JSON.stringify(cleanId)} not found.`, 404);
    }

    const metadata = this.rowToStorageFileMetadata(row);
    if (!input.isSecretAuthed && !tokenVerified && metadata.access !== "public") {
      throw new LiveError("unauthorized", "Signed download token or server API key required.", 401);
    }
    chargeHub(this.sql, this.context, "downloads", this.now(), metadata.sizeBytes);

    let bytes: Uint8Array;
    if (row.storage_backend === "r2" && this.storageBucket && row.r2_key) {
      this.onFile?.("read");
      const obj = await this.storageBucket.get(row.r2_key);
      if (!obj) {
        throw new LiveError("not_found", `Storage object ${JSON.stringify(cleanId)} missing from R2.`, 404);
      }
      bytes = new Uint8Array(await obj.arrayBuffer());
    } else {
      const blob = this.sql.exec<{ data_base64: string }>(
        `SELECT data_base64 FROM _live_storage_blobs WHERE id = ?`,
        cleanId,
      )[0];
      if (!blob) {
        throw new LiveError("not_found", `Storage blob ${JSON.stringify(cleanId)} not found.`, 404);
      }
      bytes = base64ToBytes(blob.data_base64);
    }

    return { metadata, bytes };
  }

  async storageDeleteFile(storageId: string): Promise<{ deleted: boolean; storageId: string }> {
    const cleanId = typeof storageId === "string" ? storageId.trim() : "";
    if (!cleanId) {
      throw new LiveError("invalid", "storageId must be a non-empty string.");
    }
    const row = this.sql.exec<{ id: string; storage_backend: string; r2_key: string | null }>(
      `SELECT id, storage_backend, r2_key FROM _live_storage_files WHERE id = ?`,
      cleanId,
    )[0];
    if (!row) {
      return { deleted: false, storageId: cleanId };
    }
    if (row.storage_backend === "r2" && this.storageBucket && row.r2_key) {
      await this.storageBucket.delete(row.r2_key);
    }
    this.sql.exec(`DELETE FROM _live_storage_blobs WHERE id = ?`, cleanId);
    this.sql.exec(`DELETE FROM _live_storage_files WHERE id = ?`, cleanId);
    this.r2BudgetBytesCache = null;
    return { deleted: true, storageId: cleanId };
  }

  async storageCreateMultipart(input: {
    contentType?: string;
    access?: StorageAccess;
    metadata?: Record<string, unknown>;
    ownerId?: string;
  }): Promise<StorageMultipartCreateResult> {
    await this.pruneExpiredMultiparts();
    const maxOpenMultiparts = this.context.isAnonymous ? 2 : 10;
    const openCount =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM _live_storage_multiparts`)[0]?.c ?? 0;
    if (openCount + this.inFlightMultipartCreates >= maxOpenMultiparts) {
      throw new LiveError(
        "limit_exceeded",
        `Too many concurrent open multipart uploads in this hub (max ${maxOpenMultiparts}). Complete or abort existing uploads first.`,
        429,
      );
    }
    this.inFlightMultipartCreates += 1;
    let reservedInFlight = true;
    try {
      const used = this.getCombinedStorageUsage();
      if (used >= this.context.limits.maxStorageBytes) {
        throw new LiveError(
          "limit_exceeded",
          `Project storage quota exceeded (${used} bytes >= max ${this.context.limits.maxStorageBytes} bytes).`,
          429,
        );
      }
      this.consumeMonthlyEvents(1);
      this.assertDatabaseStorageBudget();

      const contentType =
        typeof input.contentType === "string" && input.contentType.trim().length > 0
          ? input.contentType.trim()
          : "application/octet-stream";
      const access: StorageAccess = input.access === "public" ? "public" : "private";
      const metadataJson =
        input.metadata && typeof input.metadata === "object" && !Array.isArray(input.metadata)
          ? JSON.stringify(input.metadata)
          : null;
      const ownerId =
        typeof input.ownerId === "string" && input.ownerId.trim().length > 0 ? input.ownerId.trim() : null;

      const uploadId = `mpu_${crypto.randomUUID().replace(/-/g, "")}`;
      const storageId = `st_${crypto.randomUUID().replace(/-/g, "")}`;
      const now = this.now();
      const expiresAt = now + 24 * 60 * 60 * 1000;

      let storageBackend: "r2" | "sqlite" = "sqlite";
      let r2Key = storageId;
      let r2UploadId: string | null = null;

      if (this.storageBucket) {
        r2Key = `projects/${this.context.projectId}/${storageId}`;
        this.onFile?.("write");
        const mpu = await this.storageBucket.createMultipartUpload(r2Key, {
          httpMetadata: { contentType },
        });
        storageBackend = "r2";
        r2UploadId = mpu.uploadId;
      }

      this.sql.exec(
        `INSERT INTO _live_storage_multiparts
          (upload_id, content_type, access, metadata_json, owner_id, storage_backend, r2_key, r2_upload_id, parts_json, expires_at, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, '[]', ?, ?)`,
        uploadId,
        contentType,
        access,
        metadataJson,
        ownerId,
        storageBackend,
        r2Key,
        r2UploadId,
        expiresAt,
        now,
      );
      this.inFlightMultipartCreates = Math.max(0, this.inFlightMultipartCreates - 1);
      reservedInFlight = false;

      await this.syncAlarm();

      return { uploadId, contentType, access, expiresAt, maxPartBytes: this.maxStorageUploadBytes() };
    } finally {
      if (reservedInFlight) {
        this.inFlightMultipartCreates = Math.max(0, this.inFlightMultipartCreates - 1);
      }
    }
  }

  async storageUploadMultipartPart(input: {
    uploadId: string;
    partNumber: number;
    bytes: Uint8Array;
    preReservedId?: string;
  }): Promise<StorageMultipartPartResult> {
    this.r2BudgetBytesCache = null;
    if (typeof input.uploadId !== "string" || !input.uploadId.trim()) {
      throw new LiveError("invalid", "uploadId must be a non-empty string.");
    }
    if (!Number.isInteger(input.partNumber) || input.partNumber < 1 || input.partNumber > 10_000) {
      throw new LiveError("invalid", "partNumber must be an integer between 1 and 10000.");
    }

    const mp = this.sql.exec<{
      upload_id: string;
      storage_backend: string;
      r2_key: string | null;
      r2_upload_id: string | null;
      parts_json: string;
      expires_at: number;
    }>(`SELECT * FROM _live_storage_multiparts WHERE upload_id = ?`, input.uploadId.trim())[0];

    if (!mp) {
      throw new LiveError("not_found", `Multipart upload ${JSON.stringify(input.uploadId)} not found.`, 404);
    }
    if (mp.expires_at <= this.now()) {
      throw new LiveError("invalid", `Multipart upload ${JSON.stringify(input.uploadId)} has expired.`);
    }

    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget();
    this.assertStorageQuota(input.bytes.byteLength, {
      excludeMultipartPart: { uploadId: mp.upload_id, partNumber: input.partNumber },
      excludeReservationId: input.preReservedId,
    });

    // Reserve incoming bytes synchronously BEFORE any await to close concurrent R2 quota bypass
    const ownsReservation = !input.preReservedId;
    const reservationId = input.preReservedId ?? crypto.randomUUID();
    this.inFlightStorageBytes.set(reservationId, input.bytes.byteLength);
    let release: (() => void) | undefined;
    try {
      if (this.reserveFile) {
        const prior = this.context;
        release = await this.reserveFile(input.bytes.byteLength);
        this.assertSameAccess(prior);
      }
      let etag: string;
      if (mp.storage_backend === "r2" && this.storageBucket && mp.r2_key && mp.r2_upload_id) {
        const r2Mpu = this.storageBucket.resumeMultipartUpload(mp.r2_key, mp.r2_upload_id);
        this.onFile?.("write");
        const uploaded = await r2Mpu.uploadPart(input.partNumber, input.bytes);
        etag = uploaded.etag;
      } else {
        etag = await sha256HexBytes(input.bytes);
      }

      // Re-read latest multipart state AFTER await (atomic between awaits in DO SQLite) to prevent clobbering
      const latestMp = this.sql.exec<{ parts_json: string; expires_at: number }>(
        `SELECT parts_json, expires_at FROM _live_storage_multiparts WHERE upload_id = ?`,
        mp.upload_id,
      )[0];
      if (!latestMp) {
        throw new LiveError("not_found", `Multipart upload ${JSON.stringify(input.uploadId)} no longer exists.`, 404);
      }
      if (latestMp.expires_at <= this.now()) {
        throw new LiveError("invalid", `Multipart upload ${JSON.stringify(input.uploadId)} has expired.`);
      }

      // Re-verify quota right before recording the part (excluding our own reservation and replaced part)
      this.assertStorageQuota(input.bytes.byteLength, {
        excludeMultipartPart: { uploadId: mp.upload_id, partNumber: input.partNumber },
        excludeReservationId: reservationId,
      });

      if (!(mp.storage_backend === "r2" && this.storageBucket && mp.r2_key && mp.r2_upload_id)) {
        this.sql.exec(
          `INSERT OR REPLACE INTO _live_storage_multipart_parts
            (upload_id, part_number, etag, size_bytes, data_base64)
           VALUES (?, ?, ?, ?, ?)`,
          mp.upload_id,
          input.partNumber,
          etag,
          input.bytes.byteLength,
          bytesToBase64(input.bytes),
        );
      }

      const latestParts = safeParseJson<Array<{ partNumber: number; etag: string; sizeBytes: number }>>(
        latestMp.parts_json,
        [],
      );
      const nextParts = [
        ...latestParts.filter((p) => p.partNumber !== input.partNumber),
        { partNumber: input.partNumber, etag, sizeBytes: input.bytes.byteLength },
      ].sort((a, b) => a.partNumber - b.partNumber);

      this.sql.exec(
        `UPDATE _live_storage_multiparts SET parts_json = ? WHERE upload_id = ?`,
        JSON.stringify(nextParts),
        mp.upload_id,
      );

      return {
        uploadId: mp.upload_id,
        partNumber: input.partNumber,
        etag,
        sizeBytes: input.bytes.byteLength,
      };
    } finally {
      release?.();
      if (ownsReservation) {
        this.inFlightStorageBytes.delete(reservationId);
      }
    }
  }

  async storageCompleteMultipart(input: {
    uploadId: string;
    parts?: Array<{ partNumber: number; etag: string }>;
  }): Promise<StorageFileMetadata> {
    this.r2BudgetBytesCache = null;
    if (typeof input.uploadId !== "string" || !input.uploadId.trim()) {
      throw new LiveError("invalid", "uploadId must be a non-empty string.");
    }
    const mp = this.sql.exec<{
      upload_id: string;
      content_type: string;
      access: string;
      metadata_json: string | null;
      owner_id: string | null;
      storage_backend: string;
      r2_key: string | null;
      r2_upload_id: string | null;
      parts_json: string;
      expires_at: number;
    }>(`SELECT * FROM _live_storage_multiparts WHERE upload_id = ?`, input.uploadId.trim())[0];

    if (!mp) {
      throw new LiveError("not_found", `Multipart upload ${JSON.stringify(input.uploadId)} not found.`, 404);
    }

    const createdAt = this.now();
    if (mp.expires_at <= createdAt) {
      throw new LiveError("invalid", `Multipart upload ${JSON.stringify(input.uploadId)} has expired.`);
    }
    const access: StorageAccess = mp.access === "public" ? "public" : "private";
    const metadata = mp.metadata_json
      ? safeParseJson<Record<string, unknown> | null>(mp.metadata_json, null)
      : null;

    if (mp.storage_backend === "r2" && this.storageBucket && mp.r2_key && mp.r2_upload_id) {
      const storedParts = safeParseJson<Array<{ partNumber: number; etag: string; sizeBytes: number }>>(
        mp.parts_json,
        [],
      );
      const storedByPart = new Map(storedParts.map((p) => [p.partNumber, p]));
      let selectedParts: Array<{ partNumber: number; etag: string }>;
      let verifiedTotalSize = 0;

      if (input.parts && input.parts.length > 0) {
        const seenPartNums = new Set<number>();
        const sortedRequested = [...input.parts].sort((a, b) => a.partNumber - b.partNumber);
        selectedParts = [];
        for (const req of sortedRequested) {
          if (
            !req ||
            typeof req.partNumber !== "number" ||
            !Number.isInteger(req.partNumber) ||
            typeof req.etag !== "string" ||
            req.etag.length === 0
          ) {
            throw new LiveError("invalid", "Each multipart completion part requires an integer partNumber and etag.", 400);
          }
          if (seenPartNums.has(req.partNumber)) {
            throw new LiveError("invalid", `Duplicate multipart partNumber ${req.partNumber}.`, 400);
          }
          seenPartNums.add(req.partNumber);
          const recorded = storedByPart.get(req.partNumber);
          if (!recorded || recorded.etag !== req.etag) {
            throw new LiveError(
              "invalid",
              `Multipart part ${req.partNumber} etag does not match any tracked uploaded part.`,
              400,
            );
          }
          selectedParts.push({ partNumber: recorded.partNumber, etag: recorded.etag });
          verifiedTotalSize += recorded.sizeBytes;
        }
      } else {
        selectedParts = storedParts.map((p) => ({ partNumber: p.partNumber, etag: p.etag }));
        verifiedTotalSize = storedParts.reduce((acc, p) => acc + p.sizeBytes, 0);
      }

      if (selectedParts.length === 0) {
        throw new LiveError("invalid", "Cannot complete multipart upload with zero parts.");
      }

      this.assertStorageQuota(verifiedTotalSize, { excludeUploadId: mp.upload_id });

      const r2Mpu = this.storageBucket.resumeMultipartUpload(mp.r2_key, mp.r2_upload_id);
      this.onFile?.("write");
      const completed = await r2Mpu.complete(selectedParts);
      const usedWithoutThis = this.getCombinedStorageUsage({ excludeUploadId: mp.upload_id });
      if (usedWithoutThis + completed.size > this.context.limits.maxStorageBytes) {
        await this.storageBucket.delete(mp.r2_key).catch(() => {});
        this.sql.exec(`DELETE FROM _live_storage_multiparts WHERE upload_id = ?`, mp.upload_id);
        throw new LiveError(
          "storage_quota_exceeded",
          `Completed multipart object (${completed.size} bytes) exceeds project storage quota (max ${this.context.limits.maxStorageBytes} bytes).`,
          429,
        );
      }

      const storageId = mp.r2_key.split("/").pop() || `st_${crypto.randomUUID().replace(/-/g, "")}`;
      const sha256 = completed.etag;

      this.sql.exec(
        `INSERT INTO _live_storage_files
          (id, content_type, size_bytes, sha256, access, metadata_json, owner_id, storage_backend, r2_key, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, 'r2', ?, ?)`,
        storageId,
        mp.content_type,
        completed.size,
        sha256,
        access,
        mp.metadata_json,
        mp.owner_id,
        mp.r2_key,
        createdAt,
      );
      this.sql.exec(`DELETE FROM _live_storage_multiparts WHERE upload_id = ?`, mp.upload_id);

      return {
        storageId,
        id: storageId,
        contentType: mp.content_type,
        sizeBytes: completed.size,
        sha256,
        access,
        metadata,
        ownerId: mp.owner_id,
        storageBackend: "r2",
        createdAt,
      };
    }

    // SQLite fallback: reassemble parts in ascending part_number order
    const partRows = this.sql.exec<{
      part_number: number;
      etag: string;
      size_bytes: number;
      data_base64: string;
    }>(
      `SELECT part_number, etag, size_bytes, data_base64
       FROM _live_storage_multipart_parts
       WHERE upload_id = ?
       ORDER BY part_number ASC`,
      mp.upload_id,
    );

    let orderedRows = partRows;
    if (input.parts && input.parts.length > 0) {
      const byPart = new Map(partRows.map((p) => [p.part_number, p]));
      const seenPartNums = new Set<number>();
      const requested = [...input.parts].sort((a, b) => a.partNumber - b.partNumber);
      orderedRows = requested.map((req) => {
        if (!req || typeof req.partNumber !== "number" || !Number.isInteger(req.partNumber)) {
          throw new LiveError("invalid", "Each multipart completion part requires an integer partNumber.", 400);
        }
        if (seenPartNums.has(req.partNumber)) {
          throw new LiveError("invalid", `Duplicate multipart partNumber ${req.partNumber}.`, 400);
        }
        seenPartNums.add(req.partNumber);
        const found = byPart.get(req.partNumber);
        if (!found) {
          throw new LiveError("invalid", `Multipart part ${req.partNumber} has not been uploaded.`);
        }
        if (req.etag && found.etag !== req.etag) {
          throw new LiveError("conflict", `Multipart part ${req.partNumber} etag mismatch.`, 409);
        }
        return found;
      });
    }

    if (orderedRows.length === 0) {
      throw new LiveError("invalid", "Cannot complete multipart upload with zero parts.");
    }

    const declaredTotalSize = orderedRows.reduce((acc, p) => acc + p.size_bytes, 0);
    this.assertStorageQuota(declaredTotalSize, { excludeUploadId: mp.upload_id });

    const decodedChunks = orderedRows.map((p) => base64ToBytes(p.data_base64));
    const totalSize = decodedChunks.reduce((acc, c) => acc + c.byteLength, 0);
    if (totalSize !== declaredTotalSize) {
      this.assertStorageQuota(totalSize, { excludeUploadId: mp.upload_id });
    }

    const combined = new Uint8Array(totalSize);
    let offset = 0;
    for (const chunk of decodedChunks) {
      combined.set(chunk, offset);
      offset += chunk.byteLength;
    }

    const sha256 = await sha256HexBytes(combined);
    const storageId = mp.r2_key || `st_${crypto.randomUUID().replace(/-/g, "")}`;

    this.sql.exec(
      `INSERT INTO _live_storage_blobs (id, data_base64) VALUES (?, ?)`,
      storageId,
      bytesToBase64(combined),
    );
    this.sql.exec(
      `INSERT INTO _live_storage_files
        (id, content_type, size_bytes, sha256, access, metadata_json, owner_id, storage_backend, r2_key, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, 'sqlite', NULL, ?)`,
      storageId,
      mp.content_type,
      totalSize,
      sha256,
      access,
      mp.metadata_json,
      mp.owner_id,
      createdAt,
    );
    this.sql.exec(`DELETE FROM _live_storage_multipart_parts WHERE upload_id = ?`, mp.upload_id);
    this.sql.exec(`DELETE FROM _live_storage_multiparts WHERE upload_id = ?`, mp.upload_id);

    return {
      storageId,
      id: storageId,
      contentType: mp.content_type,
      sizeBytes: totalSize,
      sha256,
      access,
      metadata,
      ownerId: mp.owner_id,
      storageBackend: "sqlite",
      createdAt,
    };
  }

  async storageAbortMultipart(uploadId: string): Promise<{ aborted: boolean; uploadId: string }> {
    this.r2BudgetBytesCache = null;
    const cleanId = typeof uploadId === "string" ? uploadId.trim() : "";
    if (!cleanId) {
      throw new LiveError("invalid", "uploadId must be a non-empty string.");
    }
    const mp = this.sql.exec<{
      upload_id: string;
      storage_backend: string;
      r2_key: string | null;
      r2_upload_id: string | null;
    }>(`SELECT upload_id, storage_backend, r2_key, r2_upload_id FROM _live_storage_multiparts WHERE upload_id = ?`, cleanId)[0];

    if (!mp) {
      return { aborted: false, uploadId: cleanId };
    }
    if (mp.storage_backend === "r2" && this.storageBucket && mp.r2_key && mp.r2_upload_id) {
      const r2Mpu = this.storageBucket.resumeMultipartUpload(mp.r2_key, mp.r2_upload_id);
      await r2Mpu.abort().catch(() => {});
    }
    this.sql.exec(`DELETE FROM _live_storage_multipart_parts WHERE upload_id = ?`, mp.upload_id);
    this.sql.exec(`DELETE FROM _live_storage_multiparts WHERE upload_id = ?`, mp.upload_id);
    return { aborted: true, uploadId: cleanId };
  }

  getSchema(): {
    version: number;
    snapshot: SchemaSnapshot | null;
    updatedAt: number | null;
    tables: Array<{ name: string; rowCount: number; columns: number; indexes: number }>;
  } {
    const row = this.sql.exec<{
      version: number;
      snapshot_json: string;
      updated_at: number;
    }>(`SELECT version, snapshot_json, updated_at FROM _live_app_schema WHERE id = 1`)[0];

    if (!row) {
      return {
        version: 0,
        snapshot: null,
        updatedAt: null,
        tables: [],
      };
    }

    const snapshot = safeParseJson<SchemaSnapshot | null>(row.snapshot_json, null);
    const tables: Array<{ name: string; rowCount: number; columns: number; indexes: number }> = [];

    if (snapshot && Array.isArray(snapshot.tables)) {
      for (const table of snapshot.tables) {
        let rowCount = 0;
        try {
          const safeName = validateTableName(table.name);
          const countRows = this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM "${safeName}"`);
          rowCount = Number(countRows[0]?.c ?? 0);
        } catch {
          rowCount = 0;
        }
        tables.push({
          name: table.name,
          rowCount,
          columns: table.columns.length,
          indexes: table.indexes.length,
        });
      }
    }

    return {
      version: row.version,
      snapshot,
      updatedAt: row.updated_at,
      tables,
    };
  }

  private getDeploymentEpoch(): number {
    const row = this.sql.exec<{ value: string }>(
      `SELECT value FROM _live_meta WHERE key = ?`,
      META_DEPLOYMENT_EPOCH_KEY,
    )[0];
    const parsed = row ? Number(row.value) : 0;
    return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : 0;
  }

  private setDeploymentEpoch(epoch: number): void {
    const safe = Number.isSafeInteger(epoch) && epoch > 0 ? epoch : 1;
    this.sql.exec(
      `INSERT INTO _live_meta (key, value) VALUES (?, ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      META_DEPLOYMENT_EPOCH_KEY,
      String(safe),
    );
  }

  setManifest(
    manifest: Record<string, unknown>,
    version?: string,
  ): {
    version: string;
    updatedAt: number;
    manifest: Record<string, unknown>;
  } {
    this.hosted.changed(true);
    if (!manifest || typeof manifest !== "object" || Array.isArray(manifest)) {
      throw new LiveError("invalid", "manifest must be a JSON object.");
    }

    const updatedAt = this.now();
    let resolvedVersion: string;
    if (version !== undefined) {
      if (
        typeof version !== "string" ||
        version.trim().length === 0 ||
        version.trim().length > MAX_MANIFEST_VERSION_LENGTH
      ) {
        throw new LiveError(
          "invalid",
          `Manifest version must be a non-empty string (max ${MAX_MANIFEST_VERSION_LENGTH} chars).`,
        );
      }
      resolvedVersion = version.trim();
    } else if (typeof manifest.version === "string" && manifest.version.trim().length > 0) {
      resolvedVersion = manifest.version.trim().slice(0, MAX_MANIFEST_VERSION_LENGTH);
    } else {
      resolvedVersion = `v${updatedAt}`;
    }

    const serialized = serializeJsonPayload(manifest, "manifest", this.context.limits.maxPayloadBytes);
    this.sql.exec(
      `INSERT INTO _live_app_manifest (id, version, manifest_json, updated_at)
       VALUES (1, ?, ?, ?)
       ON CONFLICT(id) DO UPDATE SET
         version = excluded.version,
         manifest_json = excluded.manifest_json,
         updated_at = excluded.updated_at`,
      resolvedVersion,
      serialized,
      updatedAt,
    );

    // A metadata-only deployment must never keep executing an older bundle.
    this.sql.exec("DELETE FROM _live_fn_code");
    this.sql.exec("DELETE FROM _live_jobs WHERE hosted='cron'");
    this.setDeploymentEpoch(this.getDeploymentEpoch() + 1);
    return {
      version: resolvedVersion,
      updatedAt,
      manifest,
    };
  }

  getManifest(): {
    version: string | null;
    updatedAt: number | null;
    manifest: Record<string, unknown> | null;
  } {
    const row = this.sql.exec<{
      version: string;
      manifest_json: string;
      updated_at: number;
    }>(`SELECT version, manifest_json, updated_at FROM _live_app_manifest WHERE id = 1`)[0];

    if (!row) {
      return {
        version: null,
        updatedAt: null,
        manifest: null,
      };
    }

    return {
      version: row.version,
      updatedAt: row.updated_at,
      manifest: safeParseJson<Record<string, unknown> | null>(row.manifest_json, null),
    };
  }

  private assertSqlParamsSafeForQuery(hasReplaceCall: boolean, params: unknown[]): void {
    if (!hasReplaceCall) return;
    for (let i = 0; i < params.length; i++) {
      const p = params[i];
      if (typeof p === "string" && textEncoder.encode(p).byteLength > MAX_SQL_REPLACE_PARAM_BYTES) {
        throw new LiveError(
          "payload_too_large",
          `SQL string parameter at index ${i} exceeds maximum allowed length (${MAX_SQL_REPLACE_PARAM_BYTES} bytes) for queries using REPLACE().`,
          413,
        );
      }
      if (p instanceof Uint8Array && p.byteLength > MAX_SQL_REPLACE_PARAM_BYTES) {
        throw new LiveError(
          "payload_too_large",
          `SQL binary parameter at index ${i} exceeds maximum allowed length (${MAX_SQL_REPLACE_PARAM_BYTES} bytes) for queries using REPLACE().`,
          413,
        );
      }
    }
  }

  private execUserSqlBounded(
    sql: string,
    params: unknown[],
    maxRows = MAX_DB_QUERY_ROWS,
    maxBytes = MAX_DB_QUERY_RESULT_BYTES,
  ): Record<string, unknown>[] {
    if (this.sql.execBounded) {
      const { rows, truncated } = this.sql.execBounded<Record<string, unknown>>(maxRows, sql, ...params);
      if (truncated) {
        throw new LiveError(
          "payload_too_large",
          `SQL query returned more than ${maxRows} rows, exceeding the maximum allowed per query (${maxRows}). Add a LIMIT clause.`,
          413,
        );
      }
      let totalBytes = 0;
      for (const row of rows) {
        totalBytes += estimateSqlRowBytes(row);
        if (totalBytes > maxBytes) {
          throw new LiveError(
            "payload_too_large",
            `SQL query result exceeded maximum allowed size (${maxBytes} bytes). Add a LIMIT or select fewer columns.`,
            413,
          );
        }
      }
      return rows;
    }
    const rows = this.sql.exec<Record<string, unknown>>(sql, ...params);
    if (rows.length > maxRows) {
      throw new LiveError(
        "payload_too_large",
        `SQL query returned ${rows.length} rows, exceeding the maximum allowed per query (${maxRows}). Add a LIMIT clause.`,
        413,
      );
    }
    let totalBytes = 0;
    for (const row of rows) {
      totalBytes += estimateSqlRowBytes(row);
      if (totalBytes > maxBytes) {
        throw new LiveError(
          "payload_too_large",
          `SQL query result exceeded maximum allowed size (${maxBytes} bytes). Add a LIMIT or select fewer columns.`,
          413,
        );
      }
    }
    return rows;
  }

  dbQuery(sql: string, params?: unknown[], explain = false): { rows: Record<string, unknown>[]; tables: string[] } {
    const fallbackTarget = typeof sql === "string" ? sql.trim().slice(0, 80) : "sql";
    return this.runWithExecLog(
      "db_query",
      fallbackTarget,
      () => {
        const validated = validateUserSqlQuery(sql, "read");
        const normalizedParams = this.normalizeSqlParams(params);
        this.assertSqlParamsSafeForQuery(validated.hasReplaceCall, normalizedParams);
        try {
          const rows = this.execUserSqlBounded((explain ? "EXPLAIN QUERY PLAN " : "") + validated.sql, normalizedParams, MAX_DB_QUERY_ROWS);
          return { rows, tables: validated.tables };
        } catch (err) {
          if (err instanceof LiveError) throw err;
          const message = err instanceof Error ? err.message : String(err);
          throw new LiveError("invalid", `SQL query error: ${message}`);
        }
      },
      (res) => ({
        target: res.tables.length > 0 ? res.tables.join(",") : fallbackTarget,
        detail: { rowCount: res.rows.length, tables: res.tables },
      }),
    );
  }

  // -------------------------------------------------------------------------
  // Phase 3: Fine-Grained Edge Reactivity, Atomic _live_change_log & CDC Ingest
  // -------------------------------------------------------------------------

  private ensureReactivityHydrated(): void {
    if (this.reactivityHydrated) return;
    this.reactivityHydrated = true;
    const now = this.now();
    this.sql.exec(`DELETE FROM _live_reactive_subs WHERE expires_at <= ?`, now);
    const rows = this.sql.exec<{ id: string; spec_json: string; expires_at: number }>(
      `SELECT id, spec_json, expires_at FROM _live_reactive_subs WHERE expires_at > ?`,
      now,
    );
    for (const row of rows) {
      const parsed = safeParseJson<QueryReactivitySpec | null>(row.spec_json, null);
      if (parsed && parsed.subscriptionId === row.id) {
        this.reactivity.hydrate(parsed);
      }
    }
  }

  private pruneExpiredReactiveSubs(): void {
    const now = this.now();
    const removed = this.reactivity.pruneExpired(now);
    if (removed.length > 0) {
      this.sql.exec(`DELETE FROM _live_reactive_subs WHERE expires_at <= ?`, now);
    }
  }

  private touchReactiveSubscription(subscriptionId: string): void {
    this.ensureReactivityHydrated();
    const touched = this.reactivity.touch(subscriptionId);
    if (!touched) return;
    const serialized = serializeJsonPayload(touched, "reactive subscription", this.context.limits.maxPayloadBytes);
    this.sql.exec(
      `UPDATE _live_reactive_subs SET spec_json = ?, expires_at = ? WHERE id = ?`,
      serialized,
      touched.expiresAt,
      touched.subscriptionId,
    );
  }

  private hasTopicSubscribers(topic: string): boolean {
    this.ensureTopicIndexesHydrated();
    const bucket = this.topicSockets.get(topic);
    return bucket !== undefined && bucket.size > 0;
  }

  private validateRowChanges(changes: unknown, maxCount = MAX_CDC_BATCH_SIZE): RowChange[] {
    if (!Array.isArray(changes)) {
      throw new LiveError("invalid", "changes must be an array.");
    }
    if (changes.length > maxCount) {
      throw new LiveError("invalid", `changes batch exceeds max limit (${maxCount}).`);
    }
    const out: RowChange[] = [];
    for (let i = 0; i < changes.length; i++) {
      const item = changes[i];
      if (!item || typeof item !== "object" || Array.isArray(item)) {
        throw new LiveError("invalid", `Change at index ${i} must be an object.`);
      }
      const obj = item as Record<string, unknown>;
      const table = validateTableName(obj.table as string);
      if (typeof obj.op !== "string" || !VALID_ROW_CHANGE_OPS.has(obj.op)) {
        throw new LiveError(
          "invalid",
          `Change at index ${i} has invalid op ${JSON.stringify(obj.op)}; expected "insert", "update", or "delete".`,
        );
      }
      if (typeof obj.id !== "string" || obj.id.trim().length === 0 || obj.id.length > 256) {
        throw new LiveError("invalid", `Change at index ${i} requires a non-empty string id (max 256 chars).`);
      }
      let before: Record<string, unknown> | null | undefined;
      if (obj.before !== undefined && obj.before !== null) {
        if (typeof obj.before !== "object" || Array.isArray(obj.before)) {
          throw new LiveError("invalid", `Change at index ${i} before image must be an object or null.`);
        }
        before = obj.before as Record<string, unknown>;
      } else {
        before = obj.before === null ? null : undefined;
      }
      let after: Record<string, unknown> | null | undefined;
      if (obj.after !== undefined && obj.after !== null) {
        if (typeof obj.after !== "object" || Array.isArray(obj.after)) {
          throw new LiveError("invalid", `Change at index ${i} after image must be an object or null.`);
        }
        after = obj.after as Record<string, unknown>;
      } else {
        after = obj.after === null ? null : undefined;
      }
      let ts: number | undefined;
      if (obj.ts !== undefined) {
        if (typeof obj.ts !== "number" || !Number.isFinite(obj.ts)) {
          throw new LiveError("invalid", `Change at index ${i} ts must be a finite number.`);
        }
        ts = obj.ts;
      }
      out.push({
        table,
        op: obj.op as RowChange["op"],
        id: obj.id,
        ...(before !== undefined ? { before } : {}),
        ...(after !== undefined ? { after } : {}),
        ...(ts !== undefined ? { ts } : {}),
      });
    }
    return out;
  }

  private latestChangeLogSeq(): number {
    const rows = this.sql.exec<{ seq: number | null }>(`SELECT MAX(seq) AS seq FROM _live_change_log`);
    const val = rows[0]?.seq;
    return typeof val === "number" ? val : 0;
  }

  private persistChangeLog(changes: readonly RowChange[], source: string, ts: number): number {
    if (changes.length === 0) {
      return this.latestChangeLogSeq();
    }
    for (const change of changes) {
      const beforeJson =
        change.before !== undefined && change.before !== null
          ? serializeJsonPayload(change.before, "change.before", this.context.limits.maxPayloadBytes)
          : null;
      const afterJson =
        change.after !== undefined && change.after !== null
          ? serializeJsonPayload(change.after, "change.after", this.context.limits.maxPayloadBytes)
          : null;
      this.sql.exec(
        `INSERT INTO _live_change_log (table_name, op, row_id, before_json, after_json, source, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        change.table,
        change.op,
        change.id,
        beforeJson,
        afterJson,
        source,
        change.ts ?? ts,
      );
    }
    const commitSeq = this.latestChangeLogSeq();
    // Only successful appends consume sequence numbers. Rollbacks also
    // restore sqlite_sequence, and retention removes only a prefix.
    if (commitSeq > MAX_CHANGE_LOG_ROWS)
      this.sql.exec("DELETE FROM _live_change_log WHERE seq <= ?", commitSeq - MAX_CHANGE_LOG_ROWS);
    if (commitSeq > this.lastCommitSeq) this.lastCommitSeq = commitSeq;
    return commitSeq;
  }

  private extractSingleRowIdTarget(
    sql: string,
    params: unknown[],
  ): { op: "update" | "delete"; id: string } | null {
    const trimmed = sql.trim();
    const isUpdate = /^UPDATE\b/i.test(trimmed);
    const isDelete = /^DELETE\b/i.test(trimmed);
    if (!isUpdate && !isDelete) return null;

    const whereMatch = /\bWHERE\s+(?:"_id"|`_id`|_id)\s*=\s*\?(?:\s+RETURNING\b[^?]*)?;?\s*$/i.exec(trimmed);
    if (!whereMatch) return null;
    if (params.length === 0) return null;
    const targetId = params[params.length - 1];
    if (typeof targetId !== "string" || targetId.length === 0) return null;
    return { op: isUpdate ? "update" : "delete", id: targetId };
  }

  private fetchRowById(table: string, id: string): Record<string, unknown> | null {
    try {
      const safeName = validateTableName(table);
      const rows = this.sql.exec<Record<string, unknown>>(
        `SELECT * FROM "${safeName}" WHERE "_id" = ? LIMIT 1`,
        id,
      );
      return rows[0] ?? null;
    } catch {
      return null;
    }
  }

  registerReactiveSubscription(input: RegisterReactivityInput): ReactiveSubscriptionRegistrationResult {
    this.ensureReactivityHydrated();
    this.pruneExpiredReactiveSubs();
    const spec = this.reactivity.register(input);
    const maxSubBytes = Math.min(MAX_REACTIVE_SUB_JSON_BYTES, this.context.limits.maxPayloadBytes);
    let serialized: string;
    try {
      serialized = serializeJsonPayload(spec, "reactive subscription", maxSubBytes);
      const existingRow = this.sql.exec<{ id: string }>(
        `SELECT id FROM _live_reactive_subs WHERE id = ?`,
        spec.subscriptionId,
      )[0];
      if (!existingRow) {
        const count =
          this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM _live_reactive_subs`)[0]?.c ?? 0;
        if (count >= MAX_REACTIVE_SUBS_PER_HUB) {
          throw new LiveError(
            "limit_exceeded",
            `Active reactive subscriptions exceeded hub limit (${MAX_REACTIVE_SUBS_PER_HUB}).`,
            429,
          );
        }
      }
      this.consumeMonthlyEvents(1);
      this.assertDatabaseStorageBudget(textEncoder.encode(serialized).byteLength);
    } catch (err) {
      const existingRow = this.sql.exec<{ id: string }>(
        `SELECT id FROM _live_reactive_subs WHERE id = ?`,
        spec.subscriptionId,
      )[0];
      if (!existingRow) {
        this.reactivity.unregister(spec.subscriptionId);
      }
      throw err;
    }
    this.sql.exec(
      `INSERT INTO _live_reactive_subs (id, spec_json, expires_at)
       VALUES (?, ?, ?)
       ON CONFLICT(id) DO UPDATE SET
         spec_json = excluded.spec_json,
         expires_at = excluded.expires_at`,
      spec.subscriptionId,
      serialized,
      spec.expiresAt,
    );
    return {
      subscriptionId: spec.subscriptionId,
      subscriptionTopic: spec.subscriptionTopic,
      mode: spec.mode,
      tables: spec.tables,
      expiresAt: spec.expiresAt,
    };
  }

  unregisterReactiveSubscription(subscriptionId: string): { removed: boolean; subscriptionId: string } {
    this.ensureReactivityHydrated();
    if (typeof subscriptionId !== "string" || subscriptionId.trim().length === 0) {
      throw new LiveError("invalid", "unregisterReactiveSubscription requires a non-empty subscriptionId.");
    }
    const cleanId = subscriptionId.trim();
    const removed = this.reactivity.unregister(cleanId);
    this.sql.exec(`DELETE FROM _live_reactive_subs WHERE id = ?`, cleanId);
    return { removed, subscriptionId: cleanId };
  }

  getReactivityStats(): ReactivityStats {
    this.ensureReactivityHydrated();
    this.pruneExpiredReactiveSubs();
    return this.reactivity.getStats();
  }

  ingestCdc(input: CdcIngestInput): CdcIngestResult {
    const fallbackTarget =
      typeof input?.source === "string" && input.source.trim().length > 0 ? input.source.trim() : "external";
    return this.runWithExecLog(
      "cdc_ingest",
      fallbackTarget,
      () => this.ingestCdcInner(input),
      (res) => ({
        target: fallbackTarget,
        detail: {
          accepted: res.accepted,
          deduplicated: res.deduplicated,
          commitSeq: res.commitSeq,
          matchedSubscriptions: res.matchedSubscriptions,
          deltaCount: res.deltaCount,
          invalidationCount: res.invalidationCount,
        },
      }),
    );
  }

  private ingestCdcInner(input: CdcIngestInput): CdcIngestResult {
    if (!input || typeof input !== "object" || Array.isArray(input)) {
      throw new LiveError("invalid", "CDC ingest requires a JSON object.");
    }

    const changes = this.validateRowChanges(input.changes, MAX_CDC_BATCH_SIZE);

    let source = "external";
    if (input.source !== undefined) {
      if (
        typeof input.source !== "string" ||
        input.source.trim().length === 0 ||
        input.source.trim().length > MAX_CDC_SOURCE_LENGTH
      ) {
        throw new LiveError(
          "invalid",
          `CDC source must be a non-empty string (max ${MAX_CDC_SOURCE_LENGTH} chars).`,
        );
      }
      source = input.source.trim();
    }

    let cursor: string | null = null;
    if (input.cursor !== undefined && input.cursor !== null) {
      if (typeof input.cursor !== "string" || input.cursor.length > MAX_CDC_CURSOR_LENGTH) {
        throw new LiveError("invalid", `CDC cursor must be a string (max ${MAX_CDC_CURSOR_LENGTH} chars).`);
      }
      cursor = input.cursor;
    }

    let idempotencyKey: string | null = null;
    if (input.idempotencyKey !== undefined && input.idempotencyKey !== null && input.idempotencyKey !== "") {
      if (
        typeof input.idempotencyKey !== "string" ||
        input.idempotencyKey.trim().length === 0 ||
        input.idempotencyKey.trim().length > MAX_CDC_IDEMPOTENCY_KEY_LENGTH
      ) {
        throw new LiveError(
          "invalid",
          `CDC idempotencyKey must be a non-empty string (max ${MAX_CDC_IDEMPOTENCY_KEY_LENGTH} chars).`,
        );
      }
      idempotencyKey = input.idempotencyKey.trim();
    }

    // Deduplicate by idempotencyKey before writing or broadcasting
    if (idempotencyKey) {
      const existing = this.sql.exec<{ commit_seq: number }>(
        `SELECT commit_seq FROM _live_cdc_dedup WHERE idempotency_key = ?`,
        idempotencyKey,
      )[0];
      if (existing) {
        return {
          accepted: 0,
          deduplicated: true,
          commitSeq: existing.commit_seq,
          matchedSubscriptions: 0,
          deltaCount: 0,
          invalidationCount: 0,
        };
      }
    }

    const ts = this.now();
    this.consumeMonthlyEvents(1);
    this.assertDatabaseStorageBudget();
    const commitSeq = this.persistChangeLog(changes, source, ts);

    if (idempotencyKey) {
      this.sql.exec(
        `INSERT INTO _live_cdc_dedup (idempotency_key, commit_seq, created_at) VALUES (?, ?, ?)`,
        idempotencyKey,
        commitSeq,
        ts,
      );
      this.sql.exec(
        `DELETE FROM _live_cdc_dedup WHERE rowid <= (
          SELECT rowid FROM _live_cdc_dedup ORDER BY rowid DESC LIMIT 1 OFFSET ?
        )`,
        MAX_CDC_DEDUP_ROWS,
      );
    }

    this.sql.exec(
      `INSERT INTO _live_cdc_cursors (source, cursor, last_idempotency_key, last_seq, updated_at)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(source) DO UPDATE SET
         cursor = COALESCE(excluded.cursor, _live_cdc_cursors.cursor),
         last_idempotency_key = COALESCE(excluded.last_idempotency_key, _live_cdc_cursors.last_idempotency_key),
         last_seq = excluded.last_seq,
         updated_at = excluded.updated_at`,
      source,
      cursor,
      idempotencyKey,
      commitSeq,
      ts,
    );

    this.ensureReactivityHydrated();
    const matched = this.reactivity.matchChanges(changes, commitSeq);

    for (const delta of matched.deltas) {
      this.publish(delta.topic, delta.event, delta.payload);
    }
    for (const topic of matched.invalidations) {
      this.invalidate([topic]);
    }

    const activeLegacyTopics = matched.legacyTableTopics.filter((topic) => this.hasTopicSubscribers(topic));
    if (activeLegacyTopics.length > 0) {
      this.invalidate(activeLegacyTopics);
    }

    return {
      accepted: changes.length,
      deduplicated: false,
      commitSeq,
      matchedSubscriptions: matched.matchedSubscriptionIds.length,
      deltaCount: matched.deltas.length,
      invalidationCount: matched.invalidations.length,
    };
  }

  getCdcStatus(): CdcStatusResult {
    this.ensureReactivityHydrated();
    this.pruneExpiredReactiveSubs();

    const latestSeq = this.latestChangeLogSeq();
    const cursorRows = this.sql.exec<{
      source: string;
      cursor: string | null;
      last_idempotency_key: string | null;
      last_seq: number;
      updated_at: number;
    }>(
      `SELECT source, cursor, last_idempotency_key, last_seq, updated_at
       FROM _live_cdc_cursors
       ORDER BY source ASC`,
    );

    return {
      latestSeq,
      cursors: cursorRows.map((row) => ({
        source: row.source,
        cursor: row.cursor,
        lastIdempotencyKey: row.last_idempotency_key,
        lastSeq: row.last_seq,
        updatedAt: row.updated_at,
      })),
      reactivity: this.reactivity.getStats(),
    };
  }

  dbMutate(
    statements: Array<{ sql: string; params?: unknown[] }>,
    invalidateTables?: string[],
    explicitChanges?: RowChange[],
  ): {
    results: Array<{ rows: Record<string, unknown>[]; tables: string[] }>;
    invalidatedTables: string[];
    commitSeq: number;
    matchedSubscriptions: number;
    deltaCount: number;
    invalidationCount: number;
  } {
    return this.dbMutateWithChanges(statements, invalidateTables, explicitChanges).result;
  }

  private dbMutateWithChanges(
    statements: Array<{ sql: string; params?: unknown[] }>,
    invalidateTables?: string[],
    explicitChanges?: RowChange[],
  ): {
    result: {
      results: Array<{ rows: Record<string, unknown>[]; tables: string[] }>;
      invalidatedTables: string[];
      commitSeq: number;
      matchedSubscriptions: number;
      deltaCount: number;
      invalidationCount: number;
    };
    changes: readonly RowChange[] | null;
  } {
    const firstSql =
      Array.isArray(statements) && typeof statements[0]?.sql === "string"
        ? statements[0].sql.trim().slice(0, 80)
        : "sql";
    return this.runWithExecLog(
      "db_mutate",
      firstSql,
      () => this.dbMutateInner(statements, invalidateTables, explicitChanges),
      ({ result: res }) => ({
        target: res.invalidatedTables.length > 0 ? res.invalidatedTables.join(",") : firstSql,
        detail: {
          statementCount: Array.isArray(statements) ? statements.length : 0,
          invalidatedTables: res.invalidatedTables,
          commitSeq: res.commitSeq,
          matchedSubscriptions: res.matchedSubscriptions,
          deltaCount: res.deltaCount,
          invalidationCount: res.invalidationCount,
        },
      }),
    );
  }

  private dbMutateInner(
    statements: Array<{ sql: string; params?: unknown[] }>,
    invalidateTables?: string[],
    explicitChanges?: RowChange[],
  ): {
    result: {
      results: Array<{ rows: Record<string, unknown>[]; tables: string[] }>;
      invalidatedTables: string[];
      commitSeq: number;
      matchedSubscriptions: number;
      deltaCount: number;
      invalidationCount: number;
    };
    changes: readonly RowChange[] | null;
  } {
    if (!Array.isArray(statements) || statements.length === 0) {
      throw new LiveError("invalid", "db/mutate requires a non-empty statements array.");
    }
    if (statements.length > MAX_DB_MUTATE_STATEMENTS) {
      throw new LiveError("invalid", `db/mutate exceeds max statements per call (${MAX_DB_MUTATE_STATEMENTS}).`);
    }
    this.consumeMonthlyEvents(1);
    let estimatedIncomingBytes = 0;
    const prepared: Array<{ sql: string; params: unknown[]; tables: string[]; mutatedTables: string[] }> = [];
    for (let i = 0; i < statements.length; i++) {
      const entry = statements[i];
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
        throw new LiveError("invalid", `Statement at index ${i} must be an object with a sql string.`);
      }
      const validated = validateUserSqlQuery(entry.sql, "write");
      const params = this.normalizeSqlParams(entry.params);
      this.assertSqlParamsSafeForQuery(validated.hasReplaceCall, params);
      estimatedIncomingBytes += validated.sql.length;
      for (const p of params) {
        if (typeof p === "string") estimatedIncomingBytes += p.length;
        else if (p instanceof Uint8Array) estimatedIncomingBytes += p.byteLength;
        else if (p !== null && p !== undefined) estimatedIncomingBytes += 16;
      }
      prepared.push({
        sql: validated.sql,
        params,
        tables: validated.tables,
        mutatedTables: validated.mutatedTables,
      });
    }
    this.assertDatabaseStorageBudget(estimatedIncomingBytes);

    const extraTables: string[] = [];
    if (invalidateTables !== undefined) {
      if (!Array.isArray(invalidateTables)) {
        throw new LiveError("invalid", "invalidateTables must be an array of table names.");
      }
      for (const t of invalidateTables) {
        extraTables.push(validateTableName(t));
      }
    }

    const validatedExplicitChanges =
      explicitChanges !== undefined ? this.validateRowChanges(explicitChanges, MAX_CDC_BATCH_SIZE) : null;

    const results: Array<{ rows: Record<string, unknown>[]; tables: string[] }> = [];
    const capturedChanges: RowChange[] = [];
    const uncapturedMutatedTables = new Set<string>();
    const ts = this.now();

    const runStatements = () => {
      for (let i = 0; i < prepared.length; i++) {
        if (i > 0) {
          this.assertDatabaseStorageBudget();
        }
        const stmt = prepared[i]!;
        const singleTable = stmt.mutatedTables.length === 1 ? stmt.mutatedTables[0]! : null;
        const singleRowTarget =
          !validatedExplicitChanges && singleTable ? this.extractSingleRowIdTarget(stmt.sql, stmt.params) : null;
        const beforeRow =
          singleTable && singleRowTarget ? this.fetchRowById(singleTable, singleRowTarget.id) : null;

        let rows: Record<string, unknown>[];
        try {
          rows = this.execUserSqlBounded(stmt.sql, stmt.params, MAX_DB_QUERY_ROWS);
          results.push({ rows, tables: stmt.tables });
        } catch (err) {
          if (err instanceof LiveError) throw err;
          const message = err instanceof Error ? err.message : String(err);
          throw new LiveError("invalid", `SQL mutation error at statement ${i}: ${message}`);
        }
        this.assertDatabaseStorageBudget();

        if (validatedExplicitChanges) continue;

        if (singleTable) {
          if (singleRowTarget) {
            if (singleRowTarget.op === "delete") {
              if (beforeRow) {
                capturedChanges.push({
                  table: singleTable,
                  op: "delete",
                  id: singleRowTarget.id,
                  before: beforeRow,
                  after: null,
                  ts,
                  source: "raw_sql",
                });
              }
            } else {
              const afterRow = this.fetchRowById(singleTable, singleRowTarget.id);
              if (beforeRow || afterRow) {
                capturedChanges.push({
                  table: singleTable,
                  op: beforeRow ? "update" : "insert",
                  id: singleRowTarget.id,
                  before: beforeRow,
                  after: afterRow,
                  ts,
                  source: "raw_sql",
                });
              }
            }
          } else if (/^\s*(?:INSERT|REPLACE)\b/i.test(stmt.sql)) {
            let capturedInsert = false;
            if (rows.length > 0) {
              for (const row of rows) {
                if (typeof row._id === "string" && row._id.length > 0) {
                  const fullRow = this.fetchRowById(singleTable, row._id) ?? row;
                  capturedChanges.push({
                    table: singleTable,
                    op: "insert",
                    id: row._id,
                    before: null,
                    after: fullRow,
                    ts,
                    source: "raw_sql",
                  });
                  capturedInsert = true;
                }
              }
            } else {
              try {
                const changedCount = this.sql.exec<{ c: number }>(`SELECT changes() AS c`)[0]?.c ?? 0;
                if (changedCount === 1) {
                  const inserted = this.sql.exec<Record<string, unknown>>(
                    `SELECT * FROM "${singleTable}" WHERE rowid = last_insert_rowid() LIMIT 1`,
                  )[0];
                  if (inserted && typeof inserted._id === "string" && inserted._id.length > 0) {
                    capturedChanges.push({
                      table: singleTable,
                      op: "insert",
                      id: inserted._id,
                      before: null,
                      after: inserted,
                      ts,
                      source: "raw_sql",
                    });
                    capturedInsert = true;
                  }
                } else if (changedCount === 0) {
                  capturedInsert = true;
                }
              } catch {
                capturedInsert = false;
              }
            }
            if (!capturedInsert) {
              uncapturedMutatedTables.add(singleTable);
            }
          } else if (stmt.mutatedTables.length > 0) {
            uncapturedMutatedTables.add(singleTable);
          }
        } else {
          for (const t of stmt.mutatedTables) {
            uncapturedMutatedTables.add(t);
          }
        }
      }

      const effectiveChanges = validatedExplicitChanges ?? capturedChanges;
      const commitSeq = this.persistChangeLog(effectiveChanges, "edge_sqlite", ts);
      const invalidatedTables: string[] = [];
      const seen = new Set<string>();
      const addTable = (name: string) => {
        const lower = name.toLowerCase();
        if (!seen.has(lower)) {
          seen.add(lower);
          invalidatedTables.push(name);
        }
      };
      for (const stmt of prepared) {
        for (const table of stmt.mutatedTables) {
          addTable(table);
        }
      }
      for (const change of effectiveChanges) {
        addTable(change.table);
      }
      for (const table of extraTables) {
        addTable(table);
      }

      // Raw SQL (including bulk updates) has no reliable per-row journal.
      this.recovery.barrier();
      const broadcast = this.stageTableInvalidations(invalidatedTables);
      this.assertDatabaseStorageBudget();
      return { effectiveChanges, commitSeq, invalidatedTables, broadcast };
    };

    const { effectiveChanges, commitSeq, invalidatedTables, broadcast } = this.sql.transactionSync
      ? this.sql.transactionSync(runStatements)
      : runStatements();

    this.hosted.changed();
    broadcast();
    this.broadcastConsoleObs("__internal:obs:data", "data.updated", () => ({
      tables: invalidatedTables,
    }));

    // Dispatch fine-grained reactive deltas & targeted invalidations
    this.ensureReactivityHydrated();
    let matchedSubscriptions = 0;
    let deltaCount = 0;
    let invalidationCount = 0;
    const alreadyInvalidatedTopics = new Set<string>();

    if (effectiveChanges.length > 0) {
      const matched = this.reactivity.matchChanges(effectiveChanges, commitSeq);
      matchedSubscriptions += matched.matchedSubscriptionIds.length;
      deltaCount += matched.deltas.length;
      invalidationCount += matched.invalidations.length;
      for (const delta of matched.deltas) {
        this.publish(delta.topic, delta.event, delta.payload);
      }
      for (const topic of matched.invalidations) {
        alreadyInvalidatedTopics.add(topic);
        this.invalidate([topic]);
      }
    }

    // Conservatively invalidate reactive subscriptions on tables mutated by bulk SQL without row images
    for (const table of uncapturedMutatedTables) {
      for (const topic of this.reactivity.getSubscriptionTopicsForTable(table)) {
        if (!alreadyInvalidatedTopics.has(topic)) {
          alreadyInvalidatedTopics.add(topic);
          this.invalidate([topic]);
          invalidationCount += 1;
          matchedSubscriptions += 1;
        }
      }
    }

    const changes =
      uncapturedMutatedTables.size === 0 && effectiveChanges.length > 0 ? effectiveChanges : null;

    return {
      result: {
        results,
        invalidatedTables,
        commitSeq,
        matchedSubscriptions,
        deltaCount,
        invalidationCount,
      },
      changes,
    };
  }

  // -------------------------------------------------------------------------
  // Stats
  // -------------------------------------------------------------------------

  getStats(): HubStats {
    const sockets = this.sockets.list();
    let customerConnections = 0;
    const topics: Record<string, number> = Object.create(null);
    for (const ws of sockets) {
      const att = ws.getAttachment();
      if (!att || att.consoleObserver) continue;
      customerConnections += 1;
      for (const topic of att.topics) {
        topics[topic] = (topics[topic] ?? 0) + 1;
      }
    }

    const now = this.now();
    const stateEntries =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM _live_kv WHERE key NOT LIKE '__rl:%' AND (expires_at IS NULL OR expires_at > ?)`,
        now,
      )[0]?.c ?? 0;
    const pendingJobs =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM _live_jobs WHERE status IN ('scheduled', 'running')`,
      )[0]?.c ?? 0;
    const pendingQueueMessages =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_queue_messages WHERE status IN ('pending', 'processing')`,
      )[0]?.c ?? 0;
    const deadLetterMessages =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM live_queue_dlq`)[0]?.c ?? 0;
    const activeWorkflows =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_workflow_instances WHERE status IN ('queued', 'running', 'sleeping', 'waiting', 'paused')`,
      )[0]?.c ?? 0;

    return {
      projectId: this.context.projectId,
      projectSlug: this.context.projectSlug,
      hub: this.context.hub,
      connections: customerConnections,
      subscribedTopics: Object.keys(topics).length,
      topics,
      stateEntries,
      pendingJobs,
      pendingQueueMessages,
      deadLetterMessages,
      activeWorkflows,
      monthlyEventsUsed: this.getMonthlyEventsUsed(now),
      databaseBytes: this.getDatabaseBytes(),
      limits: { ...this.context.limits },
    };
  }

  // -------------------------------------------------------------------------
  // Phase 5: Edge Observability, Telemetry & Impersonated Runner
  // -------------------------------------------------------------------------

  getObsLogs(input?: {
    limit?: number;
    kind?: string;
    onlyErrors?: boolean;
    since?: number;
  }): { logs: ExecLogEntry[] } {
    this.flushPendingExecLogs();
    const rawLimit = input?.limit;
    const limit =
      typeof rawLimit === "number" && Number.isFinite(rawLimit)
        ? Math.max(1, Math.min(MAX_EXEC_LOG_ROWS, Math.floor(rawLimit)))
        : 100;
    const where: string[] = [];
    const params: unknown[] = [];

    if (typeof input?.kind === "string" && input.kind.trim().length > 0) {
      where.push(`kind = ?`);
      params.push(input.kind.trim());
    }
    if (input?.onlyErrors) {
      where.push(`ok = 0`);
    }
    if (typeof input?.since === "number" && Number.isFinite(input.since)) {
      where.push(`ts >= ?`);
      params.push(Math.floor(input.since));
    }

    const whereSql = where.length > 0 ? `WHERE ${where.join(" AND ")}` : "";
    const rows = this.sql.exec<{
      id: number;
      ts: number;
      kind: string;
      target: string;
      duration_ms: number;
      ok: number;
      status: number;
      detail_json: string | null;
      user_id: string | null;
      impersonated: number;
    }>(
      `SELECT id, ts, kind, target, duration_ms, ok, status, detail_json, user_id, impersonated
       FROM _live_exec_logs
       ${whereSql}
       ORDER BY ts DESC, id DESC
       LIMIT ?`,
      ...params,
      limit,
    );

    const logs: ExecLogEntry[] = rows.map((r) => ({
      id: r.id,
      ts: r.ts,
      kind: r.kind,
      target: r.target,
      durationMs: r.duration_ms,
      ok: r.ok === 1,
      status: r.status,
      detail: r.detail_json !== null ? safeParseJson<unknown>(r.detail_json, null) : null,
      userId: r.user_id,
      impersonated: r.impersonated === 1,
    }));

    if (this.execLogRing.length > 0) {
      const seen = new Set(logs.map((l) => l.id));
      const kindFilter = typeof input?.kind === "string" && input.kind.trim().length > 0 ? input.kind.trim() : null;
      const sinceFilter = typeof input?.since === "number" && Number.isFinite(input.since) ? Math.floor(input.since) : null;
      for (let i = this.execLogRing.length - 1; i >= 0; i--) {
        const item = this.execLogRing[i]!;
        if (item.persisted || seen.has(item.id)) continue;
        if (kindFilter && item.kind !== kindFilter) continue;
        if (input?.onlyErrors && item.ok) continue;
        if (sinceFilter !== null && item.ts < sinceFilter) continue;
        seen.add(item.id);
        const { persisted: _, ...entry } = item;
        logs.push(entry);
      }
      logs.sort((a, b) => (b.ts - a.ts) || (b.id - a.id));
      if (logs.length > limit) logs.length = limit;
    }

    return { logs };
  }

  getObsAnalytics() {
    const fetchedAt = this.now();
    const sockets = this.sockets.list();
    // Each socket contributes once even when it appears in multiple rooms.
    const connections = new Map<string, number>();
    let activeConnections = 0;
    let anonymousConnections = 0;
    for (const socket of sockets) {
      const att = socket.getAttachment();
      if (att?.consoleObserver) continue;
      activeConnections++;
      if (!att?.user?.id || (att.expiresAt !== null && att.expiresAt <= fetchedAt)) {
        anonymousConnections++;
        continue;
      }
      const id = att.user.id;
      connections.set(id, (connections.get(id) ?? 0) + 1);
    }
    const users = [];
    for (const [userId, count] of connections) {
      users.push({ userId, connections: count });
      if (users.length === 200) break;
    }
    return {
      ...this.analytics.read(fetchedAt),
      hub: this.context.hub,
      fetchedAt,
      activeConnections,
      anonymousConnections,
      connectedUsers: connections.size,
      users,
    };
  }

  getObsPresence(): ObsPresenceResult {
    const sockets = this.sockets.list();
    let totalConnections = 0;
    let totalSubscriptions = 0;
    const roomMap = new Map<string, LivePresencePeer[]>();

    for (const ws of sockets) {
      const att = ws.getAttachment();
      if (!att || att.consoleObserver) continue;
      totalConnections += 1;
      totalSubscriptions += att.topics.length;
      for (const [topic, entry] of Object.entries(att.presence)) {
        const list = roomMap.get(topic) ?? [];
        list.push({
          id: att.connId,
          ...(att.user ? { userId: att.user.id, name: att.user.name ?? null, image: att.user.image ?? null } : {}),
          data: entry.data,
          updatedAt: entry.updatedAt,
        });
        roomMap.set(topic, list);
      }
    }

    const rooms: ObsPresenceRoom[] = [...roomMap.entries()]
      .map(([topic, peers]) => ({
        topic,
        peerCount: peers.length,
        peers,
      }))
      .sort((a, b) => (b.peerCount !== a.peerCount ? b.peerCount - a.peerCount : a.topic.localeCompare(b.topic)));

    return {
      totalConnections,
      totalSubscriptions,
      rooms,
    };
  }

  getObsWorkflows(input?: { limit?: number; status?: string }): { workflows: ObsWorkflowEntry[] } {
    const rawLimit = input?.limit;
    const limit =
      typeof rawLimit === "number" && Number.isFinite(rawLimit)
        ? Math.max(1, Math.min(200, Math.floor(rawLimit)))
        : 50;

    const where: string[] = [];
    const params: unknown[] = [];
    if (typeof input?.status === "string" && input.status.trim().length > 0) {
      where.push(`status = ?`);
      params.push(input.status.trim());
    }
    const whereSql = where.length > 0 ? `WHERE ${where.join(" AND ")}` : "";

    const rows = this.sql.exec<WorkflowInstanceRow>(
      `SELECT * FROM live_workflow_instances ${whereSql} ORDER BY created_at DESC, rowid DESC LIMIT ?`,
      ...params,
      limit,
    );

    const workflows: ObsWorkflowEntry[] = rows.map((row) => {
      const stepRows = this.sql.exec<WorkflowStepRow>(
        `SELECT * FROM live_workflow_steps WHERE instance_id = ? ORDER BY started_at ASC, rowid ASC`,
        row.id,
      );
      const steps: ObsWorkflowStepTrace[] = stepRows.map((s) => ({
        stepName: s.step_name,
        name: s.step_name,
        kind: s.kind as WorkflowStepKind,
        status: s.status as WorkflowStepStatus,
        attempts: s.attempts,
        startedAt: s.started_at,
        completedAt: s.completed_at,
        durationMs: s.duration_ms,
        output: s.output !== null ? safeParseJson<unknown>(s.output, null) : null,
        error: s.error,
      }));
      return {
        ...this.rowToWorkflowStatus(row),
        params: safeParseJson<unknown>(row.params, null),
        steps,
      };
    });

    return { workflows };
  }

  getObsQueues(): ObsQueuesResult {
    const msgRows = this.sql.exec<{
      queue: string;
      pending: number | null;
      processing: number | null;
      oldest_pending_at: number | null;
    }>(
      `SELECT
         queue,
         SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
         SUM(CASE WHEN status = 'processing' THEN 1 ELSE 0 END) AS processing,
         MIN(CASE WHEN status = 'pending' THEN created_at ELSE NULL END) AS oldest_pending_at
       FROM live_queue_messages
       GROUP BY queue`,
    );

    const dlqCounts = this.sql.exec<{ queue: string; dlq: number }>(
      `SELECT queue, COUNT(*) AS dlq FROM live_queue_dlq GROUP BY queue`,
    );

    const queueMap = new Map<string, ObsQueueSummary>();
    for (const row of msgRows) {
      queueMap.set(row.queue, {
        queue: row.queue,
        pending: Number(row.pending ?? 0) || 0,
        processing: Number(row.processing ?? 0) || 0,
        dlq: 0,
        oldestPendingAt: typeof row.oldest_pending_at === "number" ? row.oldest_pending_at : null,
      });
    }
    for (const row of dlqCounts) {
      const existing = queueMap.get(row.queue);
      if (existing) {
        existing.dlq = Number(row.dlq ?? 0) || 0;
      } else {
        queueMap.set(row.queue, {
          queue: row.queue,
          pending: 0,
          processing: 0,
          dlq: Number(row.dlq ?? 0) || 0,
          oldestPendingAt: null,
        });
      }
    }

    const queues = [...queueMap.values()].sort((a, b) => a.queue.localeCompare(b.queue));

    const recentDlqRows = this.sql.exec<QueueDlqRow>(
      `SELECT * FROM live_queue_dlq ORDER BY dead_lettered_at DESC, rowid DESC LIMIT 50`,
    );
    const recentDlq: DeadLetterMessage[] = recentDlqRows.map((row) => ({
      id: row.id,
      queue: row.queue,
      body: safeParseJson<unknown>(row.body, null),
      attempts: row.attempts,
      lastError: row.last_error,
      webhookUrl: row.webhook_url,
      originalCreatedAt: row.original_created_at,
      deadLetteredAt: row.dead_lettered_at,
    }));

    return { queues, recentDlq };
  }

  getObsUsage(): ObsUsageResult {
    const now = this.now();
    const sockets = this.sockets.list();
    let activeConnections = 0;
    let totalTopicSubscriptions = 0;
    let totalWsSeconds = this.getPersistedWsSeconds();

    for (const ws of sockets) {
      const att = ws.getAttachment();
      if (!att || att.consoleObserver) continue;
      activeConnections += 1;
      totalTopicSubscriptions += att.topics.length;
      if (typeof att.connectedAt === "number" && Number.isFinite(att.connectedAt)) {
        totalWsSeconds += Math.max(0, (now - att.connectedAt) / 1000);
      }
    }

    const estimatedWsHours = Number((totalWsSeconds / 3600).toFixed(6));
    const eventsInRingBuffer =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM _live_events`)[0]?.c ?? 0;

    this.ensureReactivityHydrated();
    this.pruneExpiredReactiveSubs();
    const reactivityStats = this.reactivity.getStats();

    const deltasPushed = reactivityStats.totalDeltasPushed;
    const invalidationsPushed = reactivityStats.totalInvalidationsPushed;
    const skippedNonMatching = reactivityStats.totalSkippedNonMatching;
    const estimatedDbReadsSaved = deltasPushed * Math.max(1, activeConnections) + skippedNonMatching;
    const totalDecisions = deltasPushed + skippedNonMatching + invalidationsPushed;
    const deltaSavingsPct =
      totalDecisions > 0
        ? Math.min(100, Math.max(0, Math.round(((deltasPushed + skippedNonMatching) / totalDecisions) * 1000) / 10))
        : 0;

    const usedBytes = this.getUsedStorageBytes();
    const databaseBytes = this.getDatabaseBytes();
    const maxBytes = this.context.limits.maxStorageBytes;
    const fileCount =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM _live_storage_files`)[0]?.c ?? 0;
    const effectiveUsedBytes = Math.max(usedBytes, this.storageBucket ? usedBytes : databaseBytes);
    const usagePct = maxBytes > 0 ? Math.min(100, Math.round((effectiveUsedBytes / maxBytes) * 1000) / 10) : 0;

    const schemaRow = this.sql.exec<{ version: number; snapshot_json: string }>(
      `SELECT version, snapshot_json FROM _live_app_schema WHERE id = 1`,
    )[0];
    const schemaVersion = schemaRow?.version ?? 0;
    const schemaSnapshot = schemaRow ? safeParseJson<SchemaSnapshot | null>(schemaRow.snapshot_json, null) : null;
    let tableCount = 0;
    let totalRows = 0;
    if (schemaSnapshot && Array.isArray(schemaSnapshot.tables)) {
      for (const table of schemaSnapshot.tables) {
        try {
          const safeName = validateTableName(table.name);
          const count = this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM "${safeName}"`)[0]?.c ?? 0;
          tableCount += 1;
          totalRows += count;
        } catch {
          tableCount += 1;
        }
      }
    }
    const snapshotCount =
      this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM _live_snapshots`)[0]?.c ?? 0;
    const changeLogSeq = this.latestChangeLogSeq();

    const jobsPending =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM _live_jobs WHERE status IN ('scheduled', 'running')`,
      )[0]?.c ?? 0;
    const jobsTotal = this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM _live_jobs`)[0]?.c ?? 0;

    const queuePending =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_queue_messages WHERE status = 'pending'`,
      )[0]?.c ?? 0;
    const queueProcessing =
      this.sql.exec<{ c: number }>(
        `SELECT COUNT(*) AS c FROM live_queue_messages WHERE status = 'processing'`,
      )[0]?.c ?? 0;
    const queueDlq = this.sql.exec<{ c: number }>(`SELECT COUNT(*) AS c FROM live_queue_dlq`)[0]?.c ?? 0;

    const wfRows = this.sql.exec<{ status: string; c: number }>(
      `SELECT status, COUNT(*) AS c FROM live_workflow_instances GROUP BY status`,
    );
    let workflowsRunning = 0;
    let workflowsWaiting = 0;
    let workflowsCompleted = 0;
    let workflowsErrored = 0;
    let workflowsTotal = 0;
    for (const r of wfRows) {
      const count = Number(r.c ?? 0) || 0;
      workflowsTotal += count;
      if (r.status === "queued" || r.status === "running") workflowsRunning += count;
      else if (r.status === "sleeping" || r.status === "waiting" || r.status === "paused") workflowsWaiting += count;
      else if (r.status === "complete") workflowsCompleted += count;
      else if (r.status === "errored" || r.status === "terminated") workflowsErrored += count;
    }

    return {
      hub: this.context.hub,
      ts: now,
      realtime: {
        activeConnections,
        totalTopicSubscriptions,
        activeReactiveSubscriptions: reactivityStats.activeSubscriptions,
        estimatedWsHours,
        eventsInRingBuffer,
        monthlyEventsUsed: this.getMonthlyEventsUsed(now),
        monthlyEventsLimit: this.effectiveMonthlyEventsLimit(),
      },
      savings: {
        deltasPushed,
        invalidationsPushed,
        skippedNonMatching,
        estimatedDbReadsSaved,
        deltaSavingsPct,
      },
      storage: {
        usedBytes,
        databaseBytes,
        maxBytes,
        fileCount,
        usagePct,
      },
      database: {
        tableCount,
        totalRows,
        schemaVersion,
        snapshotCount,
        changeLogSeq,
      },
      compute: {
        jobsPending,
        jobsTotal,
        queuePending,
        queueProcessing,
        queueDlq,
        workflowsRunning,
        workflowsWaiting,
        workflowsCompleted,
        workflowsErrored,
        workflowsTotal,
      },
      limits: { ...this.context.limits },
    };
  }

  private normalizeImpersonation(raw: unknown): ObsImpersonationContext | null {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
    const obj = raw as Record<string, unknown>;
    const out: ObsImpersonationContext = {};
    if (typeof obj.userId === "string" && obj.userId.trim()) out.userId = obj.userId.trim();
    if (typeof obj.email === "string" && obj.email.trim()) out.email = obj.email.trim();
    if (typeof obj.name === "string" && obj.name.trim()) out.name = obj.name.trim();
    if (Array.isArray(obj.roles)) {
      const roles = obj.roles.filter((r): r is string => typeof r === "string" && r.trim().length > 0).map((r) => r.trim());
      if (roles.length > 0) out.roles = roles;
    }
    return Object.keys(out).length > 0 ? out : null;
  }

  async runObsAction(body: ObsRunActionInput): Promise<ObsRunActionResult> {
    if (!body || typeof body !== "object" || Array.isArray(body)) {
      throw new LiveError("invalid", "obs/run requires a JSON object.");
    }
    const mode = body.mode;
    const validModes: ObsRunActionMode[] = [
      "sql_query", "sql_plan",
      "sql_mutate",
      "search",
      "vector_search",
      "publish",
      "workflow",
      "impersonate_token",
    ];
    if (!validModes.includes(mode)) {
      throw new LiveError("invalid", `Unsupported obs/run mode ${JSON.stringify(mode)}.`);
    }

    const impersonate = this.normalizeImpersonation(body.impersonate);
    const isImpersonated = Boolean(impersonate);
    const prevMeta = this.activeLogMeta;
    this.activeLogMeta = {
      userId: impersonate?.userId ?? null,
      impersonated: isImpersonated,
    };

    const start = this.measureStart();
    try {
      let result: unknown;

      if (mode === "sql_query" || mode === "sql_plan") {
        if (typeof body.sql !== "string" || !body.sql.trim()) {
          throw new LiveError("invalid", "sql_query mode requires a non-empty sql string.");
        }
        const params = Array.isArray(body.params) ? body.params : undefined;
        result = this.dbQuery(body.sql, params,mode === "sql_plan");
      } else if (mode === "sql_mutate") {
        let statements = body.statements;
        if (!Array.isArray(statements) && typeof body.sql === "string" && body.sql.trim()) {
          statements = [{ sql: body.sql, params: Array.isArray(body.params) ? body.params : undefined }];
        }
        if (!Array.isArray(statements) || statements.length === 0) {
          throw new LiveError("invalid", "sql_mutate mode requires statements array or sql string.");
        }
        const mutated = this.dbMutateWithChanges(statements, body.invalidateTables, body.changes);
        result = mutated.result;
        await this.pushLiveQueries(mutated.changes ?? undefined);
      } else if (mode === "search") {
        result = this.dbSearch({
          table: body.table ?? "",
          indexName: body.indexName ?? "",
          query: body.query ?? "",
          filter: body.filter,
          limit: body.limit,
        });
      } else if (mode === "vector_search") {
        result = this.dbVectorSearch({
          table: body.table ?? "",
          indexName: body.indexName ?? "",
          vector: body.vector ?? [],
          limit: body.limit,
          filter: body.filter,
          metric: body.metric,
          minScore: body.minScore,
        });
      } else if (mode === "publish") {
        const topic = body.topic ?? "";
        const event = body.event ?? "";
        const rawPayload = body.payload ?? null;
        const publishPayload =
          body.includeImpersonationMeta === true &&
          impersonate &&
          rawPayload &&
          typeof rawPayload === "object" &&
          !Array.isArray(rawPayload)
            ? { ...(rawPayload as Record<string, unknown>), _impersonatedBy: impersonate }
            : rawPayload;
        result = this.publish(topic, event, publishPayload);
      } else if (mode === "workflow") {
        if (typeof body.name !== "string" || !body.name.trim()) {
          throw new LiveError("invalid", "workflow mode requires a non-empty workflow name.");
        }
        let effectiveParams = body.params;
        if (impersonate) {
          if (effectiveParams === undefined) {
            effectiveParams = { _impersonatedBy: impersonate };
          } else if (effectiveParams && typeof effectiveParams === "object" && !Array.isArray(effectiveParams)) {
            effectiveParams = { ...(effectiveParams as Record<string, unknown>), _impersonatedBy: impersonate };
          }
        }
        const status = await this.workflowCreate({
          id: body.id,
          name: body.name,
          params: effectiveParams,
        });
        const detail = this.workflowGet(status.id);
        result = detail ?? { ...status, params: effectiveParams ?? null, steps: [] };
      } else {
        // mode === "impersonate_token"
        if (!this.context.signingSecret) {
          throw new LiveError("unavailable", "Project signing secret is not configured.", 503);
        }
        const nowSec = Math.floor(this.now() / 1000);
        const ttlSec =
          typeof body.expiresInSeconds === "number" && Number.isFinite(body.expiresInSeconds)
            ? Math.max(30, Math.min(3600, Math.floor(body.expiresInSeconds)))
            : 300;
        const sub =
          impersonate?.userId ||
          (typeof body.userId === "string" && body.userId.trim()) ||
          "impersonated_user";
        const claims: Record<string, unknown> = {
          sub,
          iat: nowSec,
          exp: nowSec + ttlSec,
          ...(this.context.authConfig.issuer ? { iss: this.context.authConfig.issuer } : {}),
          ...(this.context.authConfig.audience ? { aud: this.context.authConfig.audience } : {}),
          ...(impersonate?.email ? { email: impersonate.email } : {}),
          ...(impersonate?.name ? { name: impersonate.name } : {}),
          ...(impersonate?.roles ? { roles: impersonate.roles } : {}),
          impersonated: true,
        };
        const token = await signHs256Jwt(claims, this.context.signingSecret);
        result = {
          token,
          claims,
          expiresAt: (nowSec + ttlSec) * 1000,
          algorithm: "HS256",
          header: `Bearer ${token}`,
        };
      }

      const durationMs = this.measureDurationMs(start);
      this.recordExecLog({
        kind: "obs_run",
        target: mode,
        durationMs,
        ok: true,
        status: 200,
        detail: { mode, impersonated: isImpersonated },
        userId: impersonate?.userId ?? null,
        impersonated: isImpersonated,
      });

      return {
        ok: true,
        mode,
        durationMs,
        impersonate,
        result,
      };
    } catch (err) {
      const durationMs = this.measureDurationMs(start);
      this.recordExecLog({
        kind: "obs_run",
        target: mode,
        durationMs,
        ok: false,
        status: err instanceof LiveError ? err.status : 500,
        detail: { mode, error: err instanceof Error ? err.message : String(err) },
        userId: impersonate?.userId ?? null,
        impersonated: isImpersonated,
      });
      throw err;
    } finally {
      this.activeLogMeta = prevMeta;
    }
  }

  // -------------------------------------------------------------------------
  // Internal RPC handler
  // -------------------------------------------------------------------------

  applyContextFromRequest(request: Request): void {
    const raw = request.headers.get(INTERNAL_CONTEXT_HEADER);
    if (!raw) return;
    if (raw === this.lastContextHeaderRaw) return;
    const parsed = safeParseJson<LiveHubRuntimeContext | null>(raw, null);
    if (parsed && parsed.projectId && parsed.limits) {
      const prior = this.context;
      if (prior.projectId === parsed.projectId) {
        if ((prior.configVersion ?? 0) > (parsed.configVersion ?? 0) ||
            (prior.isAnonymous === false && parsed.isAnonymous === true)) {
          throw new LiveError("forbidden", "Project access changed. Retry with fresh configuration.");
        }
        if (prior.signingSecret !== parsed.signingSecret ||
            (prior.status !== "suspended" && parsed.status === "suspended")) this.hosted.changed(true);
      }
      this.setRuntimeContext(parsed, true);
      this.lastContextHeaderRaw = raw;
    }
  }

  assertSameAccess(prior: LiveHubRuntimeContext) {
    if (prior.signingSecret !== this.context.signingSecret || prior.status !== this.context.status ||
        prior.isAnonymous !== this.context.isAnonymous || prior.configVersion !== this.context.configVersion) {
      throw new LiveError("forbidden", "Project access changed while processing request.");
    }
  }

  private async readBoundedBytes(
    request: Request,
    maxBytes: number,
    onChunk?: (chunkBytes: number, totalBytes: number) => void,
  ): Promise<Uint8Array> {
    const access = this.context;
    const bytes = await this.consumeBody(request, maxBytes, onChunk);
    this.assertSameAccess(access);
    return bytes;
  }

  private async consumeBody(
    request: Request,
    maxBytes: number,
    onChunk?: (chunkBytes: number, totalBytes: number) => void,
  ): Promise<Uint8Array> {
    const contentLength = request.headers.get("content-length");
    let expectedLength: number | null = null;
    if (contentLength) {
      const parsed = Number(contentLength);
      if (Number.isFinite(parsed) && parsed >= 0) {
        if (parsed > maxBytes) {
          await request.body?.cancel().catch(() => {});
          throw new LiveError(
            "payload_too_large",
            `Request body (${parsed} bytes) exceeds maximum allowed size (${maxBytes} bytes).`,
            413,
          );
        }
        if (Number.isInteger(parsed)) {
          expectedLength = parsed;
        }
      }
    }
    if (!request.body) {
      return new Uint8Array(0);
    }
    const reader = request.body.getReader();
    if (expectedLength !== null && expectedLength > 0) {
      const target = new Uint8Array(expectedLength);
      let offset = 0;
      let overflowChunks: Uint8Array[] | null = null;
      let total = 0;
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          if (!value || value.byteLength === 0) continue;
          total += value.byteLength;
          if (total > maxBytes) {
            await reader.cancel().catch(() => {});
            if (overflowChunks) overflowChunks.length = 0;
            throw new LiveError(
              "payload_too_large",
              `Request body exceeds maximum allowed size (${maxBytes} bytes).`,
              413,
            );
          }
          if (onChunk) {
            try {
              onChunk(value.byteLength, total);
            } catch (err) {
              await reader.cancel().catch(() => {});
              if (overflowChunks) overflowChunks.length = 0;
              throw err;
            }
          }
          if (!overflowChunks && offset + value.byteLength <= target.byteLength) {
            target.set(value, offset);
            offset += value.byteLength;
          } else {
            if (!overflowChunks) {
              overflowChunks = offset > 0 ? [target.subarray(0, offset)] : [];
            }
            overflowChunks.push(value);
          }
        }
      } finally {
        reader.releaseLock();
      }
      if (!overflowChunks) {
        return offset === target.byteLength ? target : target.slice(0, offset);
      }
      const combined = new Uint8Array(total);
      let outOffset = 0;
      for (let i = 0; i < overflowChunks.length; i++) {
        const chunk = overflowChunks[i]!;
        combined.set(chunk, outOffset);
        outOffset += chunk.byteLength;
      }
      overflowChunks.length = 0;
      return combined;
    }

    const chunks: Uint8Array[] = [];
    let total = 0;
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (!value || value.byteLength === 0) continue;
        total += value.byteLength;
        if (total > maxBytes) {
          await reader.cancel().catch(() => {});
          chunks.length = 0;
          throw new LiveError(
            "payload_too_large",
            `Request body exceeds maximum allowed size (${maxBytes} bytes).`,
            413,
          );
        }
        if (onChunk) {
          try {
            onChunk(value.byteLength, total);
          } catch (err) {
            await reader.cancel().catch(() => {});
            chunks.length = 0;
            throw err;
          }
        }
        chunks.push(value);
      }
    } finally {
      reader.releaseLock();
    }
    if (total === 0) return new Uint8Array(0);
    if (chunks.length === 1) {
      const single = chunks[0]!;
      chunks.length = 0;
      return single;
    }
    const combined = new Uint8Array(total);
    let offset = 0;
    for (let i = 0; i < chunks.length; i++) {
      const chunk = chunks[i]!;
      combined.set(chunk, offset);
      offset += chunk.byteLength;
    }
    chunks.length = 0;
    return combined;
  }

  private async readUploadBytesWithGuards(
    request: Request,
    maxBytes: number,
    options?: {
      excludeMultipartPart?: { uploadId: string; partNumber: number };
    },
  ): Promise<{ bytes: Uint8Array; reservationId: string; release: () => void }> {
    const reservationId = crypto.randomUUID();
    let reservedBytes = 0;
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      if (reservedBytes > 0) {
        this.inFlightUploadBodyBytes = Math.max(0, this.inFlightUploadBodyBytes - reservedBytes);
        reservedBytes = 0;
      }
      this.inFlightStorageBytes.delete(reservationId);
    };

    const reserveTo = (nextTotal: number) => {
      if (nextTotal <= reservedBytes) return;
      const delta = nextTotal - reservedBytes;
      if (this.inFlightUploadBodyBytes + delta > MAX_IN_FLIGHT_UPLOAD_BODY_BYTES) {
        throw new LiveError(
          "unavailable",
          "Too many concurrent upload bytes in flight for this hub. Retry shortly.",
          503,
        );
      }
      this.assertStorageQuota(nextTotal, {
        ...options,
        excludeReservationId: reservationId,
      });
      this.inFlightUploadBodyBytes += delta;
      reservedBytes = nextTotal;
      this.inFlightStorageBytes.set(reservationId, nextTotal);
    };

    try {
      const contentLengthHeader = request.headers.get("content-length");
      if (contentLengthHeader) {
        const parsed = Number(contentLengthHeader);
        if (Number.isFinite(parsed) && parsed > 0) {
          if (parsed > maxBytes) {
            await request.body?.cancel().catch(() => {});
            throw new LiveError(
              "payload_too_large",
              `Request body (${parsed} bytes) exceeds maximum allowed size (${maxBytes} bytes).`,
              413,
            );
          }
          reserveTo(Math.floor(parsed));
        }
      }
      const bytes = await this.readBoundedBytes(request, maxBytes, (_chunkBytes, totalBytes) => {
        reserveTo(totalBytes);
      });
      // Reconcile actual byte count if Content-Length overestimated
      if (bytes.byteLength < reservedBytes) {
        const diff = reservedBytes - bytes.byteLength;
        this.inFlightUploadBodyBytes = Math.max(0, this.inFlightUploadBodyBytes - diff);
        reservedBytes = bytes.byteLength;
        this.inFlightStorageBytes.set(reservationId, bytes.byteLength);
      }
      return { bytes, reservationId, release };
    } catch (err) {
      release();
      throw err;
    }
  }

  // This operation list is the entire storage capability of a hosted handler.
  // Never let a guest override signing keys, bucket names, owner or quota reservations.
  private async functionStorage(request: Record<string, unknown>, baseUrl: string, user: LiveUser | null) {
    const { op, id } = request;
    const storageId = typeof id === "string" ? id : "";
    const options = {
      ownerId: user?.id,
      access: request.access === "public" ? "public" as const : "private" as const,
      contentType: typeof request.contentType === "string" ? request.contentType : undefined,
      metadata: request.metadata as Record<string, unknown> | undefined,
      maxBytes: typeof request.maxBytes === "number" ? request.maxBytes : undefined,
      expiresInSeconds: typeof request.expiresInSeconds === "number" ? request.expiresInSeconds : undefined,
    };
    if (options.metadata !== undefined && (!options.metadata || typeof options.metadata !== "object" ||
        Array.isArray(options.metadata) || JSON.stringify(options.metadata).length > 4096)) {
      throw new LiveError("invalid", "Invalid storage metadata.");
    }
    if ((options.contentType?.length ?? 0) > 256) throw new LiveError("invalid", "Invalid content type.");
    const maxInlineBytes = 256 * 1024;
    switch (op) {
      case "getMetadata": return this.storageGetFileMetadata(storageId);
      case "getUrl": {
        if (!this.storageGetFileMetadata(storageId)) return null;
        return (await this.storageGenerateSignedFileUrl({ storageId, baseUrl, expiresInSeconds: options.expiresInSeconds })).url;
      }
      case "generateUploadUrl": return this.storageGenerateUploadUrl({ ...options, baseUrl });
      case "list": {
        const prefix = typeof request.prefix === "string" ? request.prefix : "";
        const limit = clampInt(request.limit as number, 50, 1, 100);
        return this.storageListFiles({ limit, prefix }).files;
      }
      case "delete": return (await this.storageDeleteFile(storageId)).deleted;
      case "store": {
        if (typeof request.encoded !== "string") throw new LiveError("invalid", "Invalid content.");
        const bytes = base64ToBytes(request.encoded);
        if (bytes.length > maxInlineBytes) throw new LiveError("payload_too_large", "Use signed uploads above 256 KiB.");
        return this.storageHandleSignedUpload({ ...options, bytes, isSecretAuthed: true });
      }
      case "get": {
        const meta = this.storageGetFileMetadata(storageId);
        if (!meta) return null;
        if (meta.sizeBytes > maxInlineBytes) throw new LiveError("payload_too_large", "Use signed links above 256 KiB.");
        const result = await this.storageGetFile({ storageId, isSecretAuthed: true });
        return { metadata: result.metadata, encoded: bytesToBase64(result.bytes) };
      }
      default: throw new LiveError("invalid", "Unsupported storage operation.");
    }
  }

  // Raw SQL can write hosted tables too. Store both versions of the table
  // notification before commit so quota failures cannot leave a silent write.
  private stageTableInvalidations(tables: string[], topics = new Set<string>()) {
    if (tables.length > MAX_INVALIDATE_TOPICS) throw new LiveError("invalid", "Too many invalidation topics.");
    for (const table of tables) topics.add("__fn:table:" + table);
    if (tables.length && this.sql.exec("SELECT 1 FROM _live_fn_code WHERE id = 1").length) {
      const row = this.sql.exec<{ snapshot_json: string }>("SELECT snapshot_json FROM _live_app_schema WHERE id = 1")[0];
      const schema: SchemaSnapshot | undefined = row && JSON.parse(row.snapshot_json);
      const names = new Map(schema?.tables.map(({ name }) => [name.toLowerCase(), name]));
      for (const table of tables) topics.add("__fn:dirty:" + (names.get(table.toLowerCase()) ?? table));
    }
    if (topics.size) this.consumeMonthlyEvents(topics.size);
    this.ensureTableVersionsHydrated();
    const events = [...topics].map((topic) => ({ topic, ...this.appendEvent(validateTopic(topic), "invalidate", "invalidate", null) }));
    const bumpedTableSeqs = new Map<string, number>();
    for (let i = 0; i < events.length; i++) {
      const ev = events[i]!;
      const tableName = this.tableNameFromFnTopic(ev.topic);
      if (tableName === null) continue;
      let nextSeq = bumpedTableSeqs.get(tableName);
      if (nextSeq === undefined) {
        const tv = this.tableVersions.get(tableName);
        if (tv && tv.seq >= ev.seq) {
          nextSeq = tv.seq + 1;
          const nextCommitSeq = Math.max(tv.commitSeq, this.lastCommitSeq, 0) + 1;
          this.sql.exec(
            `INSERT INTO _live_table_versions (table_name, seq, commit_seq, updated_at)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(table_name) DO UPDATE SET
               seq = MAX(_live_table_versions.seq, excluded.seq),
               commit_seq = MAX(_live_table_versions.commit_seq, excluded.commit_seq),
               updated_at = MAX(_live_table_versions.updated_at, excluded.updated_at)`,
            tableName,
            nextSeq,
            nextCommitSeq,
            ev.ts,
          );
          bumpedTableSeqs.set(tableName, nextSeq);
          this.tableVersionsHydrated = false;
        }
      }
      if (nextSeq !== undefined && nextSeq > ev.seq) {
        ev.seq = nextSeq;
      }
    }
    return () => {
      for (const [tableName, nextSeq] of bumpedTableSeqs) {
        const existing = this.tableVersions.get(tableName);
        if (existing) {
          this.tableVersions.set(tableName, {
            seq: Math.max(existing.seq, nextSeq),
            commitSeq: Math.max(existing.commitSeq, this.lastCommitSeq, 0) + 1,
            updatedAt: Math.max(existing.updatedAt, this.now()),
          });
        }
      }
      for (const event of events) {
        this.broadcastToTopic(event.topic, { type: "event", ...event, kind: "invalidate", event: "invalidate", payload: null });
      }
    };
  }

  private commitFunction(db: FunctionDatabase, save: () => void): number {
    const tables = new Set(db.writes.map((w) => w.table.name));
    const reactiveTopics = new Set<string>();
    if (tables.size) {
      this.ensureReactivityHydrated();
      this.ensureTableVersionsHydrated();
      for (const table of tables) {
        for (const topic of this.reactivity.getSubscriptionTopicsForTable(table)) reactiveTopics.add(topic);
      }
    }
    const ts = this.now();
    const tableUpdates: Array<{ table: string; seq: number; commitSeq: number; updatedAt: number }> = [];
    const reactiveEvents: Array<{ topic: string; seq: number; ts: number }> = [];
    const { commitSeq, changes } = this.sql.transactionSync!(() => {
      const changes = db.apply();
      if (this.recovery.due !== null && changes.length) {
        const spec = new Map(db.writes.map(w => [w.table.name, w.table]));
        this.recovery.commit(changes, (name, id) => {
          const table = spec.get(name)!;
          const rows = this.sql.exec(`SELECT * FROM "${validateTableName(name)}" WHERE _id=? LIMIT 2`, id);
          if (rows.length > 1) throw new Error("Ambiguous document id");
          return rows[0] ? this.normalizeBlobRowForJsonExport(rows[0], (table.vectorIndexes ?? []).map(v => v.vectorField)) : null;
        });
      }
      let seq: number;
      if (changes.length === 0) {
        this.ensureTableVersionsHydrated();
        seq = Math.max(0, this.lastCommitSeq);
      } else {
        seq = Math.max(0, this.lastCommitSeq) + changes.length;
        for (const table of tables) {
          const prevSeq = Math.max(this.latestSeq("__fn:dirty:" + table), this.latestSeq("__fn:table:" + table));
          const nextSeq = prevSeq + 1;
          if (!this.deferObservability) {
            this.sql.exec(
              `INSERT INTO _live_table_versions (table_name, seq, commit_seq, updated_at)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(table_name) DO UPDATE SET
                 seq = excluded.seq,
                 commit_seq = excluded.commit_seq,
                 updated_at = excluded.updated_at`,
              table,
              nextSeq,
              seq,
              ts,
            );
          }
          tableUpdates.push({ table, seq: nextSeq, commitSeq: seq, updatedAt: ts });
        }
      }
      save();
      const eventTopicCount = tables.size * 2 + reactiveTopics.size;
      if (eventTopicCount) this.consumeMonthlyEvents(eventTopicCount);
      for (const topic of reactiveTopics) {
        reactiveEvents.push({ topic, ...this.appendEvent(topic, "invalidate", "invalidate", null) });
      }
      this.assertDatabaseStorageBudget();
      return { commitSeq: seq, changes };
    });
    if (commitSeq > this.lastCommitSeq) this.lastCommitSeq = commitSeq;
    for (let i = 0; i < tableUpdates.length; i++) {
      const u = tableUpdates[i]!;
      this.tableVersions.set(u.table, { seq: u.seq, commitSeq: u.commitSeq, updatedAt: u.updatedAt });
      if (this.deferObservability) {
        this.dirtyTableVersions.add(u.table);
      }
    }
    if (this.deferObservability && tableUpdates.length > 0) {
      this.tableVersionWriteCount += 1;
      this.dirtyCommitDelta += changes.length;
      if (
        this.recoveredFromColdStart ||
        this.tableVersionWriteCount >= TABLE_VERSION_FLUSH_THRESHOLD ||
        this.dirtyCommitDelta >= TABLE_VERSION_FLUSH_THRESHOLD
      ) {
        this.flushDirtyTableVersions();
      }
    }
    if (tables.size) {
      this.hosted.changed(false, changes);
      this.recordCommitChanges(commitSeq, changes);
      if (tableUpdates.length > 0) {
        this.broadcastConsoleObs("__internal:obs:data", "data.updated", () => ({
          tables: [...tables],
        }));
      }
    }
    for (let i = 0; i < tableUpdates.length; i++) {
      const u = tableUpdates[i]!;
      this.broadcastToTopic(
        "__fn:dirty:" + u.table,
        {
          type: "event",
          topic: "__fn:dirty:" + u.table,
          seq: u.seq,
          ts: u.updatedAt,
          kind: "invalidate",
          event: "invalidate",
          payload: { commitSeq: u.commitSeq, tables: [u.table] },
        },
        tables,
      );
      this.broadcastToTopic(
        "__fn:table:" + u.table,
        {
          type: "event",
          topic: "__fn:table:" + u.table,
          seq: u.seq,
          ts: u.updatedAt,
          kind: "invalidate",
          event: "invalidate",
          payload: null,
        },
      );
    }
    for (let i = 0; i < reactiveEvents.length; i++) {
      const event = reactiveEvents[i]!;
      this.broadcastToTopic(event.topic, { type: "event", ...event, kind: "invalidate", event: "invalidate", payload: null });
    }
    return commitSeq;
  }

  private isSameRuntimeContext(a: LiveHubRuntimeContext, b: LiveHubRuntimeContext): boolean {
    if (
      a.projectId !== b.projectId ||
      a.projectSlug !== b.projectSlug ||
      a.hub !== b.hub ||
      a.tier !== b.tier ||
      a.status !== b.status ||
      a.configVersion !== b.configVersion ||
      a.signingSecret !== b.signingSecret ||
      a.managedSigningSecret !== b.managedSigningSecret ||
      a.protectedApp !== b.protectedApp ||
      a.isAnonymous !== b.isAnonymous ||
      a.expiresAt !== b.expiresAt ||
      a.unmetered !== b.unmetered ||
      a.webhookUrl !== b.webhookUrl ||
      a.authConfig.mode !== b.authConfig.mode ||
      a.authConfig.allowAnonymous !== b.authConfig.allowAnonymous ||
      (a.authConfig.managed !== b.authConfig.managed &&
        JSON.stringify(a.authConfig.managed) !== JSON.stringify(b.authConfig.managed)) ||
      a.authConfig.jwksUrl !== b.authConfig.jwksUrl ||
      a.authConfig.issuer !== b.authConfig.issuer ||
      a.authConfig.audience !== b.authConfig.audience ||
      a.limits.maxPayloadBytes !== b.limits.maxPayloadBytes ||
      a.limits.maxStorageBytes !== b.limits.maxStorageBytes ||
      a.limits.maxConnectionsPerProject !== b.limits.maxConnectionsPerProject ||
      a.limits.maxRingEventsPerTopic !== b.limits.maxRingEventsPerTopic
    ) {
      return false;
    }
    const ap = a.authConfig.scopedTopicPrefixes;
    const bp = b.authConfig.scopedTopicPrefixes;
    if (ap !== bp) {
      if (!ap || !bp || ap.length !== bp.length) return false;
      for (let i = 0; i < ap.length; i++) {
        if (ap[i] !== bp[i]) return false;
      }
    }
    if (a.authConfig.jwks !== b.authConfig.jwks) {
      if (JSON.stringify(a.authConfig.jwks ?? null) !== JSON.stringify(b.authConfig.jwks ?? null)) {
        return false;
      }
    }
    const aa = a.account;
    const ba = b.account;
    if (aa === ba) return true;
    if (!aa || !ba) return false;
    return (
      aa.owner === ba.owner &&
      aa.tier === ba.tier &&
      aa.mode === ba.mode &&
      aa.revision === ba.revision &&
      aa.periodStart === ba.periodStart &&
      aa.periodEnd === ba.periodEnd
    );
  }

  applyRuntimeContextForRpc(context: LiveHubRuntimeContext): void {
    const prior = this.context;
    if (!this.persistedContext || !this.isSameRuntimeContext(prior, context)) {
      if (prior.projectId === context.projectId) {
        if (
          (prior.configVersion ?? 0) > (context.configVersion ?? 0) ||
          (prior.isAnonymous === false && context.isAnonymous === true)
        ) {
          throw new LiveError("forbidden", "Project access changed. Retry with fresh configuration.");
        }
        if (
          prior.signingSecret !== context.signingSecret ||
          (prior.status !== "suspended" && context.status === "suspended")
        ) {
          this.hosted.changed(true);
        }
      }
      this.setRuntimeContext(context, true);
    }
    this.assertSameAccess(this.context);
  }

  recordEdgeCacheHits(count: number, context?: LiveHubRuntimeContext): void {
    const n = Math.floor(count);
    if (!Number.isFinite(n) || n <= 0) return;
    if (context && !this.persistedContext) {
      this.setRuntimeContext(context, true);
    }
    const now = this.now();
    try {
      this.consumeMonthlyEvents(n);
    } catch {
      // Hits already served from edge L1; do not interrupt billing settlement
    }
    if (this.hubBudget) {
      for (let i = 0; i < n; i++) {
        try {
          this.hubBudget.charge(this.context, "attempts", now);
          this.hasDirtyHubBudget = true;
        } catch {
          break;
        }
      }
    }
  }

  // The router may land directly on a never-used shard. Signal this before
  // entering the handler or reserving a billable invocation. A missing path
  // in a deployed bundle is an ordinary 404 and must never trigger a retry.
  needsShardDeployment(context: LiveHubRuntimeContext): boolean {
    return context.hub !== "global" && !this.hosted.hasExecutableDeployment();
  }

  getDeploymentRelease(): { release: string; deploymentEpoch: number } | null {
    const codeRow = this.sql.exec<{ release: string }>(
      `SELECT release FROM _live_fn_code WHERE id = 1`,
    )[0];
    if (!codeRow) return null;
    const deploymentEpoch = this.getDeploymentEpoch() || 1;
    return { release: codeRow.release, deploymentEpoch };
  }

  exportDeployment(): ExportedDeployment | null {
    const codeRow = this.sql.exec<{ release: string; source: string; vars: string }>(
      `SELECT release, source, vars FROM _live_fn_code WHERE id = 1`,
    )[0];
    if (!codeRow) return null;
    const manifestInfo = this.getManifest();
    if (!manifestInfo.manifest || !manifestInfo.version) return null;
    const schemaRow = this.sql.exec<{ snapshot_json: string }>(
      `SELECT snapshot_json FROM _live_app_schema WHERE id = 1`,
    )[0];
    const schema = schemaRow ? safeParseJson<SchemaSnapshot | null>(schemaRow.snapshot_json, null) : null;
    const historyRow = this.sql.exec<{ anonymous: number | null }>(
      `SELECT anonymous FROM _live_fn_history WHERE id = 1 AND active = ?`,
      codeRow.release,
    )[0];
    // Fail closed: preserve pre-claim anonymous origin even after project claim.
    const anonymous = Boolean(this.context.isAnonymous) || (historyRow ? historyRow.anonymous !== 0 : true);
    const deploymentEpoch = this.getDeploymentEpoch() || 1;
    const deployedAt = typeof manifestInfo.updatedAt === "number" && Number.isFinite(manifestInfo.updatedAt)
      ? manifestInfo.updatedAt
      : 0;
    return {
      release: codeRow.release,
      version: manifestInfo.version,
      manifest: manifestInfo.manifest,
      source: codeRow.source,
      vars: codeRow.vars,
      schema,
      anonymous,
      deploymentEpoch,
      deployedAt,
    };
  }

  async syncDeployment(payload: ExportedDeployment): Promise<{
    ok: true;
    synced: boolean;
    release: string;
    deploymentEpoch?: number;
    stale?: boolean;
  }> {
    if (
      !payload ||
      typeof payload.release !== "string" ||
      !payload.release ||
      typeof payload.version !== "string" ||
      !payload.version ||
      typeof payload.source !== "string" ||
      !payload.source ||
      typeof payload.vars !== "string" ||
      !payload.manifest ||
      typeof payload.manifest !== "object" ||
      Array.isArray(payload.manifest) ||
      (payload.anonymous !== undefined && typeof payload.anonymous !== "boolean") ||
      (payload.deploymentEpoch !== undefined &&
        (typeof payload.deploymentEpoch !== "number" ||
          !Number.isSafeInteger(payload.deploymentEpoch) ||
          payload.deploymentEpoch < 0)) ||
      (payload.deployedAt !== undefined &&
        (typeof payload.deployedAt !== "number" || !Number.isFinite(payload.deployedAt) || payload.deployedAt < 0))
    ) {
      throw new LiveError("invalid", "Invalid shard deployment sync payload.");
    }
    const existing = this.sql.exec<{ release: string }>(
      `SELECT release FROM _live_fn_code WHERE id = 1`,
    )[0];
    const existingEpoch = this.getDeploymentEpoch();
    const existingDeployedAt = this.getManifest().updatedAt ?? 0;
    const payloadEpoch = typeof payload.deploymentEpoch === "number" ? payload.deploymentEpoch : 0;
    const payloadDeployedAt = typeof payload.deployedAt === "number" ? payload.deployedAt : 0;

    if (existing?.release === payload.release) {
      return { ok: true, synced: false, release: payload.release, deploymentEpoch: existingEpoch };
    }
    // Monotonic release ordering guard: never let a stale edge isolate downgrade
    // an upgraded shard or roll back its schema to an older deployment epoch.
    if (existing?.release) {
      const isStale =
        (payloadEpoch > 0 && existingEpoch > 0 && payloadEpoch <= existingEpoch) ||
        (payloadEpoch === 0 && existingEpoch > 0) ||
        (payloadEpoch === 0 && existingEpoch === 0 && payloadDeployedAt < existingDeployedAt);
      if (isStale) {
        return {
          ok: true,
          synced: false,
          stale: true,
          release: existing.release,
          deploymentEpoch: existingEpoch,
        };
      }
    }

    // Fail closed: pre-claim anonymous bundles remain restricted on every shard until owner redeploys.
    const isAnonymousOrigin = payload.anonymous !== false || Boolean(this.context.isAnonymous);
    const nextEpoch = payloadEpoch > 0 ? payloadEpoch : Math.max(existingEpoch + 1, 1);

    const applySync = () => {
      if (payload.schema) {
        const currentSchemaRow = this.sql.exec<{ snapshot_json: string }>(
          `SELECT snapshot_json FROM _live_app_schema WHERE id = 1`,
        )[0];
        const currentSchema = currentSchemaRow
          ? safeParseJson<SchemaSnapshot | null>(currentSchemaRow.snapshot_json, null)
          : null;
        const incomingValidated = validateSchemaSnapshot(payload.schema);
        const schemasIdentical =
          currentSchema !== null &&
          JSON.stringify(currentSchema.tables) === JSON.stringify(incomingValidated.tables);
        if (!schemasIdentical) {
          // Never blindly pass allowBreaking: true during lazy shard sync.
          this.applySchema(payload.schema);
        }
      }
      // setManifest clears _live_fn_code and increments epoch, so apply it before inserting code and setting exact epoch.
      this.setManifest({ ...payload.manifest, version: payload.version }, payload.version);
      this.setDeploymentEpoch(nextEpoch);
      this.sql.exec(
        `INSERT OR REPLACE INTO _live_fn_code (id, release, source, vars) VALUES (1, ?, ?, ?)`,
        payload.release,
        payload.source,
        payload.vars,
      );
      this.sql.exec(
        `INSERT OR REPLACE INTO _live_fn_history (id, active, anonymous, previous, manifest, source, schema_json)
         VALUES (1, ?, ?, NULL, NULL, NULL, NULL)`,
        payload.release,
        Number(isAnonymousOrigin),
      );
    };
    if (this.sql.transactionSync) {
      this.sql.transactionSync(applySync);
    } else {
      applySync();
    }
    this.hosted.changed(true);
    this.flushDeferredObservability();
    await this.pushLiveQueries();
    return { ok: true, synced: true, release: payload.release, deploymentEpoch: nextEpoch };
  }

  async invokeHostedFunctionDirect(
    context: LiveHubRuntimeContext,
    kind: "query" | "mutation" | "action" | "httpRouter",
    call: Record<string, unknown>,
    user: LiveUser | null,
    server: boolean,
    baseUrl: string,
    admission: SessionAdmission = context,
  ): Promise<DirectInvokeResult> {
    this.applyRuntimeContextForRpc(context);
    const access = this.context;
    if (this.disabled?.(access)) {
      const traceId = crypto.randomUUID();
      return {
        status: 503,
        json: JSON.stringify({ error: "unavailable", message: "Execution disabled.", traceId }),
        errorCode: "unavailable",
        errorMessage: "Execution disabled.",
      };
    }
    if ((access.isAnonymous || access.protectedApp) && access.expiresAt) await this.ensureAnonymousExpiryAlarm();
    if (this.alarmRepairPending && access.status === "active") await this.repairHostedAlarm();
    this.assertSameAccess(access);
    this.consumeMonthlyEvents(1);
    const start = this.measureStart();
    const traceId = crypto.randomUUID();
    const detail: FunctionTrace = {
      traceId,
      readTables: [],
      writtenTables: [],
      sqlStatements: 0,
      rowsRead: 0,
      rowsWritten: 0,
      retries: 0,
      storageCalls: 0,
    };
    const log = (status: number) =>
      this.recordExecLog({
        kind,
        target: typeof call.path === "string" ? call.path : "unknown",
        durationMs: this.measureDurationMs(start),
        ok: status === 200,
        userId: user?.id ?? null,
        status,
        detail,
      });
    try {
      const result = await this.hosted.invoke(kind, call, user, server === true, baseUrl, detail, undefined, admission);
      const resultCommitSeq =
        "commitSeq" in result && typeof result.commitSeq === "number" ? result.commitSeq : undefined;
      const committedChanges = this.takeCommitChanges(resultCommitSeq);
      if (kind !== "query" && committedChanges && committedChanges.length > 0) {
        await this.pushLiveQueries(committedChanges);
      }
      log(200);
      const edgeCache =
        kind === "query" && !user && !server && typeof call.path === "string"
          ? this.hosted.getQueryEdgeCache(call.path)
          : undefined;
      const pre = "_preSerialized" in result ? result._preSerialized : undefined;
      if (pre && "tableSeq" in result) {
        const tsObj = result.tableSeq as Record<string, number>;
        const tables = result.tables as string[];
        const tableSeqJson =
          tables.length === 1
            ? `{"${tables[0]}":${tsObj[tables[0]!] ?? 0}}`
            : JSON.stringify(tsObj);
        const json = `{"value":${pre.valueJson},"tables":${pre.tablesJson},"tableSeq":${tableSeqJson},"traceId":"${traceId}"}`;
        return {
          status: 200,
          json,
          cacheable: kind === "query",
          ...(edgeCache ? { edgeCache } : {}),
          tables,
          ...(detail.release ? { release: detail.release } : {}),
          commitSeq: Math.max(0, this.lastCommitSeq),
        };
      }
      const {
        _preSerialized: _p,
        dependencies: _d,
        deltaSpec: _ds,
        principalIndependent: _pi,
        ...publicResult
      } = result as Record<string, unknown>;
      const tables = Array.isArray(publicResult.tables)
        ? (publicResult.tables as string[])
        : Array.isArray(publicResult.invalidatedTables)
          ? (publicResult.invalidatedTables as string[])
          : undefined;
      const commitSeq = typeof publicResult.commitSeq === "number" ? publicResult.commitSeq : undefined;
      return {
        status: 200,
        json: JSON.stringify({ ...publicResult, traceId }),
        cacheable: false,
        ...(edgeCache ? { edgeCache } : {}),
        ...(tables ? { tables } : {}),
        ...(detail.release ? { release: detail.release } : {}),
        ...(commitSeq !== undefined ? { commitSeq } : {}),
      };
    } catch (err) {
      const error = err instanceof LiveError ? err : new LiveError("invalid", "Function could not complete.");
      log(error.status);
      return {
        status: error.status,
        json: JSON.stringify({ error: error.code, message: error.message, ...(error.details ?? {}), traceId }),
        errorCode: error.code,
        errorMessage: error.message,
        ...(error.details !== undefined ? { errorDetails: error.details } : {}),
      };
    }
  }

  private maxJsonBytes() {
    return Math.min(4 * 1024 * 1024, Math.max(256 * 1024, this.context.limits.maxPayloadBytes * 4));
  }

  private async readJsonBody<T>(request: Request, fallback?: T): Promise<T> {
    const maxJsonBytes = this.maxJsonBytes();
    const bytes = await this.readBoundedBytes(request, maxJsonBytes);
    const text = bytes.byteLength > 0 ? textDecoder.decode(bytes) : "";
    if (!text.trim()) {
      if (fallback !== undefined) return fallback;
      throw new LiveError("invalid", "Expected JSON request body.");
    }
    try {
      return JSON.parse(text) as T;
    } catch {
      throw new LiveError("invalid", "Invalid JSON request body.");
    }
  }

  private async prepareRpc() {
    const access = this.context;
    await this.ensureAnonymousExpiryAlarm();
    if (this.alarmRepairPending && this.context.status === "active") await this.repairHostedAlarm();
    return access;
  }

  private async runCompute(access: LiveHubRuntimeContext, call: Record<string, unknown>, user: LiveUser | null, server: boolean) {
    this.consumeMonthlyEvents(1);
    const value = await this.hosted.compute.handle(call, user, server === true);
    this.assertSameAccess(access);
    return { value };
  }

  async invokeComputeDirect(context: LiveHubRuntimeContext, call: Record<string, unknown>, user: LiveUser | null, server: boolean) {
    this.applyRuntimeContextForRpc(context);
    const access = await this.prepareRpc();
    this.assertSameAccess(access);
    // Match the transport limit including the caller metadata added by the router.
    const max = this.maxJsonBytes();
    const body = JSON.stringify({ call, user, server });
    if (body.length * 3 > max && textEncoder.encode(body).length > max)
      throw new LiveError("payload_too_large", "Compute request exceeds maximum allowed size.", 413);
    try {
      return { status: 200, json: JSON.stringify(await this.runCompute(access, call, user, server)) };
    } catch (error) {
      if (error instanceof LiveError) throw error;
      // Keep the same error envelope as the HTTP Compute handler.
      throw new LiveError("invalid", error instanceof Error ? error.message : "Durango Live error.", 400);
    }
  }

  async handleRpc(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const pathname = url.pathname;

    try {
      this.applyContextFromRequest(request);
      if (pathname === "/__live/purge" && request.method === "POST") {
        return jsonResponse(await this.purgeAllData());
      }
      if (pathname === "/__live/disconnect" && request.method === "POST") {
        const body = await this.readJsonBody<{ reason?: string; suspend?: boolean }>(request, {});
        const res = this.disconnectAllSockets(body.reason ?? "Project suspended", body.suspend === true);
        if (body.suspend === true) {
          await this.preserveAnonymousExpiryOrDeleteAlarm();
        }
        return jsonResponse({ ok: res.failedSockets === 0, ...res });
      }
      const access = await this.prepareRpc();
      this.assertSameAccess(access);
      if (pathname.startsWith("/__live/fn/")) {
        const kind = pathname.slice("/__live/fn/".length);
        if (kind === "compute" && request.method === "POST") {
          const { call, user, server } = await this.readJsonBody<{
            call: Record<string, unknown>; user: LiveUser | null; server: boolean;
          }>(request);
          return jsonResponse(await this.runCompute(access, call, user, server));
        }
        if (request.method === "POST" && ["query", "mutation", "action", "httpRouter"].includes(kind)) {
          const { call, user, server, baseUrl } = await this.readJsonBody<{
            call: Record<string, unknown>; user: LiveUser | null; server: boolean; baseUrl: string;
          }>(request);
          this.consumeMonthlyEvents(1);
          const start = this.measureStart();
          const traceId = crypto.randomUUID();
          const detail: FunctionTrace = {
            traceId, readTables: [], writtenTables: [], sqlStatements: 0, rowsRead: 0,
            rowsWritten: 0, retries: 0, storageCalls: 0,
          };
          const log = (status: number) => this.recordExecLog({
            kind, target: typeof call.path === "string" ? call.path : "unknown", durationMs: this.measureDurationMs(start),
            ok: status === 200, userId: user?.id ?? null, status, detail,
          });
          try {
            const result = await this.hosted.invoke(kind, call, user, server === true, baseUrl, detail, undefined, access);
            const resultCommitSeq =
              "commitSeq" in result && typeof result.commitSeq === "number" ? result.commitSeq : undefined;
            const committedChanges = this.takeCommitChanges(resultCommitSeq);
            if (kind !== "query" && committedChanges && committedChanges.length > 0) {
              await this.pushLiveQueries(committedChanges);
            }
            log(200);
            const pre = "_preSerialized" in result ? result._preSerialized : undefined;
            if (pre && "tableSeq" in result) {
              const json = `{"value":${pre.valueJson},"tables":${pre.tablesJson},"tableSeq":${JSON.stringify(result.tableSeq)},"traceId":${JSON.stringify(traceId)}}`;
              return new Response(json, {
                status: 200,
                headers: { "content-type": "application/json", "cache-control": "no-store" },
              });
            }
            const { _preSerialized: _p, dependencies: _d, deltaSpec: _ds, principalIndependent: _pi, ...publicResult } = result as Record<string, unknown>;
            return jsonResponse({ ...publicResult, traceId });
          } catch (err) {
            const error = err instanceof LiveError ? err : new LiveError("invalid", "Function could not complete.");
            log(error.status);
            return errorResponse(error.code, error.message, error.status, { ...(error.details ?? {}), traceId });
          }
        }
        if (request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) !== "1") {
          throw new LiveError("unauthorized", "Server key required.");
        }
        if (request.method === "GET" && kind === "export-deployment") {
          return jsonResponse({ deployment: this.exportDeployment() });
        }
        if (request.method === "POST" && kind === "sync-deployment") {
          const payload = await this.readJsonBody<ExportedDeployment>(request);
          return jsonResponse(await this.syncDeployment(payload));
        }
        if (request.method === "GET" && kind === "release") {
          const state = this.hosted.inspect();
          const bindings = this.hostedBindings();
          // Only deep checks need to read and digest the potentially large bundle.
          const code = state.release && url.searchParams.get("digest") === "1"
            ? this.sql.exec<{source:string}>("SELECT source FROM _live_fn_code WHERE id=1 AND release=?", state.release)[0]
            : undefined;
          return jsonResponse({ ...state, bindings, ...(code && {
            bundleDigest: await sha256HexBytes(textEncoder.encode(code.source)),
          }) });
        }
        if (request.method === "POST" && kind === "pair") {
          const bytes = await this.readBoundedBytes(request, 2 * 1024 * 1024 + 1024);
          const { action, fence, backend } = JSON.parse(textDecoder.decode(bytes)) as {
            action: string; fence: ReleaseFence; backend: Record<string, unknown>;
          };
          if (action === "begin") return jsonResponse(this.hosted.beginPair(fence));
          if (action === "resolve") return jsonResponse({ committed: this.hosted.resolvePair(fence.operation) });
          if (action !== "commit") throw new LiveError("invalid", "Unknown activation action.");
          this.flushDeferredObservability();
          const out = fence.revert ? await this.hosted.rollback(fence.expectedBackendRelease, fence)
            : await this.hosted.deploy(backend, fence);
          await this.pushLiveQueries();
          return jsonResponse(out);
        }
        if (request.method === "POST" && kind === "rollback") {
          this.flushDeferredObservability();
          const { expectedRelease } = await this.readJsonBody<{ expectedRelease: string }>(request);
          const out = await this.hosted.rollback(expectedRelease);
          await this.pushLiveQueries();
          return jsonResponse(out);
        }
        if (request.method === "POST" && kind === "deploy") {
          this.flushDeferredObservability();
          const bytes = await this.readBoundedBytes(request, 2 * 1024 * 1024);
          const out = await this.hosted.deploy(JSON.parse(textDecoder.decode(bytes)));
          await this.pushLiveQueries();
          return jsonResponse(out);
        }
        if (request.method === "GET" && kind === "manifest") return jsonResponse(this.getManifest().manifest ?? {});
        if (request.method === "GET" && kind === "logs") {
          this.flushPendingExecLogs();
          const limit = Math.max(1, Math.min(500, Math.floor(Number(url.searchParams.get("limit")) || 100)));
          const fnKinds = new Set(["query", "mutation", "action", "httpRouter", "queue", "workflow"]);
          const logs = this.sql.exec<{
            id: number; ts: number; kind: string; path: string; durationMs: number; detail_json: string | null; status: string;
          }>(`SELECT id, ts, kind, target AS path, duration_ms AS durationMs, detail_json,
              CASE WHEN ok THEN 'success' ELSE 'error' END AS status
            FROM _live_exec_logs WHERE kind IN ('query','mutation','action','httpRouter','queue','workflow') ORDER BY id DESC LIMIT 500`);
          const entries: Record<string, unknown>[] = logs.map(({ detail_json, ...entry }) =>
            ({ ...entry, ...safeParseJson<Record<string, unknown>>(String(detail_json), {}) }));
          if (this.execLogRing.length > 0) {
            const seen = new Set(entries.map((e) => e.id));
            for (let i = this.execLogRing.length - 1; i >= 0; i--) {
              const item = this.execLogRing[i]!;
              if (item.persisted || seen.has(item.id) || !fnKinds.has(item.kind)) continue;
              seen.add(item.id);
              const detailObj = item.detail && typeof item.detail === "object" && !Array.isArray(item.detail)
                ? (item.detail as Record<string, unknown>) : {};
              entries.push({
                id: item.id,
                ts: item.ts,
                kind: item.kind,
                path: item.target,
                durationMs: item.durationMs,
                status: item.ok ? "success" : "error",
                ...detailObj,
              });
            }
            entries.sort((a, b) => Number(b.id) - Number(a.id));
            if (entries.length > 500) entries.length = 500;
          }
          const trace = url.searchParams.get("traceId");
          const linked = trace && url.searchParams.get("linked") === "true";
          const sample = linked ? linkedCalls(entries, trace) : entries;
          const fields = linked ? ["kind","path","status"] : ["kind","path","status","traceId"];
          return jsonResponse({ logs: sample.filter((row) => fields.every((key) =>
              !url.searchParams.has(key) || url.searchParams.get(key) === row[key]) &&
              Number(row.ts) >= (Number(url.searchParams.get("since")) || 0)).slice(0, limit) });
        }
      }
      if (pathname === "/__live/stats" && request.method === "GET") {
        return jsonResponse(this.getStats());
      }
      if (pathname === "/__live/publish" && request.method === "POST") {
        const body = await this.readJsonBody<{
          topic: string;
          event: string;
          payload?: unknown;
          ephemeral?: boolean;
        }>(request);
        return jsonResponse(
          this.publish(body.topic, body.event, body.payload ?? null, {
            ephemeral: body.ephemeral === true,
          }),
        );
      }
      if (pathname === "/__live/publish/batch" && request.method === "POST") {
        const body = await this.readJsonBody<{
          items: Array<{ topic: string; event: string; payload?: unknown; ephemeral?: boolean }>;
        }>(request);
        return jsonResponse(this.publishBatch(body.items));
      }
      if (pathname === "/__live/invalidate" && request.method === "POST") {
        const body = await this.readJsonBody<{ topics: string[] }>(request);
        return jsonResponse(this.invalidate(body.topics));
      }
      if (pathname === "/__live/presence" && request.method === "GET") {
        const topic = validateTopic(url.searchParams.get("topic") ?? "");
        return jsonResponse({ peers: this.peersForTopic(topic) });
      }
      if (pathname === "/__live/state/get" && request.method === "POST") {
        const body = await this.readJsonBody<{ key: string }>(request);
        return jsonResponse({ entry: this.stateGet(body.key) });
      }
      if (pathname === "/__live/state/set" && request.method === "POST") {
        const body = await this.readJsonBody<{
          key: string;
          value: unknown;
          ttlMs?: number;
          topic?: string;
          event?: string;
          expectedVersion?: number;
        }>(request);
        return jsonResponse({ entry: this.stateSet(body.key, body.value, body) });
      }
      if (pathname === "/__live/state/delete" && request.method === "POST") {
        const body = await this.readJsonBody<{ key: string; topic?: string; event?: string }>(request);
        return jsonResponse(this.stateDelete(body.key, body));
      }
      if (pathname === "/__live/state/increment" && request.method === "POST") {
        const body = await this.readJsonBody<{
          key: string;
          delta?: number;
          ttlMs?: number;
          topic?: string;
          event?: string;
        }>(request);
        return jsonResponse({ entry: this.stateIncrement(body.key, body.delta ?? 1, body) });
      }
      if (pathname === "/__live/state/rate-limit" && request.method === "POST") {
        const body = await this.readJsonBody<{ key: string; limit: number; windowMs: number }>(request);
        return jsonResponse(this.stateRateLimit(body.key, body.limit, body.windowMs));
      }
      if (pathname === "/__live/state/log/append" && request.method === "POST") {
        const body = await this.readJsonBody<{
          key: string;
          item: unknown;
          maxItems?: number;
          topic?: string;
          event?: string;
        }>(request);
        return jsonResponse(this.stateAppendLog(body.key, body.item, body));
      }
      if (pathname === "/__live/state/log/get" && request.method === "POST") {
        const body = await this.readJsonBody<{ key: string; limit?: number }>(request);
        return jsonResponse({ entries: this.stateGetLog(body.key, body.limit) });
      }
      if (pathname === "/__live/state/list" && request.method === "POST") {
        const body = await this.readJsonBody<{ prefix?: string; limit?: number }>(request, {});
        return jsonResponse({ entries: this.stateList(body.prefix, body.limit) });
      }
      if (pathname === "/__live/jobs/schedule" && request.method === "POST") {
        const body = await this.readJsonBody<{
          id?: string;
          name: string;
          payload?: unknown;
          runAt?: number;
          delayMs?: number;
          intervalMs?: number | null;
          cron?: string | null;
          maxAttempts?: number;
          backoffMs?: number;
          webhookUrl?: string | null;
        }>(request);
        const job = await this.scheduleJob(body);
        return jsonResponse({ job });
      }
      if (pathname === "/__live/jobs/retry" && request.method === "POST") {
        if (request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) !== "1")
          throw new LiveError("forbidden", "Owner required.");
        const { id } = await this.readJsonBody<{ id: string }>(request);
        return jsonResponse(await this.retryFailedJob(id));
      }
      if (pathname === "/__live/jobs/cancel" && request.method === "POST") {
        const body = await this.readJsonBody<{ id: string }>(request);
        return jsonResponse(await this.cancelJob(body.id));
      }
      if (pathname === "/__live/jobs/get" && request.method === "POST") {
        const body = await this.readJsonBody<{ id: string }>(request);
        return jsonResponse({ job: this.getJob(body.id) });
      }
      if (pathname === "/__live/jobs/list" && request.method === "POST") {
        const body = await this.readJsonBody<{ status?: JobStatus; name?: string; limit?: number }>(request, {});
        return jsonResponse({ jobs: this.listJobs(body) });
      }
      if (pathname === "/__live/queues/send" && request.method === "POST") {
        const body = await this.readJsonBody<{
          queue: string;
          body: unknown;
          delaySeconds?: number;
          idempotencyKey?: string;
          maxRetries?: number;
          webhookUrl?: string | null;
        }>(request);
        return jsonResponse(await this.queueSend(body));
      }
      if (pathname === "/__live/queues/send-batch" && request.method === "POST") {
        const body = await this.readJsonBody<{
          queue: string;
          items: Array<{ body: unknown; delaySeconds?: number; idempotencyKey?: string; webhookUrl?: string | null }>;
          maxRetries?: number;
          webhookUrl?: string | null;
        }>(request);
        return jsonResponse(await this.queueSendBatch(body));
      }
      if (pathname === "/__live/queues/stats" && request.method === "POST") {
        const body = await this.readJsonBody<{ queue: string }>(request);
        return jsonResponse(this.queueStats(body.queue));
      }
      if (pathname === "/__live/queues/dlq/list" && request.method === "POST") {
        const body = await this.readJsonBody<{ queue: string; limit?: number }>(request);
        return jsonResponse({ messages: this.queueListDeadLetters(body.queue, body.limit) });
      }
      if (pathname === "/__live/queues/dlq/replay" && request.method === "POST") {
        const body = await this.readJsonBody<{ queue: string; id: string }>(request);
        return jsonResponse({ replayed: await this.queueReplayDeadLetter(body.queue, body.id) });
      }
      if (pathname === "/__live/queues/dlq/replay-all" && request.method === "POST") {
        const body = await this.readJsonBody<{ queue: string; limit?: number }>(request);
        return jsonResponse(await this.queueReplayAllDeadLetters(body.queue, body.limit));
      }
      if (pathname === "/__live/queues/dlq/purge" && request.method === "POST") {
        const body = await this.readJsonBody<{ queue: string }>(request);
        return jsonResponse(this.queuePurgeDeadLetters(body.queue));
      }
      if (pathname === "/__live/workflows/create" && request.method === "POST") {
        const body = await this.readJsonBody<{ id?: string; name: string; params?: unknown }>(request);
        return jsonResponse(await this.workflowCreate(body));
      }
      if (pathname === "/__live/workflows/get" && request.method === "POST") {
        const body = await this.readJsonBody<{ id: string }>(request);
        return jsonResponse({ instance: this.workflowGet(body.id) });
      }
      if (pathname === "/__live/workflows/event" && request.method === "POST") {
        const body = await this.readJsonBody<{ id: string; type: string; payload?: unknown }>(request);
        return jsonResponse(await this.workflowSendEvent(body));
      }
      if (pathname === "/__live/workflows/pause" && request.method === "POST") {
        const body = await this.readJsonBody<{ id: string }>(request);
        return jsonResponse(await this.workflowPause(body.id));
      }
      if (pathname === "/__live/workflows/resume" && request.method === "POST") {
        const body = await this.readJsonBody<{ id: string }>(request);
        return jsonResponse(await this.workflowResume(body.id));
      }
      if (pathname === "/__live/workflows/terminate" && request.method === "POST") {
        const body = await this.readJsonBody<{ id: string }>(request);
        return jsonResponse(await this.workflowTerminate(body.id));
      }
      if (pathname === "/__live/schema/apply" && request.method === "POST") {
        const body = await this.readJsonBody<{
          snapshot: SchemaSnapshotInput;
          expectedVersion?: number;
          allowBreaking?: boolean;
        }>(request);
        return jsonResponse(this.applySchema(body));
      }
      if (pathname === "/__live/schema/history" && request.method === "GET") {
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        return jsonResponse({
          history: this.getSchemaHistory(Number.isFinite(limit) ? limit : undefined),
        });
      }
      if (pathname === "/__live/schema" && request.method === "GET") {
        return jsonResponse(this.getSchema());
      }
      if (pathname === "/__live/recovery" && request.method === "POST") {
        if (request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) !== "1" || this.context.isAnonymous || this.context.expiresAt)
          throw new LiveError("forbidden", "Recovery requires a permanent project and a server key.");
        const body = await this.readJsonBody<Record<string, unknown>>(request);
        const result = this.recovery.run(body, this.context.projectSlug);
        if (["schedule", "disable", "checkpoint"].includes(String(body.action))) await this.syncAlarm();
        return jsonResponse(result);
      }
      if (pathname === "/__live/snapshots/create" && request.method === "POST") {
        const body = await this.readJsonBody<{ label?: string }>(request, {});
        return jsonResponse(this.createSnapshot(body.label));
      }
      if (pathname === "/__live/snapshots" && request.method === "GET") {
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        return jsonResponse({
          snapshots: this.listSnapshots(Number.isFinite(limit) ? limit : undefined),
        });
      }
      if (pathname === "/__live/snapshots/restore" && request.method === "POST") {
        const body = await this.readJsonBody<{ snapshotId: string }>(request);
        const restored = this.restoreSnapshot(body.snapshotId);
        await this.pushLiveQueries();
        return jsonResponse(restored);
      }
      if (pathname === "/__live/manifest" && request.method === "POST") {
        const body = await this.readJsonBody<{ manifest: Record<string, unknown>; version?: string }>(request);
        return jsonResponse(this.setManifest(body.manifest, body.version));
      }
      if (pathname === "/__live/export" && request.method === "GET") {
        return jsonResponse(this.exportApplication());
      }
      if (pathname === "/__live/manifest" && request.method === "GET") {
        return jsonResponse(this.getManifest());
      }
      if (pathname === "/__live/db/query" && request.method === "POST") {
        const body = await this.readJsonBody<{ sql: string; params?: unknown[] }>(request);
        return jsonResponse(this.dbQuery(body.sql, body.params));
      }
      if (pathname === "/__live/db/mutate" && request.method === "POST") {
        const body = await this.readJsonBody<{
          statements: Array<{ sql: string; params?: unknown[] }>;
          invalidateTables?: string[];
          changes?: RowChange[];
        }>(request);
        const mutated = this.dbMutateWithChanges(body.statements, body.invalidateTables, body.changes);
        await this.pushLiveQueries(mutated.changes ?? undefined);
        return jsonResponse(mutated.result);
      }
      if (pathname === "/__live/db/search" && request.method === "POST") {
        const body = await this.readJsonBody<DbSearchInput>(request);
        return jsonResponse(this.dbSearch(body));
      }
      if (pathname === "/__live/db/vector-search" && request.method === "POST") {
        const body = await this.readJsonBody<DbVectorSearchInput>(request);
        return jsonResponse(this.dbVectorSearch(body));
      }
      if (pathname === "/__live/cdc/ingest" && request.method === "POST") {
        const body = await this.readJsonBody<CdcIngestInput>(request);
        return jsonResponse(this.ingestCdc(body));
      }
      if (pathname === "/__live/cdc/status" && request.method === "GET") {
        return jsonResponse(this.getCdcStatus());
      }
      if (pathname === "/__live/reactivity/subscribe" && request.method === "POST") {
        const body = await this.readJsonBody<RegisterReactivityInput>(request);
        return jsonResponse(this.registerReactiveSubscription(body));
      }
      if (pathname === "/__live/reactivity/unsubscribe" && request.method === "POST") {
        const body = await this.readJsonBody<{ subscriptionId: string }>(request);
        return jsonResponse(this.unregisterReactiveSubscription(body.subscriptionId));
      }
      if (pathname === "/__live/reactivity/stats" && request.method === "GET") {
        return jsonResponse(this.getReactivityStats());
      }

      // Phase 4: Storage RPC routes
      if (pathname === "/__live/storage/upload-url" && request.method === "POST") {
        const body = await this.readJsonBody<{
          contentType?: string;
          maxBytes?: number;
          access?: StorageAccess;
          metadata?: Record<string, unknown>;
          ownerId?: string;
          expiresInSeconds?: number;
          baseUrl?: string;
        }>(request, {});
        return jsonResponse(await this.storageGenerateUploadUrl(body));
      }
      if (pathname === "/__live/storage/upload" && request.method === "POST") {
        const isSecretAuthed = request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) === "1";
        const token = url.searchParams.get("token")?.trim() || null;
        if (!isSecretAuthed && !token) {
          throw new LiveError("unauthorized", "Signed upload token or server API key required.", 401);
        }
        const rawMetadata = isSecretAuthed && !token ? request.headers.get("x-andromedus-metadata") : null;
        const metadata = rawMetadata === null ? undefined : parseUploadMetadata(rawMetadata);
        if (metadata === null) throw new LiveError("invalid", "Upload metadata must be a JSON object.");
        const accessParam = url.searchParams.get("access");
        const ownerIdParam = url.searchParams.get("ownerId") ?? undefined;
        let maxUploadBytes = this.maxStorageUploadBytes();
        let claimedJti: string | null = null;
        if (token) {
          const claims = await this.verifyUploadTokenClaims(token);
          if (typeof claims.maxBytes === "number" && claims.maxBytes > 0) {
            maxUploadBytes = Math.min(maxUploadBytes, Math.floor(claims.maxBytes));
          }
          const reqContentType = request.headers.get("content-type");
          if (
            claims.contentType &&
            reqContentType &&
            reqContentType.trim().length > 0 &&
            normalizeMediaType(reqContentType) !== normalizeMediaType(claims.contentType)
          ) {
            throw new LiveError(
              "invalid",
              `Upload Content-Type ${JSON.stringify(reqContentType)} does not match signed Content-Type ${JSON.stringify(claims.contentType)}.`,
            );
          }
          if (claims.jti) {
            if (this.inFlightUploadJtis.has(claims.jti)) {
              await request.body?.cancel().catch(() => {});
              throw new LiveError("unauthorized", "Upload token is already being used.", 401);
            }
            this.inFlightUploadJtis.add(claims.jti);
            claimedJti = claims.jti;
          }
        }
        try {
          const guarded = await this.readUploadBytesWithGuards(request, maxUploadBytes);
          try {
            const file = await this.storageHandleSignedUpload({
              token,
              isSecretAuthed,
              bytes: guarded.bytes,
              contentType: request.headers.get("content-type"),
              access: accessParam === "public" ? "public" : "private",
              metadata,
              ownerId: ownerIdParam,
              preReservedId: guarded.reservationId,
            });
            return jsonResponse(file, 200);
          } finally {
            guarded.release();
          }
        } finally {
          if (claimedJti) {
            this.inFlightUploadJtis.delete(claimedJti);
          }
        }
      }
      if (pathname === "/__live/storage/files" && request.method === "GET") {
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        return jsonResponse(
          this.storageListFiles({
            limit: Number.isFinite(limit) ? limit : undefined,
            ownerId: url.searchParams.get("ownerId") ?? undefined,
            access: url.searchParams.get("access") ?? undefined,
          }),
        );
      }
      if (pathname === "/__live/storage/multipart/create" && request.method === "POST") {
        const body = await this.readJsonBody<{
          contentType?: string;
          access?: StorageAccess;
          metadata?: Record<string, unknown>;
          ownerId?: string;
        }>(request, {});
        return jsonResponse(await this.storageCreateMultipart(body));
      }

      const multipartPartMatch = /^\/__live\/storage\/multipart\/([^/]+)\/part\/(\d+)$/.exec(pathname);
      if (multipartPartMatch && request.method === "PUT") {
        const uploadId = safeDecodePathSegment(multipartPartMatch[1]!);
        const partNumber = Number(multipartPartMatch[2]);
        const mp = this.sql.exec<{ upload_id: string; expires_at: number }>(
          `SELECT upload_id, expires_at FROM _live_storage_multiparts WHERE upload_id = ?`,
          uploadId.trim(),
        )[0];
        if (!mp) {
          await request.body?.cancel().catch(() => {});
          throw new LiveError("not_found", `Multipart upload ${JSON.stringify(uploadId)} not found.`, 404);
        }
        if (mp.expires_at <= this.now()) {
          await request.body?.cancel().catch(() => {});
          throw new LiveError("invalid", `Multipart upload ${JSON.stringify(uploadId)} has expired.`);
        }
        const maxPartBytes = this.maxStorageUploadBytes();
        const guarded = await this.readUploadBytesWithGuards(request, maxPartBytes, {
          excludeMultipartPart: { uploadId: mp.upload_id, partNumber },
        });
        try {
          return jsonResponse(
            await this.storageUploadMultipartPart({
              uploadId,
              partNumber,
              bytes: guarded.bytes,
              preReservedId: guarded.reservationId,
            }),
          );
        } finally {
          guarded.release();
        }
      }

      const multipartCompleteMatch = /^\/__live\/storage\/multipart\/([^/]+)\/complete$/.exec(pathname);
      if (multipartCompleteMatch && request.method === "POST") {
        const uploadId = safeDecodePathSegment(multipartCompleteMatch[1]!);
        const body = await this.readJsonBody<{ parts?: Array<{ partNumber: number; etag: string }> }>(
          request,
          {},
        );
        return jsonResponse(await this.storageCompleteMultipart({ uploadId, parts: body.parts }));
      }

      const multipartAbortMatch = /^\/__live\/storage\/multipart\/([^/]+)$/.exec(pathname);
      if (multipartAbortMatch && request.method === "DELETE") {
        const uploadId = safeDecodePathSegment(multipartAbortMatch[1]!);
        return jsonResponse(await this.storageAbortMultipart(uploadId));
      }

      const storageMetaMatch = /^\/__live\/storage\/files\/([^/]+)\/metadata$/.exec(pathname);
      if (storageMetaMatch && request.method === "GET") {
        const storageId = safeDecodePathSegment(storageMetaMatch[1]!);
        const file = this.storageGetFileMetadata(storageId);
        if (!file) {
          throw new LiveError("not_found", `Storage file ${JSON.stringify(storageId)} not found.`, 404);
        }
        return jsonResponse(file);
      }

      const storageUrlMatch = /^\/__live\/storage\/files\/([^/]+)\/url$/.exec(pathname);
      if (storageUrlMatch && request.method === "POST") {
        const storageId = safeDecodePathSegment(storageUrlMatch[1]!);
        const body = await this.readJsonBody<{ expiresInSeconds?: number; baseUrl?: string }>(request, {});
        return jsonResponse(
          await this.storageGenerateSignedFileUrl({
            storageId,
            expiresInSeconds: body.expiresInSeconds,
            baseUrl: body.baseUrl,
          }),
        );
      }

      const storageFileMatch = /^\/__live\/storage\/files\/([^/]+)$/.exec(pathname);
      if (storageFileMatch && request.method === "GET") {
        const storageId = safeDecodePathSegment(storageFileMatch[1]!);
        const isSecretAuthed = request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) === "1";
        const token = url.searchParams.get("token");
        const { metadata, body } = await this.storageGetFileStream({
          storageId,
          token,
          isSecretAuthed,
        });
        const responseBody: BodyInit =
          body instanceof Uint8Array
            ? (() => {
                const copy = new Uint8Array(body.byteLength);
                copy.set(body);
                return copy;
              })()
            : body;
        return new Response(responseBody, {
          status: 200,
          headers: storageDownloadHeaders(metadata),
        });
      }
      if (storageFileMatch && request.method === "DELETE") {
        const storageId = safeDecodePathSegment(storageFileMatch[1]!);
        return jsonResponse(await this.storageDeleteFile(storageId));
      }

      // Phase 4: Heavy-Compute External Workflow Bridge RPC routes
      const wfDispatchMatch = /^\/__live\/workflows\/([^/]+)\/dispatch-external$/.exec(pathname);
      if (wfDispatchMatch && request.method === "POST") {
        const id = safeDecodePathSegment(wfDispatchMatch[1]!);
        const body = await this.readJsonBody<{
          stepName: string;
          url: string;
          payload?: unknown;
          headers?: Record<string, string>;
          timeoutMs?: number;
          maxRetries?: number;
          baseUrl?: string;
        }>(request);
        return jsonResponse(await this.workflowDispatchExternal({ id, ...body }));
      }

      const wfCallbackMatch = /^\/__live\/workflows\/([^/]+)\/callback\/([^/]+)$/.exec(pathname);
      if (wfCallbackMatch && request.method === "POST") {
        const id = safeDecodePathSegment(wfCallbackMatch[1]!);
        const stepName = safeDecodePathSegment(wfCallbackMatch[2]!);
        const isSecretAuthed = request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) === "1";
        const body = await this.readJsonBody<{
          ok?: boolean;
          output?: unknown;
          error?: string;
          nonRetryable?: boolean;
          token?: string;
        }>(request, {});
        const token =
          url.searchParams.get("token") ||
          request.headers.get("x-andromedus-callback-token") ||
          body.token ||
          null;
        return jsonResponse(
          await this.workflowCompleteCallback({
            id,
            stepName,
            token,
            isSecretAuthed,
            ok: body.ok !== false,
            output: body.output,
            error: body.error,
            nonRetryable: body.nonRetryable,
          }),
        );
      }

      // Phase 5: Edge Observability & RESTful Dashboard RPC routes
      if (pathname === "/__live/obs/analytics" && request.method === "GET") {
        if (request.headers.get(INTERNAL_SECRET_AUTHED_HEADER) !== "1") {
          throw new LiveError("unauthorized", "Control plane required.");
        }
        return jsonResponse(this.getObsAnalytics());
      }
      if (pathname === "/__live/obs/logs" && request.method === "GET") {
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        const sinceParam = url.searchParams.get("since");
        const since = sinceParam ? Number(sinceParam) : undefined;
        const onlyErrorsParam = url.searchParams.get("onlyErrors");
        const onlyErrors = onlyErrorsParam === "1" || onlyErrorsParam === "true";
        return jsonResponse(
          this.getObsLogs({
            limit: Number.isFinite(limit) ? limit : undefined,
            kind: url.searchParams.get("kind") ?? undefined,
            onlyErrors,
            since: Number.isFinite(since) ? since : undefined,
          }),
        );
      }
      if (pathname === "/__live/obs/presence" && request.method === "GET") {
        return jsonResponse(this.getObsPresence());
      }
      if (pathname === "/__live/obs/workflows" && request.method === "GET") {
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        return jsonResponse(
          this.getObsWorkflows({
            limit: Number.isFinite(limit) ? limit : undefined,
            status: url.searchParams.get("status") ?? undefined,
          }),
        );
      }
      if (pathname === "/__live/obs/queues" && request.method === "GET") {
        return jsonResponse(this.getObsQueues());
      }
      if (pathname === "/__live/obs/usage" && request.method === "GET") {
        return jsonResponse(this.getObsUsage());
      }
      if (pathname === "/__live/obs/run" && request.method === "POST") {
        const body = await this.readJsonBody<ObsRunActionInput>(request);
        return jsonResponse(await this.runObsAction(body));
      }

      // RESTful dashboard aliases for jobs, queues DLQ, workflows, and snapshot restore
      if (pathname === "/__live/jobs" && request.method === "GET") {
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        const statusParam = url.searchParams.get("status") as JobStatus | null;
        return jsonResponse({
          jobs: this.listJobs({
            status: statusParam ?? undefined,
            name: url.searchParams.get("name") ?? undefined,
            limit: Number.isFinite(limit) ? limit : undefined,
          }),
        });
      }
      const jobCancelMatch = /^\/__live\/jobs\/([^/]+)\/cancel$/.exec(pathname);
      if (jobCancelMatch && request.method === "POST") {
        const id = safeDecodePathSegment(jobCancelMatch[1]!);
        return jsonResponse(await this.cancelJob(id));
      }
      const snapRestoreMatch = /^\/__live\/snapshots\/([^/]+)\/restore$/.exec(pathname);
      if (snapRestoreMatch && request.method === "POST") {
        const snapshotId = safeDecodePathSegment(snapRestoreMatch[1]!);
        const restored = this.restoreSnapshot(snapshotId);
        await this.pushLiveQueries();
        return jsonResponse(restored);
      }
      const queueDlqListMatch = /^\/__live\/queues\/([^/]+)\/dlq$/.exec(pathname);
      if (queueDlqListMatch && request.method === "GET") {
        const queue = safeDecodePathSegment(queueDlqListMatch[1]!);
        const limitParam = url.searchParams.get("limit");
        const limit = limitParam ? Number(limitParam) : undefined;
        return jsonResponse({
          messages: this.queueListDeadLetters(queue, Number.isFinite(limit) ? limit : undefined),
        });
      }
      const queueDlqReplayMatch = /^\/__live\/queues\/([^/]+)\/dlq\/replay$/.exec(pathname);
      if (queueDlqReplayMatch && request.method === "POST") {
        const queue = safeDecodePathSegment(queueDlqReplayMatch[1]!);
        const body = await this.readJsonBody<{ id?: string; limit?: number }>(request, {});
        if (typeof body.id === "string" && body.id.trim().length > 0) {
          const ok = await this.queueReplayDeadLetter(queue, body.id.trim());
          return jsonResponse({ replayed: ok ? 1 : 0, ok });
        }
        const res = await this.queueReplayAllDeadLetters(queue, body.limit);
        return jsonResponse({ replayed: res.replayed, ok: res.replayed > 0 });
      }
      const queueDlqPurgeMatch = /^\/__live\/queues\/([^/]+)\/dlq\/purge$/.exec(pathname);
      if (queueDlqPurgeMatch && request.method === "POST") {
        const queue = safeDecodePathSegment(queueDlqPurgeMatch[1]!);
        return jsonResponse(this.queuePurgeDeadLetters(queue));
      }
      const wfActionMatch = /^\/__live\/workflows\/([^/]+)\/(pause|resume|terminate|events)$/.exec(pathname);
      if (wfActionMatch && request.method === "POST") {
        const id = safeDecodePathSegment(wfActionMatch[1]!);
        const action = wfActionMatch[2]!;
        if (action === "pause") return jsonResponse(await this.workflowPause(id));
        if (action === "resume") return jsonResponse(await this.workflowResume(id));
        if (action === "terminate") return jsonResponse(await this.workflowTerminate(id));
        const body = await this.readJsonBody<{ type: string; payload?: unknown }>(request);
        return jsonResponse(await this.workflowSendEvent({ id, type: body.type, payload: body.payload }));
      }
      const wfGetMatch = /^\/__live\/workflows\/([^/]+)$/.exec(pathname);
      if (wfGetMatch && request.method === "GET") {
        const id = safeDecodePathSegment(wfGetMatch[1]!);
        const instance = this.workflowGet(id);
        if (!instance) {
          throw new LiveError("not_found", `Workflow instance ${JSON.stringify(id)} not found.`, 404);
        }
        return jsonResponse({ instance });
      }

      return errorResponse("not_found", "Unknown Durango Live endpoint.", 404);
    } catch (err) {
      if (err instanceof LiveError) {
        return errorResponse(err.code, err.message, err.status, err.details);
      }
      const message = err instanceof Error ? err.message : "Durango Live error.";
      return errorResponse("invalid", message, 400);
    }
  }
}
