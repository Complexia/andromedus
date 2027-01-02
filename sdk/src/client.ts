import { parseComputeJob, watchComputeJob, type ComputeJob, type ComputeJobId } from "./compute-jobs.js";
import { StreamPacing, streamSender } from "./stream-sender.js";
import { readStreamBatch, STREAM_PREFIX, streamHeader, type StreamSample, type StreamDictionary } from "./stream.js";
import {
  getFunctionPath, snapshotQuery, type SnapshotRefs, type SnapshotArgs, type SnapshotResult,
  type FunctionArgs,
  type FunctionReference,
  type FunctionReturnType,
} from "./functions.js";
import { LiveDoc, type LiveDocOptions } from "./live-doc.js";
import type { DocObject } from "./doc-engine.js";
import { canonicalizeArgsKey, compareSqlValues, type QueryReactivitySpec } from "./reactivity.js";
import {
  AndromedusError,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  type ClientLiveMessage,
  type LiveAuthState,
  type LiveAuthTransport,
  type LiveConnectionStatus,
  type LiveErrorCode,
  type LiveEventMessage,
  type LiveFunctionTransport,
  type LiveLifecycleAdapter,
  type LivePresencePeer,
  type LiveRoutingOptions,
  type LiveServerError,
  type LiveTokenRotationMode,
  type ServerHelloMessage,
  type ServerLiveMessage,
  type WebSocketConstructor,
  type WebSocketLike,
} from "./types.js";

const WS_CONNECTING = 0;
const WS_OPEN = 1;
const WS_CLOSED = 3;

const DEFAULT_HUB = "global";
const DEFAULT_PING_INTERVAL_MS = 25_000;
const DEFAULT_IDLE_CLOSE_MS = 2_000;
const BROWSER_RPC_IDLE_MS = 45_000;
const DEFAULT_BASE_BACKOFF_MS = 500;
const DEFAULT_MAX_BACKOFF_MS = 30_000;
const DEFAULT_TOKEN_REFRESH_LEAD_MS = 60_000;
const DEFAULT_AUTH_TIMEOUT_MS = 10_000;
const DEFAULT_RPC_TIMEOUT_MS = 30_000;

export type EventListener<T = unknown> = (msg: LiveEventMessage<T>) => void;
export type ResyncListener = (topic: string, seq: number) => void;
export type PresenceListener<T = Record<string, unknown>> = (peers: LivePresencePeer<T>[]) => void;
export type StatusListener = (status: LiveConnectionStatus) => void;
export type AuthListener = (state: LiveAuthState) => void;
export type ErrorListener = (error: AndromedusError) => void;

export type TokenProvider = (signal?: AbortSignal) => string | null | Promise<string | null>;

export interface LiveCloseEvent {
  code: number;
  reason: string;
  pending?: boolean;
}

export interface LiveReadyInfo {
  reconnected: boolean;
  seamless: boolean;
  caughtUpViaSince: boolean;
}

export type ClientFetchLike = (
  input: string | URL | Request,
  init?: RequestInit,
) => Promise<Response>;

export type OptionalArgsTuple<Args> =
  [Args] extends [undefined | void]
    ? [args?: Args]
    : undefined extends Args
      ? [args?: Args]
      : Record<string, never> extends Args
        ? [args?: Args]
        : [args: Args];

export interface AndromedusClientOptions {
  /** Base Andromedus URL (e.g. "https://api.andromedus.dev", "https://my-app.api.andromedus.dev", or custom URL). */
  url: string;
  /** Project slug. When set and `url` does not already include `/v1/projects/`, connects to `/v1/projects/:slug/ws`. */
  project?: string;
  /** Optional explicit WebSocket path override (e.g. `"/v1/internal/projects/:slug/ws"` or custom gateway path). */
  wsPath?: string;
  /** Public publishable key (`and_pub_...`) for client connections. */
  publishableKey?: string;
  /** Explicit hub name (default `"global"`). */
  hub?: string;
  /** Automatic deterministic shard routing key. */
  shardKey?: string;
  /** Static auth token (JWT). */
  token?: string | null;
  /** Async token fetcher used on connect, reconnect, and proactive before-expiry refresh. */
  getToken?: TokenProvider;
  /**
   * How token refresh / rotation is applied to an active WebSocket connection:
   * - `"in-band"` (default): sends `{ type: "auth", token }` over the existing socket.
   * - `"reconnect-overlap"`: opens a new pending socket with the fresh token, subscribes all
   *   active topics (passing `since`), waits for `subscribed` ACKs, swaps seamlessly, and
   *   closes the old socket without sending `{ type: "auth" }` in-band.
   */
  tokenRotation?: LiveTokenRotationMode;
  /**
   * Optional callback invoked when a WebSocket closes unexpectedly (including a pending
   * reconnect-overlap socket with `pending: true`).
   * Return `"stop"` to suppress automatic reconnects (e.g. on authoritative close codes like `4001`),
   * or `"retry"` / `void` to continue normal reconnect behavior.
   */
  onClose?: (event: LiveCloseEvent) => "retry" | "stop" | void;
  /**
   * Milliseconds before token expiry to proactively refresh (default `60_000`).
   * May also be a function `(ttlMs, expiresAtMs) => leadMs` for dynamic short-lived grant scheduling.
   */
  tokenRefreshLeadMs?: number | ((ttlMs: number, expiresAtMs: number) => number);
  /**
   * Optional fallback expiry provider (epoch ms) used when neither `hello.expiresAt` nor JWT `exp`
   * is available (for example, non-JWT opaque grants).
   */
  getTokenExpiresAt?: () => number | null;
  /**
   * Preserve per-topic replay cursors (`topicSeq`) across reconnects when the refreshed token
   * belongs to the same subject (`prevSub === nextSub`, default `true`).
   */
  preserveCursorsOnReconnect?: boolean;
  /**
   * When `true`, wait for the server `hello` frame before sending `{ type: "subscribe" }`
   * on both initial connect and `reconnect-overlap` rotation (default `false`, or `true` when
   * `validateHello` is provided unless explicitly set to `false`).
   */
  waitForHello?: boolean;
  /**
   * Optional validator invoked on the server `hello` frame before subscribing.
   * Returning `false` closes the socket and fails the connection or overlap rotation attempt.
   */
  validateHello?: (hello: ServerHelloMessage, ws: WebSocketLike) => boolean;
  /**
   * When `true`, fail and close the socket on post-hello `error`, unexpected `unsubscribed`,
   * duplicate `hello`, or malformed JSON frames (default `false`).
   */
  strictFrames?: boolean;
  /**
   * Optional timeout in ms covering `openConnection()` (token fetch + socket connect + `hello`
   * + all initial `subscribed` ACKs).
   */
  handshakeTimeoutMs?: number;
  /**
   * Maximum consecutive reconnect attempts before emitting status `"disconnected"` and calling
   * `onMaxReconnectAttempts` (default `Infinity`). Reset on `wake()`, `reconnect()`, or `connect()`.
   */
  maxReconnectAttempts?: number;
  /** Optional callback invoked when `maxReconnectAttempts` is reached. */
  onMaxReconnectAttempts?: () => void;
  /**
   * Duration in ms of post-handshake uptime required before resetting reconnect backoff to 0
   * (default `0` = reset immediately on open/handshake).
   */
  stableResetMs?: number;
  /**
   * When `true`, `onOffline` actively closes the WebSocket and aborts in-flight `getToken` calls
   * instead of leaving the socket open (default `false`).
   */
  disconnectOnOffline?: boolean;
  /**
   * Optional callback fired once all active subscribed topics have received their `subscribed` ACK
   * (both on initial/reconnect handshakes and seamless `reconnect-overlap` rotations).
   */
  onReady?: (info: LiveReadyInfo) => void;
  /** Acknowledgement for an active topic, including subscriptions added after the handshake. */
  onSubscribed?: (topic: string, seq: number) => void;
  /** Deadline after a keepalive ping. Any incoming frame counts as a response. */
  pongTimeoutMs?: number;
  /** Pluggable WebSocket constructor (falls back to `globalThis.WebSocket`). */
  WebSocket?: WebSocketConstructor;
  /** Optional custom `fetch` implementation for Phase 2 function RPC calls (defaults to `globalThis.fetch`). */
  fetch?: ClientFetchLike;
  /**
   * Transport used for function RPC (`query`, `mutation`, `action`):
   * - `"auto"` (default): keeps quick identical HTTP reads on the edge and warms WebSocket RPC for varied calls.
   * - `"ws"`: connects and sends function calls over the persistent WebSocket via `rpc_req`.
   * - `"http"`: always uses HTTP `fetch`.
   */
  transport?: LiveFunctionTransport;
  /** Opt in to successful WS RPC timings. locationHint is requested placement, not a physical location. */
  onRpcTiming?: (timing: {
    kind: "query" | "mutation" | "action";
    path: string;
    elapsedMs: number;
    socketWaitMs: number;
    hub?: string;
    locationHint?: string;
    admissionMs?: number;
    executionMs?: number;
  }) => void;
  /** Extra WebSocket upgrade headers (for runtimes supporting custom WS headers, e.g. React Native / Node / Bun). */
  headers?: Record<string, string>;
  /**
   * How the initial auth token is sent during WebSocket connect:
   * - `"subprotocol"` (default in browsers): sends via `Sec-WebSocket-Protocol` so JWTs do not leak into URL logs.
   * - `"header"`: sends `Authorization: Bearer <token>` on upgrade (falls back to `"message"` if unsupported).
   * - `"message"`: connects first, then sends `{ type: "auth", token }` before subscribing.
   * - `"query"`: appends `?token=<token>` to the WebSocket URL.
   */
  authTransport?: LiveAuthTransport;
  /** Pluggable online/foreground lifecycle adapter (auto-detects browser globals if omitted). */
  lifecycle?: LiveLifecycleAdapter;
  /** Close idle socket after all subscribers leave (ms, default `2_000`, or `45_000` after successful auto-warmed browser RPCs, set `0` for immediate, `Infinity` to disable). */
  idleCloseMs?: number;
  /** Keepalive `"ping"` interval in ms (default `25_000`, set `0` to disable). */
  pingIntervalMs?: number;
  /** Negotiate compact server-assigned sender slots. Defaults to true. */
  compactStreams?: boolean;
  /** Probe the transport with a text ping every seven stream writes and
   * coalesce positions during delayed pongs. Adds traffic. Default false. */
  streamPings?: boolean;
  /** Initial backoff in ms. Overrides the default short recovery window after a successful connection. */
  baseBackoffMs?: number;
  /** Maximum reconnect backoff in ms (default `30_000`). */
  maxBackoffMs?: number;
  /** Timeout for in-band `{ type: "auth", token }` acknowledgement in ms (default `10_000`). */
  authTimeoutMs?: number;
  /** Timeout for WebSocket RPC calls (`rpc_req`) in ms (default `30_000`, set `0` or `Infinity` to disable). */
  rpcTimeoutMs?: number;
  /** Optional: disconnect when lifecycle enters background and reconnect on foreground (default `false`). */
  disconnectOnBackground?: boolean;
}

export interface SubscribeHandlers<T = unknown, TPresence = Record<string, unknown>> {
  /** Topic cursor read atomically with the initial query. Zero is a valid cursor. */
  since?: number;
  onEvent?: EventListener<T>;
  onResync?: ResyncListener;
  /** Passive presence observer: receives `subscribed.peers` and `presence` frames without publishing local presence. */
  onPresence?: PresenceListener<TPresence>;
}

export interface PresenceHandle<T extends Record<string, unknown> = Record<string, unknown>> {
  update: (data: T) => void;
  leave: () => void;
}

interface PendingAuthRequest {
  resolve: (state: LiveAuthState) => void;
  reject: (err: AndromedusError) => void;
  timer: ReturnType<typeof setTimeout> | null;
}

interface QuerySubRowEntry {
  id?: string;
  sortKey?: string | number | null;
  row: Record<string, unknown>;
}

interface PendingRpcRequest {
  timing?: { started: number; sent: number; kind: "query" | "mutation" | "action"; path: string };
  resolve: (res: {
    value: any;
    tables?: string[];
    tableSeq?: Record<string, number>;
    invalidatedTables?: string[];
    reactivity?: QueryReactivitySpec;
  }) => void;
  reject: (err: AndromedusError) => void;
  cleanup: () => void;
}

interface SocketReadyWaiter {
  resolve: () => void;
  reject: (err: AndromedusError) => void;
  cleanup: () => void;
}

const INITIAL_AUTH_STATE: LiveAuthState = Object.freeze({
  authenticated: false,
  user: null,
  expiresAt: null,
});

function createDefaultBrowserLifecycle(): LiveLifecycleAdapter | null {
  const g = globalThis as Record<string, unknown>;
  const win = g.window as
    | {
        addEventListener?: (type: string, fn: () => void) => void;
        removeEventListener?: (type: string, fn: () => void) => void;
      }
    | undefined;
  const doc = g.document as
    | {
        visibilityState?: string;
        addEventListener?: (type: string, fn: () => void) => void;
        removeEventListener?: (type: string, fn: () => void) => void;
      }
    | undefined;

  if (!win || typeof win.addEventListener !== "function") {
    return null;
  }

  return {
    subscribe(handlers) {
      const onOnline = () => handlers.onOnline();
      const onOffline = () => handlers.onOffline?.();
      const onVisibility = () => {
        if (doc?.visibilityState === "visible") {
          handlers.onForeground();
        } else if (doc?.visibilityState === "hidden") {
          handlers.onBackground?.();
        }
      };

      win.addEventListener?.("online", onOnline);
      win.addEventListener?.("offline", onOffline);
      doc?.addEventListener?.("visibilitychange", onVisibility);

      return () => {
        win.removeEventListener?.("online", onOnline);
        win.removeEventListener?.("offline", onOffline);
        doc?.removeEventListener?.("visibilitychange", onVisibility);
      };
    },
  };
}

function jwtPayload(token: string | null): { exp?: unknown; sub?: unknown; iss?: unknown; sid?: unknown } | null {
  if (!token) return null;
  const parts = token.split(".");
  if (parts.length !== 3 || !parts[1]) return null;
  try {
    const base64 = parts[1].replace(/-/g, "+").replace(/_/g, "/");
    const padded = base64 + "=".repeat((4 - (base64.length % 4)) % 4);
    let jsonText: string;
    if (typeof globalThis.atob === "function") {
      jsonText = new TextDecoder().decode(Uint8Array.from(globalThis.atob(padded), c => c.charCodeAt(0)));
    } else if (typeof Buffer !== "undefined") {
      jsonText = Buffer.from(padded, "base64").toString("utf8");
    } else {
      return null;
    }
    return JSON.parse(jsonText);
  } catch {
    return null;
  }
}

function decodeJwtExpMs(token: string | null): number | null {
  const exp = jwtPayload(token)?.exp;
  if (typeof exp !== "number" || !Number.isFinite(exp) || exp <= 0) return null;
  return exp > 1e12 ? exp : exp * 1000;
}

function normalizeServerErrorCode(code: string | undefined): LiveErrorCode {
  switch (code) {
    case "unavailable":
    case "unauthorized":
    case "forbidden":
    case "invalid":
    case "not_found":
    case "conflict":
    case "payload_too_large":
    case "limit_exceeded":
    case "project_suspended":
    case "timeout":
    case "network":
    case "internal":
      return code;
    case "auth_failed":
    case "token_expired":
    case "invalid_token":
      return "unauthorized";
    default:
      return "invalid";
  }
}

function mapHttpStatusToErrorCode(status: number, bodyCode?: string): LiveErrorCode {
  if (bodyCode) {
    switch (bodyCode) {
      case "unavailable":
      case "unauthorized":
      case "forbidden":
      case "invalid":
      case "not_found":
      case "conflict":
      case "payload_too_large":
      case "limit_exceeded":
      case "project_suspended":
      case "timeout":
      case "network":
      case "internal":
        return bodyCode;
      case "auth_failed":
      case "token_expired":
      case "invalid_token":
        return "unauthorized";
    }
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

const WIRE_ERROR_ENVELOPE_KEYS = new Set([
  "type",
  "id",
  "subId",
  "ok",
  "error",
  "code",
  "message",
  "status",
  "traceId",
]);

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function normalizeWireError(
  raw: unknown,
  fallbackMessage: string,
  options?: { httpStatus?: number; allowFlatRawDetailsFallback?: boolean },
): AndromedusError {
  const outer = isPlainRecord(raw) ? raw : {};
  const wrappedError = isPlainRecord(outer.error) ? outer.error : null;
  const source = wrappedError ?? outer;

  const rawCode =
    typeof source.code === "string"
      ? source.code
      : typeof source.error === "string"
        ? source.error
        : typeof outer.code === "string"
          ? outer.code
          : typeof outer.error === "string"
            ? outer.error
            : undefined;

  const explicitStatus =
    typeof source.status === "number" && Number.isFinite(source.status)
      ? source.status
      : typeof outer.status === "number" && Number.isFinite(outer.status)
        ? outer.status
        : options?.httpStatus;

  const code =
    explicitStatus !== undefined
      ? mapHttpStatusToErrorCode(explicitStatus, rawCode)
      : normalizeServerErrorCode(rawCode);

  const message =
    typeof source.message === "string" && source.message.length > 0
      ? source.message
      : typeof outer.message === "string" && outer.message.length > 0
        ? outer.message
        : fallbackMessage;

  let details: unknown;
  if ("details" in source && source.details !== undefined) {
    details = source.details;
  } else if (wrappedError && "details" in outer && outer.details !== undefined) {
    details = outer.details;
  } else {
    const extra: Record<string, unknown> = {};
    let hasExtra = false;
    for (const [k, v] of Object.entries(source)) {
      if (v !== undefined && !WIRE_ERROR_ENVELOPE_KEYS.has(k)) {
        extra[k] = v;
        hasExtra = true;
      }
    }
    if (hasExtra) {
      details = extra;
    } else if (
      options?.allowFlatRawDetailsFallback &&
      !wrappedError &&
      !("code" in outer) &&
      !("details" in outer) &&
      !("traceId" in outer) &&
      typeof outer.error === "string"
    ) {
      details = raw;
    }
  }

  return new AndromedusError(code, message, {
    ...(explicitStatus !== undefined ? { status: explicitStatus } : {}),
    ...(details !== undefined ? { details } : {}),
  });
}

function extractWsErrorEventAuthError(event: unknown): AndromedusError | null {
  if (!event || typeof event !== "object") return null;
  const rec = event as Record<string, unknown>;
  const nested =
    rec.error && typeof rec.error === "object"
      ? (rec.error as Record<string, unknown>)
      : null;
  const status =
    typeof rec.statusCode === "number"
      ? rec.statusCode
      : typeof rec.status === "number"
        ? rec.status
        : typeof nested?.statusCode === "number"
          ? nested.statusCode
          : typeof nested?.status === "number"
            ? nested.status
            : undefined;
  const rawMessage =
    typeof rec.message === "string"
      ? rec.message
      : typeof nested?.message === "string"
        ? nested.message
        : "";
  if (
    status === 401 ||
    /\b401\b|unauthori|token.?expired|invalid.?token|auth.?failed/i.test(rawMessage)
  ) {
    return new AndromedusError("unauthorized", rawMessage || "WebSocket authentication failed.", {
      status: 401,
    });
  }
  if (status === 403 || /\b403\b/i.test(rawMessage)) {
    return new AndromedusError("forbidden", rawMessage || "WebSocket access forbidden.", {
      status: 403,
    });
  }
  return null;
}

function classifyWsCloseAuthError(
  event: { code?: number; reason?: string } | undefined,
  opened: boolean,
  sentUpgradeToken: string | null,
  lastSocketAuthError: { error: AndromedusError; emitted: boolean } | null,
): { error: AndromedusError; emitted: boolean } | null {
  const code = event?.code;
  const reason = typeof event?.reason === "string" ? event.reason.trim() : "";

  if (code === 4001 || code === 4401) {
    return {
      error: new AndromedusError("unauthorized", reason || "WebSocket authentication failed.", {
        status: 401,
      }),
      emitted: false,
    };
  }
  if (code === 4003 || code === 4403) {
    return {
      error: new AndromedusError("forbidden", reason || "WebSocket access forbidden.", {
        status: 403,
      }),
      emitted: false,
    };
  }
  if (
    (code === 1008 && /auth|unauthori|token|jwt|expired|credential/i.test(reason)) ||
    /unauthori|token.?expired|invalid.?token|auth.?failed|jwt.?expired/i.test(reason)
  ) {
    return {
      error: new AndromedusError("unauthorized", reason || "WebSocket authentication failed.", {
        status: 401,
      }),
      emitted: false,
    };
  }
  if (lastSocketAuthError) {
    return lastSocketAuthError;
  }
  if (!opened && sentUpgradeToken) {
    const expMs = decodeJwtExpMs(sentUpgradeToken);
    if (expMs !== null && expMs <= Date.now()) {
      return {
        error: new AndromedusError("unauthorized", "Authentication token expired.", {
          status: 401,
        }),
        emitted: false,
      };
    }
  }
  return null;
}

export function buildLiveHttpEndpoint(
  baseUrl: string,
  project: string | undefined,
  subpath: string,
): string {
  const raw = baseUrl.trim();
  if (!raw) {
    throw new AndromedusError("invalid", "AndromedusClient requires a non-empty `url`.");
  }

  let parsed: URL;
  if (/^(https?|wss?):\/\//i.test(raw)) {
    parsed = new URL(raw);
  } else if (raw.startsWith("/")) {
    const g = globalThis as { location?: { origin?: string } };
    const origin = g.location?.origin;
    if (!origin) {
      throw new AndromedusError(
        "invalid",
        `Relative URL ${JSON.stringify(raw)} requires a browser location. Pass an absolute URL such as "https://api.andromedus.dev".`,
      );
    }
    parsed = new URL(raw, origin);
  } else {
    parsed = new URL(`https://${raw}`);
  }

  if (parsed.protocol === "wss:") {
    parsed.protocol = "https:";
  } else if (parsed.protocol === "ws:") {
    parsed.protocol = "http:";
  }

  let basePath = parsed.pathname.replace(/\/+$/, "");
  if (basePath === "/ws" || basePath.endsWith("/ws")) {
    basePath = basePath.slice(0, -3);
  }
  if (project && !basePath.includes("/v1/projects/")) {
    basePath = `${basePath}/v1/projects/${encodeURIComponent(project)}`;
  }

  const cleanSubpath = subpath.trim();
  const normalizedSubpath = cleanSubpath
    ? cleanSubpath.startsWith("/")
      ? cleanSubpath
      : `/${cleanSubpath}`
    : "";

  parsed.pathname = `${basePath}${normalizedSubpath}` || "/";
  return parsed.toString();
}

export function buildLiveWebSocketUrl(options: {
  url: string;
  project?: string;
  wsPath?: string;
  hub?: string;
  shardKey?: string;
  publishableKey?: string;
  token?: string | null;
  includeTokenInQuery?: boolean;
  includePublishableKeyInQuery?: boolean;
}): string {
  const raw = options.url.trim();
  if (!raw) {
    throw new AndromedusError("invalid", "AndromedusClient requires a non-empty `url`.");
  }

  let parsed: URL;
  if (/^(https?|wss?):\/\//i.test(raw)) {
    parsed = new URL(raw);
  } else if (raw.startsWith("/")) {
    const g = globalThis as { location?: { origin?: string } };
    const origin = g.location?.origin;
    if (!origin) {
      throw new AndromedusError(
        "invalid",
        `Relative URL ${JSON.stringify(raw)} requires a browser location. Pass an absolute URL such as "https://api.andromedus.dev".`,
      );
    }
    parsed = new URL(raw, origin);
  } else {
    parsed = new URL(`https://${raw}`);
  }

  if (parsed.protocol === "https:") {
    parsed.protocol = "wss:";
  } else if (parsed.protocol === "http:") {
    parsed.protocol = "ws:";
  }

  const explicitWsPath = options.wsPath?.trim();
  if (explicitWsPath) {
    const normalizedWsPath = explicitWsPath.startsWith("/") ? explicitWsPath : `/${explicitWsPath}`;
    const wsPathUrl = new URL(normalizedWsPath, parsed.origin);
    parsed.pathname = wsPathUrl.pathname;
    wsPathUrl.searchParams.forEach((value, key) => {
      parsed.searchParams.set(key, value);
    });
  } else {
    const trimmedPath = parsed.pathname.replace(/\/+$/, "");
    if (options.project && !trimmedPath.includes("/v1/projects/")) {
      parsed.pathname = `${trimmedPath}/v1/projects/${encodeURIComponent(options.project)}/ws`;
    } else if (trimmedPath === "" || /\/v1\/projects\/[^/]+$/.test(trimmedPath)) {
      parsed.pathname = `${trimmedPath}/ws`;
    } else {
      parsed.pathname = trimmedPath;
    }
  }

  const hub = options.hub?.trim();
  if (hub && hub !== DEFAULT_HUB) {
    parsed.searchParams.set("hub", hub);
  }
  if (options.shardKey) {
    parsed.searchParams.set("shardKey", options.shardKey);
  }
  if (options.publishableKey && options.includePublishableKeyInQuery !== false) {
    parsed.searchParams.set("publishableKey", options.publishableKey);
  }
  if (options.includeTokenInQuery && options.token) {
    parsed.searchParams.set("token", options.token);
  }

  return parsed.toString();
}

function createSocketWithFallback(
  WebSocketImpl: WebSocketConstructor,
  wsUrl: string,
  protocols: string[],
  headers: Record<string, string> | undefined,
  fallbackProtocols?: string[],
): { ws: WebSocketLike; headersSent: boolean } {
  const hasHeaders = Boolean(headers && Object.keys(headers).length > 0);
  if (hasHeaders && headers) {
    try {
      const isNativeBunWs =
        typeof (globalThis as { Bun?: unknown }).Bun !== "undefined" &&
        WebSocketImpl === (globalThis as unknown as { WebSocket?: unknown }).WebSocket;
      if (isNativeBunWs) {
        const BunWs = WebSocketImpl as unknown as new (
          url: string,
          options: { protocols?: string[]; headers?: Record<string, string> },
        ) => WebSocketLike;
        const ws = new BunWs(wsUrl, {
          ...(protocols.length > 0 ? { protocols } : {}),
          headers,
        });
        return { ws, headersSent: true };
      }
      const ws = new WebSocketImpl(wsUrl, protocols.length > 0 ? protocols : undefined, { headers });
      return { ws, headersSent: true };
    } catch {
      // Fall back to standard 2-arg WebSocket constructor (e.g. browser WebSocket).
    }
  }
  const effectiveProtocols = fallbackProtocols ?? protocols;
  const ws =
    effectiveProtocols.length > 0
      ? new WebSocketImpl(wsUrl, effectiveProtocols)
      : new WebSocketImpl(wsUrl);
  return { ws, headersSent: false };
}

let nextCacheScope = 0;

export class AndromedusClient {
  // Never place a credential (or even a hash of one) in a query key.
  private cacheScope = ++nextCacheScope;
  // A local lifetime guard for device signers, never a credential. A
  // reconnect or refresh within the same login does not renew a grant.
  private directScope = 0;
  readonly getDirectScope = () => this.directScope;
  private computeScope = 0;
  private readonly jobWatches = new Set<() => void>();
  readonly getComputeScope = () => this.computeScope;

  private resetCompute(): void {
    this.computeScope++;
    for (const stop of this.jobWatches) stop();
  }

  private readonly scopeListeners = new Set<() => void>();
  private tokenEpoch = 0;
  private pendingToken?: Promise<string | null>;
  private tokenAbortController: AbortController | null = null;
  private connectAbortController: AbortController | null = null;
  private hasResolvedToken: boolean;

  readonly getCacheScope = (): number => this.cacheScope;

  readonly onCacheScope = (listener: () => void): (() => void) => {
    this.scopeListeners.add(listener);
    return () => { this.scopeListeners.delete(listener); };
  };

  private isValidSeq(seq: unknown): seq is number {
    return typeof seq === "number" && Number.isFinite(seq);
  }

  private replaceToken(token: string | null, opts?: { preserveCursors?: boolean }): void {
    const prevToken = this.currentToken;
    const changed = prevToken !== token && this.hasResolvedToken;
    this.currentToken = token;
    if (prevToken !== token) this.streamSubject = undefined;
    this.hasResolvedToken = true;
    if (changed) {
      const previous = jwtPayload(prevToken), next = jwtPayload(token);
      const subject = next?.sub;
      const sameSubject = subject === previous?.sub;
      const preserve = opts?.preserveCursors && prevToken && token && sameSubject;
      const changedAccount = !sameSubject || typeof subject !== "string" || !subject;
      if (changedAccount || previous?.iss !== next?.iss || previous?.sid !== next?.sid) this.directScope++;
      if (changedAccount) {
        this.resetCompute();
        this.closeStreams();
      }
      const closeDocs = this.docs.size > 0 && changedAccount;
      if (closeDocs) for (const doc of [...this.docs.values()]) doc.dispose();
      if (preserve && !changedAccount) return;
      this.cacheScope = ++nextCacheScope;
      if (!preserve) {
        this.topicSeq.clear();
        this.topicPeers.clear();
      }
      for (const listener of this.scopeListeners) listener();
    }
  }

  private abortTokenFetch(): void {
    if (this.connectAbortController) {
      const ctrl = this.connectAbortController;
      this.connectAbortController = null;
      ctrl.abort();
    }
    if (this.tokenAbortController) {
      const ctrl = this.tokenAbortController;
      this.tokenAbortController = null;
      this.pendingToken = undefined;
      ctrl.abort();
    }
  }

  private async readToken(signal?: AbortSignal): Promise<string | null> {
    if (!this.getTokenFn) return this.currentToken;
    if (signal?.aborted) {
      throw new AndromedusError("timeout", "Auth token fetch was aborted.");
    }
    const epoch = this.tokenEpoch;
    if (this.pendingToken) {
      const pending = this.pendingToken;
      let token: string | null;
      if (!signal) {
        token = await pending;
      } else {
        token = await new Promise<string | null>((resolve, reject) => {
          const onAbort = () => reject(new AndromedusError("timeout", "Auth token fetch was aborted."));
          signal.addEventListener("abort", onAbort, { once: true });
          pending.then(
            (val) => {
              signal.removeEventListener("abort", onAbort);
              resolve(val);
            },
            (err) => {
              signal.removeEventListener("abort", onAbort);
              reject(err);
            },
          );
        });
      }
      if (epoch !== this.tokenEpoch) {
        throw new AndromedusError("unauthorized", "Auth changed while resolving a credential.");
      }
      return token;
    }

    const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
    this.tokenAbortController = controller;
    const onExternalAbort = () => controller?.abort();
    if (signal && controller) {
      signal.addEventListener("abort", onExternalAbort, { once: true });
    }

    let raw: string | null | Promise<string | null>;
    try {
      raw = this.getTokenFn(controller?.signal);
    } catch (err) {
      signal?.removeEventListener("abort", onExternalAbort);
      if (this.tokenAbortController === controller) this.tokenAbortController = null;
      throw err;
    }

    const pending = Promise.resolve(raw).then((t) => t ?? null);
    this.pendingToken = pending;
    try {
      const token = await pending;
      if (signal?.aborted || controller?.signal.aborted) {
        throw new AndromedusError("timeout", "Auth token fetch was aborted.");
      }
      if (epoch !== this.tokenEpoch) {
        throw new AndromedusError("unauthorized", "Auth changed while resolving a credential.");
      }
      return token;
    } finally {
      signal?.removeEventListener("abort", onExternalAbort);
      if (this.pendingToken === pending) this.pendingToken = undefined;
      if (this.tokenAbortController === controller) this.tokenAbortController = null;
    }
  }

  readonly url: string;
  readonly project?: string;
  readonly wsPath?: string;
  readonly hub: string;
  readonly shardKey?: string;
  readonly authTransport: LiveAuthTransport;
  readonly tokenRotation: LiveTokenRotationMode;
  readonly transport: LiveFunctionTransport;

  private readonly publishableKey?: string;
  private readonly customHeaders?: Record<string, string>;
  private readonly wsCtor?: WebSocketConstructor;
  private readonly fetchImpl?: ClientFetchLike;
  private readonly onCloseCallback?: (event: LiveCloseEvent) => "retry" | "stop" | void;
  private readonly onSubscribed?: AndromedusClientOptions["onSubscribed"];
  private readonly pongTimeoutMs?: number;
  private readonly onReadyCallback?: (info: LiveReadyInfo) => void;
  private readonly onMaxReconnectAttemptsCallback?: () => void;
  private readonly validateHelloCallback?: (hello: ServerHelloMessage, ws: WebSocketLike) => boolean;
  private readonly getTokenExpiresAtFn?: () => number | null;
  private readonly fnEndpoints: Record<"query" | "mutation" | "action", string>;
  private readonly baseHeaders: Record<string, string>;
  private readonly tokenRefreshLeadMs: number | ((ttlMs: number, expiresAtMs: number) => number);
  private readonly preserveCursorsOnReconnect: boolean;
  private readonly waitForHello: boolean;
  private readonly strictFrames: boolean;
  private readonly handshakeTimeoutMs: number;
  private readonly maxReconnectAttempts: number;
  private readonly stableResetMs: number;
  private readonly disconnectOnOffline: boolean;
  private readonly idleCloseMs: number;
  private readonly allowQuietIdle: boolean;
  private quietIdleUntil = 0;
  private readonly compactStreams: boolean;
  private readonly streamPacing?: StreamPacing;
  private readonly pingIntervalMs: number;
  private readonly useRecoveryBackoff: boolean;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly authTimeoutMs: number;
  private readonly rpcTimeoutMs: number;
  private readonly disconnectOnBackground: boolean;
  private readonly lifecycleAdapter: LiveLifecycleAdapter | null;

  private getTokenFn?: TokenProvider;
  private currentToken: string | null;
  private lastRefreshedToken: string | null = null;
  private scheduledTokenExpiresAt: number | null = null;
  private authState: LiveAuthState = INITIAL_AUTH_STATE;

  private ws: WebSocketLike | null = null;
  private pendingOverlapWs: WebSocketLike | null = null;
  private overlapRotationGen = 0;
  private status: LiveConnectionStatus = "idle";
  private explicitlyConnected = false;
  private stoppedByClose = false;
  private connectGeneration = 0;
  private reconnectAttempt = 0;
  private awaitingInitialMessageAuth = false;
  private awaitingHello = false;
  private receivedHello = false;
  private handshakeCompleted = false;
  private handshakeSubscribed = false;
  private hasConnectedOnce = false;
  private readonly handshakeExpectedTopics = new Set<string>();
  private readonly handshakeAckedTopics = new Set<string>();
  private readonly handshakeRequestedSince = new Map<string, number>();
  private handshakeHadResync = false;
  private handshakeHadSeqRegression = false;
  private needsPostOpenAuth = false;
  private pausedForBackground = false;
  private pausedForOffline = false;
  private serverSupportsRpc = false;
  private wsRpcActivated = false;
  private readonly onRpcTiming?: AndromedusClientOptions["onRpcTiming"];
  private sameTurnRead?: {
    path: string; body: string; scope: number; token: string | null;
    result: Promise<{ response: Response; text: string }>;
  };
  private lastHttpRead?: { path: string; body: string; until: number };
  private lastAutoHttpFnAt = 0;
  private autoWsWarm = false;
  private lastSocketAuthError: { error: AndromedusError; emitted: boolean } | null = null;

  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private pongTimer: ReturnType<typeof setTimeout> | null = null;
  private idleCloseTimer: ReturnType<typeof setTimeout> | null = null;
  private tokenRefreshTimer: ReturnType<typeof setTimeout> | null = null;
  private handshakeTimer: ReturnType<typeof setTimeout> | null = null;
  private stableResetTimer: ReturnType<typeof setTimeout> | null = null;
  private lifecycleUnsub: (() => void) | null = null;

  private inflightRefreshPromise: Promise<LiveAuthState> | null = null;
  private inflightInBandAuth: Promise<LiveAuthState> | null = null;
  private readonly pendingAuthRequests: PendingAuthRequest[] = [];
  private nextRpcId = 0;
  private readonly pendingRpcs = new Map<string, PendingRpcRequest>();
  private readonly readyWaiters = new Set<SocketReadyWaiter>();

  private readonly eventListeners = new Map<string, Set<EventListener>>();
  private readonly resyncListeners = new Map<string, Set<ResyncListener>>();
  private readonly presenceListeners = new Map<string, Set<PresenceListener>>();
  private readonly querySubs = new Map<
    string,
    {
      path: string;
      args: Record<string, unknown>;
      onUpdate: (value: unknown) => void;
      onError?: (error: AndromedusError) => void;
      rows?: QuerySubRowEntry[];
    }
  >();
  private readonly watches = new Map<string, {
    listeners: Set<{ update: (value: any) => void; error?: (e: AndromedusError) => void }>;
    snapshot?: { value: unknown };
    close: () => void;
  }>();
  private nextQuerySubId = 0;
  private readonly statusListeners = new Set<StatusListener>();
  private readonly authListeners = new Set<AuthListener>();
  private readonly errorListeners = new Set<ErrorListener>();

  private readonly topicSeq = new Map<string, number>();
  private readonly topicPeers = new Map<string, LivePresencePeer[]>();
  private readonly localPresence = new Map<string, Record<string, unknown>>();

  constructor(options: AndromedusClientOptions) {
    if (!options?.url || typeof options.url !== "string") {
      throw new AndromedusError("invalid", "AndromedusClient requires an `url` option.");
    }
    this.url = options.url;
    this.project = options.project;
    this.wsPath = options.wsPath;
    this.publishableKey = options.publishableKey;
    this.hub = options.hub?.trim() || DEFAULT_HUB;
    this.shardKey = options.shardKey;
    this.customHeaders = options.headers;
    this.wsCtor = options.WebSocket;
    this.fetchImpl = options.fetch;
    this.onCloseCallback = options.onClose;
    this.onReadyCallback = options.onReady;
    this.onSubscribed = options.onSubscribed;
    if (options.pongTimeoutMs !== undefined && (!Number.isSafeInteger(options.pongTimeoutMs) ||
        options.pongTimeoutMs < 1 || options.pongTimeoutMs > 2147483647)) throw new Error("Invalid pongTimeoutMs");
    this.pongTimeoutMs = options.pongTimeoutMs;
    this.onMaxReconnectAttemptsCallback = options.onMaxReconnectAttempts;
    this.validateHelloCallback = options.validateHello;
    this.getTokenExpiresAtFn = options.getTokenExpiresAt;
    this.currentToken = options.token ?? null;
    this.getTokenFn = options.getToken;
    this.hasResolvedToken = Boolean(options.token) || !options.getToken;
    this.authTransport = options.authTransport ?? (options.headers ? "header" : "subprotocol");
    this.tokenRotation = options.tokenRotation ?? "in-band";
    this.onRpcTiming = options.onRpcTiming;
    this.transport = options.transport ?? "auto";
    this.tokenRefreshLeadMs = options.tokenRefreshLeadMs ?? DEFAULT_TOKEN_REFRESH_LEAD_MS;
    this.preserveCursorsOnReconnect = options.preserveCursorsOnReconnect ?? true;
    this.waitForHello =
      options.waitForHello !== undefined
        ? options.waitForHello
        : Boolean(options.validateHello);
    this.strictFrames = options.strictFrames ?? false;
    this.handshakeTimeoutMs = options.handshakeTimeoutMs ?? 0;
    this.maxReconnectAttempts = options.maxReconnectAttempts ?? Infinity;
    this.stableResetMs = options.stableResetMs ?? 0;
    this.disconnectOnOffline = options.disconnectOnOffline ?? false;
    this.idleCloseMs = options.idleCloseMs ?? DEFAULT_IDLE_CLOSE_MS;
    // A socket must never extend the lifetime of a CLI or server process.
    this.allowQuietIdle = options.idleCloseMs === undefined &&
      typeof window !== "undefined" && typeof document !== "undefined";
    this.compactStreams = options.compactStreams !== false;
    if (options.streamPings) this.streamPacing = new StreamPacing();
    this.pingIntervalMs = options.pingIntervalMs ?? DEFAULT_PING_INTERVAL_MS;
    this.useRecoveryBackoff = options.baseBackoffMs === undefined;
    this.baseBackoffMs = options.baseBackoffMs ?? DEFAULT_BASE_BACKOFF_MS;
    this.maxBackoffMs = options.maxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS;
    this.authTimeoutMs = options.authTimeoutMs ?? DEFAULT_AUTH_TIMEOUT_MS;
    this.rpcTimeoutMs = options.rpcTimeoutMs ?? DEFAULT_RPC_TIMEOUT_MS;
    this.disconnectOnBackground = options.disconnectOnBackground ?? false;
    this.lifecycleAdapter =
      options.lifecycle !== undefined ? options.lifecycle : createDefaultBrowserLifecycle();
    const makeFnEndpoint = (kind: "query" | "mutation" | "action") => {
      const ep = new URL(buildLiveHttpEndpoint(this.url, this.project, `/fn/${kind}`));
      if (this.hub && this.hub !== DEFAULT_HUB) ep.searchParams.set("hub", this.hub);
      if (this.shardKey) ep.searchParams.set("shardKey", this.shardKey);
      return ep.toString();
    };
    this.fnEndpoints = {
      query: makeFnEndpoint("query"),
      mutation: makeFnEndpoint("mutation"),
      action: makeFnEndpoint("action"),
    };
    this.baseHeaders = {
      ...(this.customHeaders ?? {}),
      "Content-Type": "application/json",
      Accept: "application/json",
      ...(this.publishableKey ? { "X-Andromedus-Publishable-Key": this.publishableKey } : {}),
    };
  }

  // -------------------------------------------------------------------------
  // Inspection & observers
  // -------------------------------------------------------------------------

  getStatus(): LiveConnectionStatus {
    return this.status;
  }

  getAuthState(): LiveAuthState {
    return this.authState;
  }

  getTopicSeq(topic: string): number | undefined {
    return this.topicSeq.get(topic);
  }

  /** Reset all tracked per-topic replay sequence cursors (e.g. on scope revocation or account change). */
  clearTopicCursors(): void {
    this.topicSeq.clear();
  }

  /**
   * Schedule proactive token refresh ahead of `expiresAtMs` (or clear any scheduled refresh when `null`).
   * Useful when grant expiry comes from an out-of-band token response rather than JWT `exp` or `hello.expiresAt`.
   */
  scheduleTokenRefreshAt(expiresAtMs: number | null): void {
    this.scheduledTokenExpiresAt =
      typeof expiresAtMs === "number" && Number.isFinite(expiresAtMs) ? expiresAtMs : null;
    if (this.ws && this.ws.readyState === WS_OPEN) {
      this.scheduleProactiveRefresh(this.scheduledTokenExpiresAt);
    }
  }

  getPresence<T = Record<string, unknown>>(topic: string): LivePresencePeer<T>[] {
    return (this.topicPeers.get(topic) ?? []) as LivePresencePeer<T>[];
  }

  onStatus(listener: StatusListener): () => void {
    this.statusListeners.add(listener);
    listener(this.status);
    return () => {
      this.statusListeners.delete(listener);
    };
  }

  onAuth(listener: AuthListener): () => void {
    this.authListeners.add(listener);
    listener(this.authState);
    return () => {
      this.authListeners.delete(listener);
    };
  }

  onError(listener: ErrorListener): () => void {
    this.errorListeners.add(listener);
    return () => {
      this.errorListeners.delete(listener);
    };
  }

  /** Replace the dynamic token provider without tearing down an active connection. */
  setTokenProvider(getToken: TokenProvider | undefined): void {
    if (getToken !== this.getTokenFn) {
      this.directScope++;
      this.tokenEpoch++;
      this.pendingToken = undefined;
      this.getTokenFn = getToken;
      this.resetCompute();
      if (this.docs.size) {
        for (const doc of [...this.docs.values()]) doc.dispose();
        this.cacheScope = ++nextCacheScope;
      }
      for (const listener of this.scopeListeners) listener();
    }
  }

  // -------------------------------------------------------------------------
  // Lifecycle control
  // -------------------------------------------------------------------------

  connect(): void {
    this.explicitlyConnected = true;
    this.stoppedByClose = false;
    this.pausedForBackground = false;
    this.pausedForOffline = false;
    this.reconnectAttempt = 0;
    this.clearIdleCloseTimer();
    this.attachLifecycle();
    if (!this.ws || this.ws.readyState === WS_CLOSED) {
      this.openConnection();
    }
  }

  /** Reset reconnect backoff and resume connecting (or ping if already open). */
  wake(): void {
    this.reconnectAttempt = 0;
    this.pausedForOffline = false;
    this.pausedForBackground = false;
    if (!this.shouldBeConnected()) return;
    if (!this.ws || this.ws.readyState === WS_CLOSED) {
      this.openConnection();
    } else if (this.ws.readyState === WS_OPEN) {
      this.sendPingWithWatchdog();
    }
  }

  /** Reset reconnect backoff and force a fresh WebSocket connection. */
  reconnect(): void {
    this.stoppedByClose = false;
    this.pausedForOffline = false;
    this.pausedForBackground = false;
    this.reconnectNow();
  }

  disconnect(options?: { discardSession?: boolean }): void {
    this.explicitlyConnected = false;
    this.stoppedByClose = false;
    this.wsRpcActivated = false;
    this.lastHttpRead = undefined;
    this.sameTurnRead = undefined;
    this.lastAutoHttpFnAt = 0;
    this.autoWsWarm = false;
    this.pausedForBackground = false;
    this.pausedForOffline = false;
    this.serverSupportsRpc = false;
    this.hasConnectedOnce = false;
    this.connectGeneration += 1;
    this.abortTokenFetch();
    this.abortPendingOverlap("client_disconnect");
    this.clearReconnectTimer();
    this.clearPingTimer();
    this.clearIdleCloseTimer();
    this.clearTokenRefreshTimer();
    this.clearHandshakeTimer();
    this.clearStableResetTimer();
    this.detachLifecycle();
    this.awaitingInitialMessageAuth = false;
    this.awaitingHello = false;
    this.receivedHello = false;
    this.handshakeCompleted = false;
    this.handshakeSubscribed = false;
    this.needsPostOpenAuth = false;
    this.lastSocketAuthError = null;

    const ws = this.ws;
    this.ws = null;
    if (ws && (ws.readyState === WS_OPEN || ws.readyState === WS_CONNECTING)) {
      ws.close(1000, "client_disconnect");
    }
    this.rejectPendingAuth(new AndromedusError("unavailable", "Connection closed before auth completed."));
    this.rejectPendingRpcs(new AndromedusError("network", "WebSocket closed while waiting for RPC response."));
    this.rejectReadyWaiters(new AndromedusError("network", "WebSocket closed while waiting for RPC response."));
    this.setStatus("idle");
    if (options?.discardSession) {
      this.directScope++;
      this.resetCompute();
      this.closeStreams();
      for (const doc of [...this.docs.values()]) doc.dispose();
      this.tokenEpoch++;
      this.pendingToken = undefined;
      this.getTokenFn = undefined;
      this.currentToken = this.lastRefreshedToken = null;
      this.streamSubject = undefined;
      this.scheduledTokenExpiresAt = null;
      this.setAuthState(INITIAL_AUTH_STATE);
      this.cacheScope = ++nextCacheScope;
      this.topicSeq.clear();
      this.topicPeers.clear();
      for (const listener of this.scopeListeners) listener();
    }
  }

  // -------------------------------------------------------------------------
  // Live documents
  // -------------------------------------------------------------------------

  private readonly docs = new Map<string, LiveDoc<any>>();

  /**
   * Opens a live document: JSON that every connected client shares, that can
   * be edited offline and that is saved as it changes. Asking for the same id
   * again returns the same document. Call `close()` once for every `doc()`.
   */
  doc<T extends object = DocObject>(id: string, options?: LiveDocOptions): LiveDoc<T> {
    const open = this.docs.get(id);
    if (open) return open.retain() as LiveDoc<T>;
    const endpoint = new URL(buildLiveHttpEndpoint(this.url, this.project, "/docs/ws"));
    let credential: string | null = null;
    const doc: LiveDoc<T> = new LiveDoc<T>(id, {
      authorize: async () => {
        const epoch = this.tokenEpoch;
        const token = await this.readToken();
        if (epoch !== this.tokenEpoch || this.docs.get(id) !== doc) {
          throw new AndromedusError("unauthorized", "Document session changed.");
        }
        this.replaceToken(token, { preserveCursors: true });
        credential = token;
        const sub = jwtPayload(token)?.sub;
        return typeof sub === "string" && sub ? sub : null;
      },
      scope: endpoint.origin + endpoint.pathname,
      lifecycle: this.lifecycleAdapter,
      connect: (name, clients) => this.openDocSocket(endpoint.pathname, name, clients, credential),
      closed: () => { if (this.docs.get(id) === doc) this.docs.delete(id); },
    }, options);
    this.docs.set(id, doc);
    return doc;
  }

  private async openDocSocket(pathname: string, id: string, clients: string[], token: string | null): Promise<WebSocketLike> {
    const auth = this.authTransport === "header" || this.authTransport === "query" ? this.authTransport : "subprotocol";
    const { wsUrl, protocols, headers, fallbackProtocols } = this.buildSocketUpgradeParams(token, auth);
    const url = new URL(wsUrl);
    url.pathname = pathname;
    url.searchParams.delete("hub");
    url.searchParams.delete("shardKey");
    url.searchParams.set("doc", id);
    url.searchParams.set("clients", clients.slice(0, 16).join(","));
    return createSocketWithFallback(this.resolveWebSocketCtor(), url.toString(), protocols, headers, fallbackProtocols).ws;
  }

  /** Disconnect, abort any in-flight token fetch, and release all listeners and subscriptions. */
  dispose(): void {
    this.directScope++;
    this.resetCompute();
    this.disconnect();
    for (const doc of [...this.docs.values()]) doc.dispose();
    this.closeStreams();
    this.eventListeners.clear();
    this.resyncListeners.clear();
    this.presenceListeners.clear();
    this.statusListeners.clear();
    this.authListeners.clear();
    this.errorListeners.clear();
    this.querySubs.clear();
    this.watches.clear();
    this.localPresence.clear();
  }

  // -------------------------------------------------------------------------
  // Auth & in-band token refresh
  // -------------------------------------------------------------------------

  private clearAuthAndReconnectOnSignOut(hadAuth: boolean): void {
    this.lastRefreshedToken = null;
    this.needsPostOpenAuth = false;
    this.awaitingInitialMessageAuth = false;
    this.lastSocketAuthError = null;
    this.rejectPendingAuth(
      new AndromedusError("unauthorized", "Signed out before authentication completed."),
    );
    this.clearTokenRefreshTimer();
    const wasAuthenticated = this.authState.authenticated;
    this.setAuthState(INITIAL_AUTH_STATE);

    if (
      (hadAuth || wasAuthenticated) &&
      ((this.ws && (this.ws.readyState === WS_OPEN || this.ws.readyState === WS_CONNECTING)) ||
        this.status === "connecting" ||
        this.status === "reconnecting")
    ) {
      // Reconnect anonymously so the server immediately drops the old user session
      // and revokes privileged topic subscriptions.
      this.reconnectNow(
        new AndromedusError("unauthorized", "Signed out while waiting for RPC response."),
      );
    }
  }

  async setToken(token: string | null): Promise<LiveAuthState> {
    if (!this.hasResolvedToken || (!token && !this.currentToken)) this.directScope++;
    this.tokenEpoch++;
    this.pendingToken = undefined;
    this.stoppedByClose = false;
    const hadToken = Boolean(this.currentToken);
    const prevSub = jwtPayload(this.currentToken)?.sub;
    const nextSub = jwtPayload(token)?.sub;
    // An unresolved provider must not carry edits into an explicitly set session.
    if (!this.hasResolvedToken && (this.docs.size || this.streams.size || this.jobWatches.size)) {
      this.resetCompute();
      this.closeStreams();
      for (const doc of [...this.docs.values()]) doc.dispose();
      this.cacheScope = ++nextCacheScope;
      for (const listener of this.scopeListeners) listener();
    }
    const preserveCursorsForOverlap =
      this.tokenRotation === "reconnect-overlap" &&
      Boolean(token) &&
      prevSub === nextSub &&
      Boolean(this.ws && (this.ws.readyState === WS_OPEN || this.ws.readyState === WS_CONNECTING));

    if (preserveCursorsForOverlap) {
      this.replaceToken(token, { preserveCursors: true });
    } else {
      this.replaceToken(token);
    }

    if (!token) {
      this.clearAuthAndReconnectOnSignOut(hadToken);
      return this.authState;
    }

    if (this.tokenRotation === "reconnect-overlap") {
      if (this.ws && (this.ws.readyState === WS_OPEN || this.ws.readyState === WS_CONNECTING)) {
        return this.rotateTokenWithOverlap(token);
      }
      if (this.shouldBeConnected()) {
        this.openConnection();
      }
      return this.authState;
    }

    if (this.ws && this.ws.readyState === WS_OPEN) {
      return this.sendInBandAuth(token);
    }

    if (this.ws && this.ws.readyState === WS_CONNECTING) {
      this.needsPostOpenAuth = true;
      return this.enqueuePendingAuth();
    }

    if (this.shouldBeConnected()) {
      this.openConnection();
    }

    return this.authState;
  }

  async refreshAuth(): Promise<LiveAuthState> {
    if (this.inflightRefreshPromise) {
      return this.inflightRefreshPromise;
    }

    const run = (async (): Promise<LiveAuthState> => {
      if (this.getTokenFn) {
        const nextToken = await this.readToken();
        this.lastRefreshedToken = this.currentToken;
        return this.setToken(nextToken ?? null);
      }
      if (this.currentToken && this.ws && this.ws.readyState === WS_OPEN) {
        if (this.tokenRotation === "reconnect-overlap") {
          return this.rotateTokenWithOverlap(this.currentToken);
        }
        return this.sendInBandAuth(this.currentToken);
      }
      return this.authState;
    })();

    this.inflightRefreshPromise = run;
    try {
      return await run;
    } finally {
      if (this.inflightRefreshPromise === run) {
        this.inflightRefreshPromise = null;
      }
    }
  }

  // -------------------------------------------------------------------------
  // Subscriptions & presence
  // -------------------------------------------------------------------------

  private readonly streams = new Map<string, { key?: string; replaced?: boolean; dictionary?: StreamDictionary; readyOn?: WebSocketLike | null; receive: (samples: readonly StreamSample[]) => void; close(): void }>();

  // A lost connection can still occupy its slot until the relay observes the close.
  // Retry only a previously acknowledged stream, within the original handshake.
  private readonly streamRejoins = new Map<string, { attempts: number; timer?: ReturnType<typeof setTimeout> }>();

  private retryStreamRejoin(topic: string) {
    const ws = this.ws;
    const stream = this.streams.get(topic);
    if (!ws || !stream?.readyOn || stream.readyOn === ws || this.handshakeCompleted ||
        !this.handshakeExpectedTopics.has(topic) || this.handshakeAckedTopics.has(topic)) return;
    const retry = this.streamRejoins.get(topic) ?? { attempts: 0 };
    if (retry.timer !== undefined || retry.attempts >= 3) return;
    const delay = Math.max(100, Math.min(this.maxBackoffMs, this.baseBackoffMs * 2 ** retry.attempts));
    retry.attempts++;
    retry.timer = setTimeout(() => {
      retry.timer = undefined;
      if (this.ws !== ws || this.streams.get(topic) !== stream || this.handshakeAckedTopics.has(topic) ||
          !this.streamSessionReady() || this.awaitingHello || this.awaitingInitialMessageAuth) return;
      this.sendMessage(this.subscription(topic, this.handshakeRequestedSince.get(topic)));
    }, delay);
    this.streamRejoins.set(topic, retry);
  }

  private closeStreams() {
    for (const stream of this.streams.values()) stream.close();
  }

  // The selected credential can change before the server acknowledges it.
  // Compare the intended subject with the server identity, including on a
  // newly opened stream after failed in-band auth. Cache parsing off the hot path.
  private streamSubject?: unknown;
  private streamSessionReady() {
    if (!this.authState.user || this.pendingAuthRequests.length || this.lastSocketAuthError) return false;
    if (this.streamSubject === undefined) this.streamSubject = jwtPayload(this.currentToken)?.sub ?? null;
    return this.streamSubject === this.authState.user.id;
  }

  /** Ephemeral authenticated room. Send absolute snapshots, never durable events.
   * Any signed-in project user can join unless scoped topic claims restrict auth:stream:.
   * The rate budget of 30 updates/sec is shared by all rooms on this connection. */
  stream(room: string, options: { hz?: number; restricted?: boolean; onBatch(samples: readonly StreamSample[]): void }) {
    if (!/^[A-Za-z0-9_-]{1,64}$/.test(room)) throw new Error("Invalid stream room.");
    const topic = STREAM_PREFIX + (options.restricted ? "locked:" : "") + room;
    const header = streamHeader(topic);
    const hz = options.hz ?? 10;
    if (!Number.isFinite(hz) || hz < 1 || hz > 30) throw new RangeError("Choose a stream rate between 1 and 30 Hz.");
    if (this.isTopicActive(topic)) throw new Error("Already streaming this room.");
    let closed = false;
    const sender = streamSender(header, hz, () => {
      const socket = this.ws;
      if (closed || !socket || this.streams.get(topic)?.readyOn !== socket ||
          !this.streamSessionReady() || socket.readyState !== WS_OPEN || this.awaitingHello ||
          this.awaitingInitialMessageAuth || (socket.bufferedAmount ?? 0) > 16384) return null;
      return socket;
    }, () => this.currentToken, this.streamPacing);
    let unsubscribe: (() => void) | undefined;
    const close = () => {
      if (closed) return;
      closed = true;
      sender.clear();
      clearTimeout(this.streamRejoins.get(topic)?.timer);
      this.streamRejoins.delete(topic);
      this.streams.delete(topic);
      unsubscribe?.();
    };
    // A per-stream nonce survives socket replacement, never a new stream
    // or another tab. Without Web Crypto the usual bounded retries apply.
    const random = globalThis.crypto?.getRandomValues?.(new Uint8Array(16));
    const key = random && Array.from(random, byte => byte.toString(16).padStart(2, "0")).join("");
    this.streams.set(topic, { key, receive: options.onBatch, close });
    unsubscribe = this.subscribe(topic, { onEvent: () => {} });
    if (closed) unsubscribe();
    return { send: sender.send, close };
  }

  private subscription(topic: string, since?: number, overlap = false) {
    const streamKey = this.streams.get(topic)?.key;
    return { type: "subscribe" as const, topic, ...(since !== undefined ? { since } : {}),
      ...(streamKey ? { streamKey } : {}),
      ...(!overlap && this.compactStreams && topic.startsWith(STREAM_PREFIX) ? { streamVersion: 2 as const, streamPairs: true } : {}) };
  }

  private receiveStream(raw: unknown) {
    if (!this.streams.size || !this.streamSessionReady()) return;
    const bytes = raw instanceof ArrayBuffer ? new Uint8Array(raw) : raw instanceof Uint8Array ? raw : undefined;
    if (!bytes) return;
    const batch = readStreamBatch(bytes, topic => this.streams.get(topic)?.dictionary);
    if (!batch) return;
    const stream = this.streams.get(batch.topic);
    if (!stream?.readyOn || stream.readyOn !== this.ws) return;
    if (batch.previous) {
      const socket = this.ws, token = this.currentToken;
      stream.receive(batch.previous);
      // User callbacks can close the stream, disconnect or change accounts.
      if (this.streams.get(batch.topic) !== stream || this.ws !== socket ||
          this.currentToken !== token || !this.streamSessionReady()) return;
    }
    stream.receive(batch.samples);
  }

  subscribe<T = unknown, TPresence = Record<string, unknown>>(
    topic: string,
    handlers: SubscribeHandlers<T, TPresence>,
  ): () => void {
    const wasActive = this.isTopicActive(topic);
    const since = handlers.since;
    if (since !== undefined && Number.isSafeInteger(since) && since >= 0) {
      if (!wasActive) {
        this.topicSeq.set(topic, since);
      } else {
        const observed = this.topicSeq.get(topic);
        if (observed !== undefined && observed > since) handlers.onResync?.(topic, observed);
      }
    }
    const wrappedEvent = handlers.onEvent as EventListener | undefined;
    const wrappedPresence = handlers.onPresence as PresenceListener | undefined;

    if (wrappedEvent) {
      let set = this.eventListeners.get(topic);
      if (!set) this.eventListeners.set(topic, (set = new Set()));
      set.add(wrappedEvent);
    }
    if (handlers.onResync) {
      let set = this.resyncListeners.get(topic);
      if (!set) this.resyncListeners.set(topic, (set = new Set()));
      set.add(handlers.onResync);
    }
    if (wrappedPresence) {
      let set = this.presenceListeners.get(topic);
      if (!set) this.presenceListeners.set(topic, (set = new Set()));
      set.add(wrappedPresence);
      const existing = this.topicPeers.get(topic);
      if (existing) handlers.onPresence?.(existing as LivePresencePeer<TPresence>[]);
    }

    this.ensureConnected();
    if (
      !wasActive &&
      this.ws?.readyState === WS_OPEN &&
      !this.awaitingInitialMessageAuth &&
      !this.awaitingHello
    ) {
      const since = this.topicSeq.get(topic);
      this.sendMessage(this.subscription(topic, since));
      const presenceData = this.localPresence.get(topic);
      if (presenceData) {
        this.sendMessage({ type: "presence", topic, data: presenceData });
      }
    }

    return () => {
      if (wrappedEvent) this.eventListeners.get(topic)?.delete(wrappedEvent);
      if (handlers.onResync) this.resyncListeners.get(topic)?.delete(handlers.onResync);
      if (wrappedPresence) {
        this.presenceListeners.get(topic)?.delete(wrappedPresence);
        if ((this.presenceListeners.get(topic)?.size ?? 0) === 0 && !this.localPresence.has(topic)) {
          this.topicPeers.delete(topic);
        }
      }
      if (!this.isTopicActive(topic)) {
        this.localPresence.delete(topic);
        this.topicPeers.delete(topic);
        if (this.handshakeExpectedTopics.delete(topic)) {
          this.handshakeAckedTopics.delete(topic);
          this.handshakeRequestedSince.delete(topic);
          this.maybeCompleteHandshake();
        }
        if (this.ws?.readyState === WS_OPEN) {
          this.sendMessage({ type: "unsubscribe", topic });
        }
        this.maybeScheduleIdleClose();
      }
    };
  }

  /** Update local presence for a topic, send `{ type: "presence" }` when subscribed and ready, and re-publish on reconnect. */
  sendPresence<T extends Record<string, unknown> = Record<string, unknown>>(
    topic: string,
    data: T,
  ): void {
    this.localPresence.set(topic, data);
    if (
      this.isTopicActive(topic) &&
      this.ws?.readyState === WS_OPEN &&
      !this.awaitingInitialMessageAuth &&
      !this.awaitingHello
    ) {
      this.sendMessage({ type: "presence", topic, data });
    }
  }

  joinPresence<T extends Record<string, unknown> = Record<string, unknown>>(
    topic: string,
    initialData: T,
    listener: PresenceListener<T>,
  ): PresenceHandle<T> {
    const wasActive = this.isTopicActive(topic);
    const wrappedListener = listener as PresenceListener;
    let set = this.presenceListeners.get(topic);
    if (!set) this.presenceListeners.set(topic, (set = new Set()));
    set.add(wrappedListener);
    this.localPresence.set(topic, initialData);

    const existing = this.topicPeers.get(topic);
    if (existing) listener(existing as LivePresencePeer<T>[]);

    this.ensureConnected();
    if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth && !this.awaitingHello) {
      if (!wasActive) {
        const since = this.topicSeq.get(topic);
        this.sendMessage(this.subscription(topic, since));
      }
      this.sendMessage({ type: "presence", topic, data: initialData });
    }

    let left = false;
    return {
      update: (data: T) => {
        if (left) return;
        this.localPresence.set(topic, data);
        if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth && !this.awaitingHello) {
          this.sendMessage({ type: "presence", topic, data });
        }
      },
      leave: () => {
        if (left) return;
        left = true;
        this.presenceListeners.get(topic)?.delete(wrappedListener);
        if ((this.presenceListeners.get(topic)?.size ?? 0) === 0) {
          this.localPresence.delete(topic);
          this.topicPeers.delete(topic);
        }
        if (!this.isTopicActive(topic)) {
          if (this.handshakeExpectedTopics.delete(topic)) {
            this.handshakeAckedTopics.delete(topic);
            this.handshakeRequestedSince.delete(topic);
            this.maybeCompleteHandshake();
          }
          if (this.ws?.readyState === WS_OPEN) {
            this.sendMessage({ type: "unsubscribe", topic });
          }
          this.maybeScheduleIdleClose();
        }
      },
    };
  }

  /**
   * Server-managed reactive query subscription over the persistent WebSocket.
   * Receives initial snapshot and predicate-matched server-pushed updates without
   * HTTP polling or unrelated-table refetches, and automatically resumes on reconnect.
   */
  watchQuery<Ref extends FunctionReference<"query", "public", any, any>>(
    ref: Ref,
    args: FunctionArgs<Ref>,
    onUpdate: (value: FunctionReturnType<Ref>) => void,
    onError?: (error: AndromedusError) => void,
  ): () => void {
    const path = getFunctionPath(ref);
    // Snapshot JSON arguments once so mutations by the caller cannot change a
    // shared subscription when the socket reconnects.
    const safeArgs = JSON.parse(JSON.stringify(args && typeof args === "object" && !Array.isArray(args) ? args : {}));
    const key = canonicalizeArgsKey([this.cacheScope, path, safeArgs]);
    const listener = { update: onUpdate, error: onError };
    let watch = this.watches.get(key);
    if (!watch) {
      const group: NonNullable<ReturnType<typeof this.watches.get>> = {
        listeners: new Set(), close: () => {},
      };
      this.watches.set(key, group);
      group.close = this.openWatch(path, safeArgs, (value) => {
        group.snapshot = { value };
        for (const item of [...group.listeners]) item.update(value);
      }, (error) => {
        group.snapshot = undefined;
        let unhandled = false;
        for (const item of [...group.listeners]) {
          if (item.error) item.error(error);
          else unhandled = true;
        }
        if (unhandled) this.emitError(error);
      });
      watch = group;
    }
    watch.listeners.add(listener);
    const snapshot = watch.snapshot;
    if (snapshot) queueMicrotask(() => {
      if (this.watches.get(key) === watch && watch.snapshot === snapshot && watch.listeners.has(listener)) {
        listener.update(snapshot.value as FunctionReturnType<Ref>);
      }
    });
    return () => {
      if (!watch.listeners.delete(listener) || watch.listeners.size) return;
      if (this.watches.get(key) !== watch) return;
      this.watches.delete(key);
      watch.close();
    };
  }

  private openWatch(path: string, safeArgs: Record<string, unknown>,
    onUpdate: (value: unknown) => void, onError: (error: AndromedusError) => void) {
    const subId = `q${++this.nextQuerySubId}`;
    this.querySubs.set(subId, { path, args: safeArgs, onUpdate, onError });
    this.ensureConnected();
    if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth && !this.awaitingHello) {
      this.sendMessage({ type: "query_subscribe", subId, path, args: safeArgs });
    }
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      this.querySubs.delete(subId);
      if (this.ws?.readyState === WS_OPEN) {
        this.sendMessage({ type: "query_unsubscribe", subId });
      }
      this.maybeScheduleIdleClose();
    };
  }

  // -------------------------------------------------------------------------
  // Phase 2 Typed Function RPC (query / mutation / action)
  // -------------------------------------------------------------------------

  async query<Ref extends FunctionReference<"query", "public", any, any>>(
    ref: Ref,
    ...args: OptionalArgsTuple<FunctionArgs<Ref>>
  ): Promise<FunctionReturnType<Ref>> {
    const res = await this.invokeFunction<FunctionReturnType<Ref>>("query", ref, args[0]);
    return res.value;
  }

  async querySnapshot<R extends SnapshotRefs>(refs: R, args: SnapshotArgs<R>): Promise<SnapshotResult<R>> {
    const [ref, input] = snapshotQuery(refs, args);
    return (await this.queryWithMeta(ref, input)).value;
  }

  /** Supply the same operation ID and arguments again after a lost response. */
  async mutationWithId<Ref extends FunctionReference<"mutation", "public", any, any>>(
    id: string,
    ref: Ref,
    args: FunctionArgs<Ref>,
  ): Promise<FunctionReturnType<Ref>> {
    if (!id.trim()) throw new AndromedusError("invalid", "A stable operation ID is required.");
    return (await this.invokeFunction<FunctionReturnType<Ref>>("mutation", ref, args, { idempotencyKey: id }))
      .value;
  }

  async queryWithMeta<Ref extends FunctionReference<"query", "public", any, any>>(
    ref: Ref,
    args?: FunctionArgs<Ref>,
    opts?: { signal?: AbortSignal; subscription?: string; hub?: string; shardKey?: string },
  ): Promise<{ value: FunctionReturnType<Ref>; tables: string[]; reactivity?: QueryReactivitySpec; tableSeq?: Record<string, number> }> {
    const res = await this.invokeFunction<FunctionReturnType<Ref>>("query", ref, args, {
      ...opts,
      withMeta: true,
    });
    return {
      value: res.value,
      tables: res.tables ?? [],
      ...(res.tableSeq ? { tableSeq: res.tableSeq } : {}),
      ...(res.reactivity !== undefined ? { reactivity: res.reactivity } : {}),
    };
  }

  async mutation<Ref extends FunctionReference<"mutation", "public", any, any>>(
    ref: Ref,
    ...args: OptionalArgsTuple<FunctionArgs<Ref>>
  ): Promise<FunctionReturnType<Ref>> {
    const res = await this.invokeFunction<FunctionReturnType<Ref>>("mutation", ref, args[0]);
    return res.value;
  }

  /** Local guard only. The server must independently verify the signed subject. */
  hasTokenSubject(userId: string): boolean {
    return !!userId && jwtPayload(this.currentToken)?.sub === userId;
  }

  /** Execute one queued write, failing closed if the session changed while offline. */
  async queuedMutation<Ref extends FunctionReference<"mutation", "public", any, any>>(
    ref: Ref,
    args: FunctionArgs<Ref>,
    expectedScope: number,
    idempotencyKey?: string,
    journal?: { userId: string; expiresAt: number },
  ): Promise<FunctionReturnType<Ref>> {
    if (expectedScope !== this.cacheScope) {
      throw new AndromedusError("unauthorized", "Queued mutation belongs to a different session.");
    }
    const res = await this.invokeFunction<FunctionReturnType<Ref>>("mutation", ref, args, {
      expectedScope, idempotencyKey, journal,
      signal: journal ? AbortSignal.timeout(30_000) : undefined,
    });
    return res.value;
  }

  async action<Ref extends FunctionReference<"action", "public", any, any>>(
    ref: Ref,
    ...args: OptionalArgsTuple<FunctionArgs<Ref>>
  ): Promise<FunctionReturnType<Ref>> {
    const res = await this.invokeFunction<FunctionReturnType<Ref>>("action", ref, args[0]);
    return res.value;
  }

  /** Run a CPU-bounded handler once on the global hub. No automatic replay. */
  async compute<Ref extends FunctionReference<"action", "public", any, any>>(
    ref: Ref,
    ...args: OptionalArgsTuple<FunctionArgs<Ref>>
  ): Promise<FunctionReturnType<Ref>> {
    const response = await this.invokeFunction<FunctionReturnType<Ref>>("compute", ref, args[0], { op: "run" });
    return response.value;
  }

  private async readJob<T>(op: "get" | "cancel", id: ComputeJobId<T>, signal?: AbortSignal): Promise<ComputeJob<T>> {
    if (typeof id !== "string" || !id.trim()) throw new AndromedusError("invalid", "A job ID is required.");
    const { value } = await this.invokeFunction("compute", id, undefined, { op, signal });
    return parseComputeJob<T>(value, id);
  }

  readonly jobs = {
    start: async <Ref extends FunctionReference<"action", "public", any, any>>(
      ref: Ref,
      ...args: [...OptionalArgsTuple<FunctionArgs<Ref>>, options?: { idempotencyKey?: string }]
    ): Promise<ComputeJob<FunctionReturnType<Ref>>> => {
      const key = args[1]?.idempotencyKey;
      if (key !== undefined && (typeof key !== "string" || !key.trim() || key.length > 128)) {
        throw new AndromedusError("invalid", "Use a non-empty idempotency key of at most 128 characters.");
      }
      const { value } = await this.invokeFunction("compute", ref, args[0], { op: "start", idempotencyKey: key });
      return parseComputeJob<FunctionReturnType<Ref>>(value);
    },
    get: <T = unknown>(id: ComputeJobId<T>) => this.readJob("get", id),
    cancel: <T = unknown>(id: ComputeJobId<T>) => this.readJob("cancel", id),
    /** Poll until terminal state, unsubscribe, account change or an unrecoverable error. */
    watch: <T = unknown>(id: ComputeJobId<T>, onJob: (job: ComputeJob<T>) => void, onError?: ErrorListener) =>
      watchComputeJob<T>(this.jobWatches, signal => this.readJob("get", id, signal), onJob,
        onError ?? (error => this.emitError(error))),
  };

  private async invokeFunction<T>(
    kind: "query" | "mutation" | "action" | "compute",
    fnRefOrPath: FunctionReference<any, any, any, any> | string,
    args?: unknown,
    opts?: {
      signal?: AbortSignal;
      op?: "run" | "start" | "get" | "cancel";
      subscription?: string;
      expectedScope?: number;
      idempotencyKey?: string;
      journal?: { userId: string; expiresAt: number };
      withMeta?: boolean;
      hub?: string;
      shardKey?: string;
    },
  ): Promise<{
    value: T;
    tableSeq?: Record<string, number>;
    tables?: string[];
    invalidatedTables?: string[];
    reactivity?: QueryReactivitySpec;
  }> {
    // A suspended tab may resume before its idle timer gets a chance to run.
    if (this.quietIdleUntil && Date.now() >= this.quietIdleUntil && !this.hasActiveWork()) {
      this.disconnect();
    }
    const path = getFunctionPath(fnRefOrPath);
    const computeScope = this.computeScope;
    const effectiveHub = opts?.hub?.trim() || this.hub;
    const effectiveShardKey = opts?.shardKey !== undefined ? opts.shardKey : this.shardKey;
    const hasRoutingOverride =
      effectiveHub !== this.hub || effectiveShardKey !== this.shardKey;
    const requiresHttp = Boolean(opts?.journal || opts?.subscription || hasRoutingOverride);

    // Prefer an existing edge cache opportunity over opening a socket.
    // This hint only selects a transport. Never serve a value from it.
    const autoRead = this.transport === "auto" && kind === "query" && !requiresHttp && !opts?.idempotencyKey;
    // Only plain automatic queries share a wire call. Explicit transports,
    // metadata, cancellation and subscriptions keep independent lifetimes.
    const share = autoRead && !opts && !this.getTokenFn;
    const pending = share ? this.sameTurnRead : undefined;
    const previous = this.lastHttpRead;
    let candidateBody: string | undefined;
    if (pending?.path === path || (autoRead && previous?.path === path && previous.until > Date.now())) {
      candidateBody = JSON.stringify({
        path, args: args ?? {},
        ...(effectiveHub && effectiveHub !== DEFAULT_HUB && { hub: effectiveHub }),
        ...(effectiveShardKey && { shardKey: effectiveShardKey }),
      });
    }
    const join = pending && pending.body === candidateBody && pending.scope === this.cacheScope &&
      pending.token === this.currentToken ? pending : undefined;
    const repeatRead = join || (candidateBody !== undefined && candidateBody === previous?.body && previous.until > Date.now());
    if (kind !== "query") {
      this.lastHttpRead = undefined;
      this.sameTurnRead = undefined;
    }

    if (kind !== "compute" && !requiresHttp && !repeatRead) {
      if (this.transport === "ws") {
        return this.invokeFunctionViaWs<T>(kind, path, args, opts);
      }
      if (
        this.transport === "auto" &&
        this.ws?.readyState === WS_OPEN &&
        !this.awaitingInitialMessageAuth &&
        !this.awaitingHello &&
        this.serverSupportsRpc
      ) {
        this.clearIdleCloseTimer();
        return this.invokeFunctionViaWs<T>(kind, path, args, opts).finally(() => {
          if (this.pendingRpcs.size === 0 && !this.hasActiveWork()) {
            this.maybeScheduleIdleClose();
          }
        });
      }
      if (
        this.transport === "auto" &&
        !this.ws &&
        !this.autoWsWarm &&
        !this.stoppedByClose &&
        !this.pausedForOffline &&
        !this.pausedForBackground &&
        this.idleCloseMs > 0 &&
        Number.isFinite(this.idleCloseMs)
      ) {
        const nowMs = Date.now();
        const isRepeatSession = this.lastAutoHttpFnAt > 0 && nowMs - this.lastAutoHttpFnAt <= 30_000;
        this.lastAutoHttpFnAt = nowMs;
        const canOpenWs =
          Boolean(this.wsCtor) ||
          (typeof globalThis.WebSocket === "function" &&
            typeof window !== "undefined" &&
            typeof document !== "undefined");
        if (isRepeatSession && canOpenWs) {
          this.autoWsWarm = true;
          this.ensureConnected();
          this.maybeScheduleIdleClose();
        }
      }
    }

    const fetchFn = this.fetchImpl ?? globalThis.fetch?.bind(globalThis);
    if (!fetchFn) {
      throw new AndromedusError(
        "unavailable",
        "No `fetch` implementation available. Pass `fetch` in AndromedusClientOptions.",
      );
    }

    let token = this.currentToken;
    if (this.getTokenFn) {
      let prevToken: string | null = null;
      let hadAuth = false;
      try {
        const initialScope = this.cacheScope;
        token = await this.readToken();
        if (initialScope !== this.cacheScope && token !== this.currentToken) {
          throw new AndromedusError("unauthorized", "Session changed during request.");
        }
        prevToken = this.currentToken;
        hadAuth = Boolean(prevToken) || this.authState.authenticated;
        this.replaceToken(token);
        if (opts?.expectedScope !== undefined && opts.expectedScope !== this.cacheScope) {
          throw new AndromedusError("unauthorized", "Queued mutation belongs to a different session.");
        }
      } catch (err) {
        throw err instanceof AndromedusError
          ? err
          : new AndromedusError(
              "unauthorized",
              err instanceof Error ? err.message : "Failed to fetch auth token.",
              { cause: err },
            );
      }
      if (!token && hadAuth) {
        this.clearAuthAndReconnectOnSignOut(hadAuth);
      } else if (token && token !== prevToken && this.ws?.readyState === WS_OPEN) {
        const rotatePromise =
          this.tokenRotation === "reconnect-overlap"
            ? this.rotateTokenWithOverlap(token)
            : this.sendInBandAuth(token);
        void rotatePromise.catch(() => {
          // Errors are surfaced via client.onError listeners.
        });
      }
    }

    if (opts?.journal) {
      if (Date.now() >= opts.journal.expiresAt) throw new AndromedusError("timeout", "Queued mutation expired.");
      if (jwtPayload(token)?.sub !== opts.journal.userId) {
        throw new AndromedusError("unauthorized", "Queued mutation belongs to a different account.");
      }
    }

    if (kind === "compute" && computeScope !== this.computeScope) {
      throw new AndromedusError("unauthorized", "Session changed during Compute request.");
    }
    if (kind === "compute" && opts?.signal?.aborted) throw new AndromedusError("timeout", "Request was aborted.");
    let endpoint = kind === "compute" ? buildLiveHttpEndpoint(this.url, this.project, "/fn/compute") : this.fnEndpoints[kind];
    if (kind !== "compute" && hasRoutingOverride) {
      const ep = new URL(buildLiveHttpEndpoint(this.url, this.project, `/fn/${kind}`));
      if (effectiveHub && effectiveHub !== DEFAULT_HUB) ep.searchParams.set("hub", effectiveHub);
      if (effectiveShardKey) ep.searchParams.set("shardKey", effectiveShardKey);
      endpoint = ep.toString();
    }
    const headers: Record<string, string> = token
      ? { ...this.baseHeaders, Authorization: `Bearer ${token}` }
      : this.baseHeaders;

    const op = kind === "compute" ? opts?.op : undefined;
    const payload: Record<string, unknown> = op === "get" || op === "cancel" ? {
      op, id: path,
    } : {
      ...(op ? { op } : {}),
      path,
      args: args ?? {},
      ...(opts?.subscription ? { subscription: opts.subscription } : {}),
      ...(opts?.idempotencyKey ? { idempotencyKey: opts.idempotencyKey } : {}),
      ...(opts?.journal ? { expectedSubject: opts.journal.userId } : {}),
    };
    if (kind !== "compute" && effectiveHub && effectiveHub !== DEFAULT_HUB) {
      payload.hub = effectiveHub;
    }
    if (kind !== "compute" && effectiveShardKey) {
      payload.shardKey = effectiveShardKey;
    }

    let res: Response;
    let body: string;
    let sharedText: string | undefined;
    try {
      body = candidateBody ?? JSON.stringify(payload);
      if (share && body.length <= 8192) {
        // One slot per client, dropped before the next turn even on network
        // failure. Parse separately so callers never share a mutable value.
        const result = join?.result ?? fetchFn(endpoint, { method: "POST", headers, body })
          .then(async response => ({ response, text: await response.text() }));
        if (!join) {
          const entry = { path, body, scope: this.cacheScope, token, result };
          this.sameTurnRead = entry;
          queueMicrotask(() => {
            if (this.sameTurnRead === entry) this.sameTurnRead = undefined;
          });
        }
        ({ response: res, text: sharedText } = await result);
      } else {
        res = await fetchFn(endpoint, { method: "POST", headers, body, signal: opts?.signal });
      }
    } catch (err) {
      const isAbort = err instanceof Error && err.name === "AbortError";
      throw new AndromedusError(
        isAbort ? "timeout" : "network",
        isAbort
          ? `Andromedus ${kind} "${path}" was aborted.`
          : `Andromedus network error: ${err instanceof Error ? err.message : String(err)}`,
        { cause: err },
      );
    }

    const rawText = sharedText ?? await res.text();
    if (autoRead && res.ok && body.length <= 8192) {
      const ttl = Number(res.headers?.get("cache-control")?.match(/^public, max-age=(\d+)/)?.[1] ?? 0);
      const age = Number(res.headers?.get("age") ?? 0);
      this.lastHttpRead = { body, path, until: Date.now() + Math.max(250, Math.min(30_000, (ttl - age) * 1000)) };
    }
    if (kind === "compute" && computeScope !== this.computeScope) {
      throw new AndromedusError("unauthorized", "Session changed during Compute request.");
    }
    let parsed: unknown = {};
    if (rawText) {
      try {
        parsed = JSON.parse(rawText);
      } catch {
        parsed = { message: rawText };
      }
    }

    if (!res.ok) {
      // A late failure for a replaced token must not invalidate a newer login.
      if (res.status === 401 && token && token === this.currentToken) this.directScope++;
      throw normalizeWireError(
        parsed,
        `Andromedus ${kind} "${path}" failed (${res.status}).`,
        { httpStatus: res.status, allowFlatRawDetailsFallback: true },
      );
    }

    const obj =
      parsed && typeof parsed === "object" && !Array.isArray(parsed)
        ? (parsed as Record<string, unknown>)
        : null;
    if (kind === "compute" && (!obj || !("value" in obj))) {
      throw new AndromedusError("invalid", "Invalid Compute response.");
    }
    const value = (obj && "value" in obj ? obj.value : parsed) as T;
    const tables =
      obj && Array.isArray(obj.tables)
        ? obj.tables.filter((t): t is string => typeof t === "string")
        : undefined;
    const invalidatedTables =
      obj && Array.isArray(obj.invalidatedTables)
        ? obj.invalidatedTables.filter((t): t is string => typeof t === "string")
        : undefined;
    const rawReactivity = obj?.reactivity;
    const reactivity =
      rawReactivity &&
      typeof rawReactivity === "object" &&
      !Array.isArray(rawReactivity) &&
      typeof (rawReactivity as Record<string, unknown>).subscriptionTopic === "string"
        ? (rawReactivity as QueryReactivitySpec)
        : undefined;

    return {
      value,
      ...(tables !== undefined ? { tables } : {}),
      ...(obj?.tableSeq && typeof obj.tableSeq === "object"
        ? { tableSeq: obj.tableSeq as Record<string, number> } : {}),
      ...(invalidatedTables !== undefined ? { invalidatedTables } : {}),
      ...(reactivity !== undefined ? { reactivity } : {}),
    };
  }

  private waitForSocketReady(signal?: AbortSignal, timeoutMs?: number | null): Promise<void> {
    if (signal?.aborted) {
      return Promise.reject(new AndromedusError("timeout", "Andromedus RPC was aborted."));
    }
    if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth && !this.awaitingHello) {
      return Promise.resolve();
    }
    if (timeoutMs !== null && timeoutMs !== undefined && timeoutMs <= 0) {
      return Promise.reject(
        new AndromedusError("timeout", "Timed out waiting for Andromedus WebSocket connection."),
      );
    }
    return new Promise<void>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout> | null = null;
      const onAbort = () => {
        if (!this.readyWaiters.has(waiter)) return;
        this.readyWaiters.delete(waiter);
        waiter.cleanup();
        reject(new AndromedusError("timeout", "Andromedus RPC was aborted while waiting for WebSocket."));
        this.maybeScheduleIdleClose();
      };
      const waiter: SocketReadyWaiter = {
        resolve,
        reject,
        cleanup: () => {
          if (timer) {
            clearTimeout(timer);
            timer = null;
          }
          signal?.removeEventListener("abort", onAbort);
        },
      };
      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
      if (timeoutMs !== null && timeoutMs !== undefined && Number.isFinite(timeoutMs)) {
        timer = setTimeout(() => {
          timer = null;
          if (!this.readyWaiters.has(waiter)) return;
          this.readyWaiters.delete(waiter);
          waiter.cleanup();
          reject(
            new AndromedusError(
              "timeout",
              `Timed out after ${this.rpcTimeoutMs}ms waiting for Andromedus WebSocket connection.`,
            ),
          );
          this.maybeScheduleIdleClose();
        }, timeoutMs);
      }
      this.readyWaiters.add(waiter);
      this.ensureConnected();
    });
  }

  private async invokeFunctionViaWs<T>(
    kind: "query" | "mutation" | "action",
    path: string,
    args?: unknown,
    opts?: {
      signal?: AbortSignal;
      subscription?: string;
      expectedScope?: number;
      idempotencyKey?: string;
      withMeta?: boolean;
    },
  ): Promise<{
    value: T;
    tableSeq?: Record<string, number>;
    tables?: string[];
    invalidatedTables?: string[];
    reactivity?: QueryReactivitySpec;
  }> {
    if (opts?.signal?.aborted) {
      throw new AndromedusError("timeout", `Andromedus ${kind} "${path}" was aborted.`);
    }

    if (this.transport === "ws") {
      this.wsRpcActivated = true;
    }

    const started = this.onRpcTiming ? Date.now() : 0;
    const hasTimeout = this.rpcTimeoutMs > 0 && Number.isFinite(this.rpcTimeoutMs);
    const deadlineMs = hasTimeout ? Date.now() + this.rpcTimeoutMs : null;
    const remainingTimeoutMs = () =>
      deadlineMs !== null ? Math.max(0, deadlineMs - Date.now()) : null;

    await this.waitForSocketReady(opts?.signal, remainingTimeoutMs());

    let token = this.currentToken;
    if (this.getTokenFn) {
      let prevToken: string | null = null;
      let hadAuth = false;
      let prevExpired = false;
      try {
        const initialScope = this.cacheScope;
        token = await this.readToken();
        if (initialScope !== this.cacheScope && token !== this.currentToken) {
          throw new AndromedusError("unauthorized", "Session changed during request.");
        }
        prevToken = this.currentToken;
        hadAuth = Boolean(prevToken) || this.authState.authenticated;
        const prevExpMs = prevToken ? decodeJwtExpMs(prevToken) : null;
        prevExpired = prevExpMs !== null && prevExpMs <= Date.now();
        this.replaceToken(token);
        if (opts?.expectedScope !== undefined && opts.expectedScope !== this.cacheScope) {
          throw new AndromedusError("unauthorized", "Queued mutation belongs to a different session.");
        }
      } catch (err) {
        throw err instanceof AndromedusError
          ? err
          : new AndromedusError(
              "unauthorized",
              err instanceof Error ? err.message : "Failed to fetch auth token.",
              { cause: err },
            );
      }
      if (!token && hadAuth) {
        this.clearAuthAndReconnectOnSignOut(hadAuth);
        await this.waitForSocketReady(opts?.signal, remainingTimeoutMs());
      } else if (token && (token !== prevToken || prevExpired) && this.ws?.readyState === WS_OPEN) {
        if (this.tokenRotation === "reconnect-overlap") {
          await this.rotateTokenWithOverlap(token);
        } else {
          await this.sendInBandAuth(token);
        }
      } else if (this.inflightInBandAuth) {
        await this.inflightInBandAuth;
      } else if (!this.ws || this.ws.readyState !== WS_OPEN || this.awaitingInitialMessageAuth || this.awaitingHello) {
        await this.waitForSocketReady(opts?.signal, remainingTimeoutMs());
      }
    }

    if (opts?.expectedScope !== undefined && opts.expectedScope !== this.cacheScope) {
      throw new AndromedusError("unauthorized", "Queued mutation belongs to a different session.");
    }

    if (opts?.signal?.aborted) {
      throw new AndromedusError("timeout", `Andromedus ${kind} "${path}" was aborted.`);
    }

    if (!this.ws || this.ws.readyState !== WS_OPEN) {
      throw new AndromedusError("network", "WebSocket closed while waiting for RPC response.");
    }

    const rpcRemainingMs = remainingTimeoutMs();
    if (rpcRemainingMs !== null && rpcRemainingMs <= 0) {
      throw new AndromedusError(
        "timeout",
        `Andromedus ${kind} "${path}" timed out after ${this.rpcTimeoutMs}ms.`,
      );
    }

    const id = `r${++this.nextRpcId}`;
    const safeArgs =
      args && typeof args === "object" && !Array.isArray(args)
        ? (args as Record<string, unknown>)
        : {};

    const rpcMsg: ClientLiveMessage = {
      type: "rpc_req",
      ...(this.onRpcTiming && { timing: true }),
      id,
      kind,
      path,
      args: safeArgs,
      ...(opts?.idempotencyKey ? { idempotencyKey: opts.idempotencyKey } : {}),
      ...(opts?.subscription ? { subscription: opts.subscription } : {}),
      ...(opts?.withMeta ? { withMeta: true } : {}),
    };

    return new Promise((resolve, reject) => {
      const signal = opts?.signal;
      let timer: ReturnType<typeof setTimeout> | null = null;
      const onAbort = () => {
        const pending = this.pendingRpcs.get(id);
        if (!pending) return;
        this.pendingRpcs.delete(id);
        pending.cleanup();
        reject(new AndromedusError("timeout", `Andromedus ${kind} "${path}" was aborted.`));
        if (this.pendingRpcs.size === 0 && !this.explicitlyConnected && this.transport !== "ws") {
          this.maybeScheduleIdleClose();
        }
      };
      const cleanup = () => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        signal?.removeEventListener("abort", onAbort);
      };
      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
      if (rpcRemainingMs !== null) {
        timer = setTimeout(() => {
          timer = null;
          const pending = this.pendingRpcs.get(id);
          if (!pending) return;
          this.pendingRpcs.delete(id);
          pending.cleanup();
          reject(
            new AndromedusError(
              "timeout",
              `Andromedus ${kind} "${path}" timed out after ${this.rpcTimeoutMs}ms.`,
            ),
          );
          if (this.pendingRpcs.size === 0 && !this.explicitlyConnected && this.transport !== "ws") {
            this.maybeScheduleIdleClose();
          }
        }, rpcRemainingMs);
      }
      const timing = this.onRpcTiming ? { started, sent: Date.now(), kind, path } : undefined;
      this.pendingRpcs.set(id, { resolve, reject, cleanup, timing });
      this.sendMessage(rpcMsg);
    });
  }

  // -------------------------------------------------------------------------
  // Internal state helpers
  // -------------------------------------------------------------------------

  private setStatus(next: LiveConnectionStatus): void {
    if (this.status === next) return;
    this.status = next;
    for (const listener of this.statusListeners) {
      listener(next);
    }
  }

  private setAuthState(next: LiveAuthState): void {
    if (this.authState.authenticated && next.authenticated && this.authState.user?.id !== next.user?.id)
      this.directScope++;
    const same =
      this.authState.authenticated === next.authenticated &&
      this.authState.expiresAt === next.expiresAt &&
      this.authState.user?.id === next.user?.id &&
      this.authState.user?.email === next.user?.email &&
      this.authState.user?.name === next.user?.name;
    this.authState = next;
    if (!same) {
      for (const listener of this.authListeners) {
        listener(next);
      }
    }
  }

  private emitError(error: AndromedusError): void {
    for (const listener of this.errorListeners) {
      listener(error);
    }
  }

  private activeTopics(): string[] {
    const topics = new Set<string>();
    for (const [topic, set] of this.eventListeners) if (set.size > 0) topics.add(topic);
    for (const [topic, set] of this.resyncListeners) if (set.size > 0) topics.add(topic);
    for (const [topic, set] of this.presenceListeners) if (set.size > 0) topics.add(topic);
    return [...topics];
  }

  private hasSubscribers(): boolean {
    return this.querySubs.size > 0 || this.activeTopics().length > 0;
  }

  private hasActiveWork(): boolean {
    return (
      this.hasSubscribers() ||
      this.pendingRpcs.size > 0 ||
      this.readyWaiters.size > 0 ||
      (this.transport === "ws" && this.wsRpcActivated)
    );
  }

  private shouldBeConnected(): boolean {
    return !this.pausedForBackground && !this.pausedForOffline && !this.stoppedByClose && (this.explicitlyConnected || this.hasActiveWork() || this.autoWsWarm);
  }

  private isTopicActive(topic: string): boolean {
    return (
      (this.eventListeners.get(topic)?.size ?? 0) > 0 ||
      (this.resyncListeners.get(topic)?.size ?? 0) > 0 ||
      (this.presenceListeners.get(topic)?.size ?? 0) > 0
    );
  }

  private sendMessage(msg: ClientLiveMessage): void {
    if (this.ws && this.ws.readyState === WS_OPEN) {
      this.ws.send(JSON.stringify(msg));
    }
  }

  private resolveWebSocketCtor(): WebSocketConstructor {
    if (this.wsCtor) return this.wsCtor;
    const g = globalThis as { WebSocket?: WebSocketConstructor };
    if (typeof g.WebSocket === "function") {
      return g.WebSocket;
    }
    throw new AndromedusError(
      "unavailable",
      "No WebSocket implementation found. Pass `WebSocket` in AndromedusClientOptions.",
    );
  }

  private attachLifecycle(): void {
    if (this.lifecycleUnsub || !this.lifecycleAdapter) return;
    this.lifecycleUnsub = this.lifecycleAdapter.subscribe({
      onOnline: () => {
        this.pausedForOffline = false;
        this.handleResume();
      },
      onOffline: () => {
        this.pausedForOffline = true;
        this.clearReconnectTimer();
        if (this.disconnectOnOffline) {
          this.pauseSocket("offline");
        }
      },
      onForeground: () => {
        this.pausedForBackground = false;
        this.handleResume();
      },
      onBackground: () => {
        if (!this.disconnectOnBackground) return;
        this.pausedForBackground = true;
        this.pauseSocket("background");
      },
    });
  }

  private detachLifecycle(): void {
    if (this.lifecycleUnsub) {
      this.lifecycleUnsub();
      this.lifecycleUnsub = null;
    }
  }

  private sendPingWithWatchdog(): void {
    if (this.quietIdleUntil) return;
    if (!this.ws || this.ws.readyState !== WS_OPEN) return;
    const targetWs = this.ws;
    targetWs.send("ping");
    if (!this.pongTimer && this.pingIntervalMs > 0) {
      const timeoutMs = this.pongTimeoutMs ?? Math.min(10_000, Math.max(1_000, Math.floor(this.pingIntervalMs / 2)));
      this.pongTimer = setTimeout(() => {
        this.pongTimer = null;
        if (this.ws === targetWs) {
          this.reconnectNow(new AndromedusError("timeout", "WebSocket keepalive timed out."));
        }
      }, timeoutMs);
    }
  }

  private handleResume(): void {
    if (!this.shouldBeConnected()) return;
    if (!this.ws || this.ws.readyState === WS_CLOSED) {
      this.reconnectAttempt = 0;
      this.openConnection();
    } else if (this.ws.readyState === WS_OPEN) {
      this.sendPingWithWatchdog();
    }
  }

  private pauseSocket(reason: "background" | "offline" = "background"): void {
    this.connectGeneration += 1;
    this.autoWsWarm = false;
    this.clearIdleCloseTimer();
    this.abortTokenFetch();
    this.abortPendingOverlap(reason);
    this.serverSupportsRpc = false;
    this.awaitingInitialMessageAuth = false;
    this.awaitingHello = false;
    this.receivedHello = false;
    this.handshakeCompleted = false;
    this.handshakeSubscribed = false;
    this.needsPostOpenAuth = false;
    this.clearReconnectTimer();
    this.clearPingTimer();
    this.clearTokenRefreshTimer();
    this.clearHandshakeTimer();
    this.clearStableResetTimer();
    const ws = this.ws;
    this.ws = null;
    if (ws && (ws.readyState === WS_OPEN || ws.readyState === WS_CONNECTING)) {
      ws.close(1000, reason);
    }
    this.rejectPendingAuth(new AndromedusError("network", `WebSocket paused (${reason}).`));
    this.rejectPendingRpcs(new AndromedusError("network", "WebSocket closed while waiting for RPC response."));
    this.rejectReadyWaiters(new AndromedusError("network", "WebSocket closed while waiting for RPC response."));
    if (
      reason === "offline" &&
      !this.pausedForBackground &&
      !this.stoppedByClose &&
      (this.explicitlyConnected || this.hasActiveWork())
    ) {
      this.setStatus("reconnecting");
    } else {
      this.setStatus("idle");
    }
  }

  private ensureConnected(): void {
    this.clearIdleCloseTimer();
    this.attachLifecycle();
    if (this.pausedForBackground || this.pausedForOffline || this.stoppedByClose) return;
    if (!this.ws || this.ws.readyState === WS_CLOSED) {
      this.openConnection();
    }
  }

  private maybeScheduleIdleClose(successfulRpc = false): void {
    if (this.explicitlyConnected || this.hasActiveWork()) return;
    if (!Number.isFinite(this.idleCloseMs)) return;
    if (this.idleCloseTimer) return;
    const closeNow = () => {
      this.idleCloseTimer = null;
      if (this.explicitlyConnected || this.hasActiveWork()) return;
      this.disconnect();
    };
    if (this.idleCloseMs <= 0) {
      closeNow();
      return;
    }
    // Only retain a proven socket. A speculative handshake or a subscription
    // ending on its own keeps the short close delay.
    const quiet = successfulRpc && this.autoWsWarm && this.allowQuietIdle && this.ws?.readyState === WS_OPEN;
    if (quiet) {
      this.clearPongTimer();
      this.quietIdleUntil = Date.now() + BROWSER_RPC_IDLE_MS;
    }
    this.idleCloseTimer = setTimeout(closeNow, quiet ? BROWSER_RPC_IDLE_MS : this.idleCloseMs);
  }

  private reconnectNow(closeError?: AndromedusError): void {
    this.connectGeneration += 1;
    this.abortTokenFetch();
    this.abortPendingOverlap("reconnect");
    this.serverSupportsRpc = false;
    this.awaitingInitialMessageAuth = false;
    this.awaitingHello = false;
    this.receivedHello = false;
    this.handshakeCompleted = false;
    this.handshakeSubscribed = false;
    this.needsPostOpenAuth = false;
    this.lastSocketAuthError = null;
    this.clearReconnectTimer();
    this.clearPingTimer();
    this.clearHandshakeTimer();
    this.clearStableResetTimer();
    const ws = this.ws;
    this.ws = null;
    if (ws && (ws.readyState === WS_OPEN || ws.readyState === WS_CONNECTING)) {
      ws.close(1000, "reconnect");
    }
    const err =
      closeError ?? new AndromedusError("network", "WebSocket closed while waiting for RPC response.");
    this.rejectPendingRpcs(err);
    this.reconnectAttempt = 0;
    if (this.shouldBeConnected()) {
      this.openConnection();
    } else {
      this.rejectReadyWaiters(err);
      this.setStatus("idle");
    }
  }

  private flushSubscriptions(): void {
    this.handshakeExpectedTopics.clear();
    this.handshakeAckedTopics.clear();
    this.handshakeRequestedSince.clear();
    this.handshakeSubscribed = true;
    for (const topic of this.activeTopics()) {
      this.handshakeExpectedTopics.add(topic);
      const since = this.topicSeq.get(topic);
      if (since !== undefined) {
        this.handshakeRequestedSince.set(topic, since);
      }
      this.sendMessage(this.subscription(topic, since));
      const presenceData = this.localPresence.get(topic);
      if (presenceData) {
        this.sendMessage({ type: "presence", topic, data: presenceData });
      }
    }
    for (const [subId, sub] of this.querySubs) {
      sub.rows = undefined;
      this.sendMessage({ type: "query_subscribe", subId, path: sub.path, args: sub.args });
    }
  }

  private hasHandshakeTimeout(): boolean {
    return this.handshakeTimeoutMs > 0 && Number.isFinite(this.handshakeTimeoutMs);
  }

  private scheduleStableReset(): void {
    this.clearStableResetTimer();
    if (this.stableResetMs <= 0 || !Number.isFinite(this.stableResetMs)) {
      this.reconnectAttempt = 0;
      return;
    }
    const gen = this.connectGeneration;
    const targetWs = this.ws;
    this.stableResetTimer = setTimeout(() => {
      this.stableResetTimer = null;
      if (gen === this.connectGeneration && this.ws === targetWs && this.ws?.readyState === WS_OPEN) {
        this.reconnectAttempt = 0;
      }
    }, this.stableResetMs);
  }

  private maybeCompleteHandshake(): void {
    if (this.handshakeCompleted) return;
    if (!this.ws || this.ws.readyState !== WS_OPEN) return;
    if (this.awaitingInitialMessageAuth || this.awaitingHello) return;
    if (!this.handshakeSubscribed) return;
    if ((this.waitForHello || this.hasHandshakeTimeout()) && !this.receivedHello) return;
    if (this.handshakeExpectedTopics.size === 0 && !this.receivedHello && this.onReadyCallback) {
      return;
    }
    for (const topic of this.handshakeExpectedTopics) {
      if (!this.handshakeAckedTopics.has(topic)) return;
    }
    this.completeHandshake();
  }

  private completeHandshake(): void {
    if (this.handshakeCompleted) return;
    this.handshakeCompleted = true;
    this.clearHandshakeTimer();
    const reconnected = this.hasConnectedOnce;
    this.hasConnectedOnce = true;
    this.scheduleStableReset();
    const allTopicsSentSince =
      this.handshakeExpectedTopics.size > 0 &&
      [...this.handshakeExpectedTopics].every((t) => this.handshakeRequestedSince.has(t));
    const caughtUpViaSince =
      allTopicsSentSince && !this.handshakeHadResync && !this.handshakeHadSeqRegression;
    this.onReadyCallback?.({
      reconnected,
      seamless: false,
      caughtUpViaSince,
    });
  }

  // Browsers only allow application close codes or 1000 from JavaScript.
  private failCurrentSocket(code = 4002, reason = "protocol_error"): void {
    this.clearHandshakeTimer();
    this.clearStableResetTimer();
    const ws = this.ws;
    if (!ws) return;
    if (ws.readyState === WS_OPEN || ws.readyState === WS_CONNECTING) {
      ws.close(code, reason);
    }
  }

  private stopDueToClose(error: AndromedusError): void {
    this.stoppedByClose = true;
    this.explicitlyConnected = false;
    this.connectGeneration += 1;
    this.abortTokenFetch();
    this.abortPendingOverlap("stopped_by_close");
    this.clearReconnectTimer();
    this.clearPingTimer();
    this.clearIdleCloseTimer();
    this.clearTokenRefreshTimer();
    this.clearHandshakeTimer();
    this.clearStableResetTimer();
    this.serverSupportsRpc = false;
    this.awaitingInitialMessageAuth = false;
    this.awaitingHello = false;
    this.receivedHello = false;
    this.handshakeCompleted = false;
    this.handshakeSubscribed = false;
    this.needsPostOpenAuth = false;
    this.lastSocketAuthError = null;
    const primaryWs = this.ws;
    this.ws = null;
    if (primaryWs && (primaryWs.readyState === WS_OPEN || primaryWs.readyState === WS_CONNECTING)) {
      primaryWs.close(1000, "stopped_by_close");
    }
    this.rejectPendingAuth(error);
    this.rejectPendingRpcs(error);
    this.rejectReadyWaiters(error);
    this.setStatus("idle");
  }

  private sendInBandAuth(token: string): Promise<LiveAuthState> {
    const promise = this.enqueuePendingAuth();
    this.inflightInBandAuth = promise;
    const clearInflight = () => {
      if (this.inflightInBandAuth === promise) {
        this.inflightInBandAuth = null;
      }
    };
    promise.then(clearInflight, clearInflight);
    this.sendMessage({ type: "auth", token });
    return promise;
  }

  private enqueuePendingAuth(): Promise<LiveAuthState> {
    return new Promise<LiveAuthState>((resolve, reject) => {
      const entry: PendingAuthRequest = {
        resolve,
        reject,
        timer: null,
      };
      if (this.authTimeoutMs > 0 && Number.isFinite(this.authTimeoutMs)) {
        entry.timer = setTimeout(() => {
          const idx = this.pendingAuthRequests.indexOf(entry);
          if (idx !== -1) this.pendingAuthRequests.splice(idx, 1);
          reject(new AndromedusError("timeout", "Timed out waiting for auth_ok from Andromedus."));
        }, this.authTimeoutMs);
      }
      this.pendingAuthRequests.push(entry);
    });
  }

  private resolvePendingAuth(state: LiveAuthState): void {
    const queued = this.pendingAuthRequests.splice(0, this.pendingAuthRequests.length);
    for (const entry of queued) {
      if (entry.timer) clearTimeout(entry.timer);
      entry.resolve(state);
    }
  }

  private rejectPendingAuth(error: AndromedusError): void {
    const queued = this.pendingAuthRequests.splice(0, this.pendingAuthRequests.length);
    for (const entry of queued) {
      if (entry.timer) clearTimeout(entry.timer);
      entry.reject(error);
    }
  }

  private rejectPendingRpcs(error: AndromedusError): void {
    if (this.pendingRpcs.size === 0) return;
    const entries = [...this.pendingRpcs.values()];
    this.pendingRpcs.clear();
    for (const entry of entries) {
      entry.cleanup();
      entry.reject(error);
    }
  }

  private resolveReadyWaiters(): void {
    if (this.readyWaiters.size === 0) return;
    const waiters = [...this.readyWaiters];
    this.readyWaiters.clear();
    for (const waiter of waiters) {
      waiter.cleanup();
      waiter.resolve();
    }
  }

  private rejectReadyWaiters(error: AndromedusError): void {
    if (this.readyWaiters.size === 0) return;
    const waiters = [...this.readyWaiters];
    this.readyWaiters.clear();
    for (const waiter of waiters) {
      waiter.cleanup();
      waiter.reject(error);
    }
  }

  private resolveTokenExpiresAt(serverExpiresAt: number | null, token: string | null): number | null {
    if (typeof serverExpiresAt === "number" && Number.isFinite(serverExpiresAt)) {
      return serverExpiresAt;
    }
    const jwtExp = decodeJwtExpMs(token);
    if (jwtExp !== null) return jwtExp;
    if (this.getTokenExpiresAtFn) {
      const customExp = this.getTokenExpiresAtFn();
      if (typeof customExp === "number" && Number.isFinite(customExp)) {
        return customExp;
      }
    }
    if (this.scheduledTokenExpiresAt !== null && Number.isFinite(this.scheduledTokenExpiresAt)) {
      return this.scheduledTokenExpiresAt;
    }
    return null;
  }

  private resolveRefreshLeadMs(ttlMs: number, expiresAt: number): number {
    if (typeof this.tokenRefreshLeadMs === "function") {
      const computed = this.tokenRefreshLeadMs(ttlMs, expiresAt);
      return typeof computed === "number" && Number.isFinite(computed) && computed >= 0
        ? computed
        : DEFAULT_TOKEN_REFRESH_LEAD_MS;
    }
    return this.tokenRefreshLeadMs;
  }

  private scheduleProactiveRefresh(expiresAt: number | null): void {
    this.clearTokenRefreshTimer();
    if (!this.getTokenFn || !expiresAt || !Number.isFinite(expiresAt)) return;
    if (!this.ws || this.ws.readyState !== WS_OPEN) return;

    const now = Date.now();
    const ttlMs = Math.max(0, expiresAt - now);
    const leadMs = this.resolveRefreshLeadMs(ttlMs, expiresAt);
    const rawDelay = expiresAt - now - leadMs;
    const sameAsLast =
      this.lastRefreshedToken !== null &&
      this.currentToken !== null &&
      this.lastRefreshedToken === this.currentToken;
    const minDelay = sameAsLast ? Math.max(500, Math.min(5_000, expiresAt - now)) : 25;
    const delay = Math.max(minDelay, rawDelay);

    this.tokenRefreshTimer = setTimeout(() => {
      this.tokenRefreshTimer = null;
      if (this.quietIdleUntil) {
        this.disconnect();
        return;
      }
      if (!this.ws || this.ws.readyState !== WS_OPEN) return;
      void this.refreshAuth().catch((err) => {
        const liveErr =
          err instanceof AndromedusError
            ? err
            : new AndromedusError("unauthorized", err instanceof Error ? err.message : "Token refresh failed.", {
                cause: err,
              });
        this.emitError(liveErr);
      });
    }, delay);
  }

  private abortPendingOverlap(reason = "superseded"): void {
    this.overlapRotationGen += 1;
    const pending = this.pendingOverlapWs;
    this.pendingOverlapWs = null;
    if (pending && (pending.readyState === WS_OPEN || pending.readyState === WS_CONNECTING)) {
      try {
        pending.close(1000, reason);
      } catch {
        // Ignore already-closed pending socket
      }
    }
  }

  private buildSocketUpgradeParams(token: string | null, effectiveAuthTransport: LiveAuthTransport) {
    const protocols: string[] = [WS_SUBPROTOCOL_V1];
    if (effectiveAuthTransport === "subprotocol") {
      if (this.publishableKey) {
        protocols.push(`${WS_SUBPROTOCOL_PK_PREFIX}${this.publishableKey}`);
      }
      if (token) {
        protocols.push(`${WS_SUBPROTOCOL_AUTH_PREFIX}${token}`);
      }
    }

    const headers: Record<string, string> = { ...(this.customHeaders ?? {}) };
    if (effectiveAuthTransport === "header") {
      if (this.publishableKey) {
        headers["X-Durango-Publishable-Key"] = this.publishableKey;
      }
      if (token) {
        headers["Authorization"] = `Bearer ${token}`;
      }
    }

    const wsUrl = buildLiveWebSocketUrl({
      url: this.url,
      project: this.project,
      wsPath: this.wsPath,
      hub: this.hub,
      shardKey: this.shardKey,
      publishableKey: this.publishableKey,
      token,
      includeTokenInQuery: effectiveAuthTransport === "query",
      includePublishableKeyInQuery:
        effectiveAuthTransport !== "header" && effectiveAuthTransport !== "subprotocol",
    });

    const fallbackProtocols =
      effectiveAuthTransport === "header"
        ? [
            WS_SUBPROTOCOL_V1,
            ...(this.publishableKey ? [`${WS_SUBPROTOCOL_PK_PREFIX}${this.publishableKey}`] : []),
            ...(this.tokenRotation === "reconnect-overlap" && token
              ? [`${WS_SUBPROTOCOL_AUTH_PREFIX}${token}`]
              : []),
          ]
        : undefined;

    return { wsUrl, protocols, headers, fallbackProtocols };
  }

  private startPingTimer(): void {
    this.clearPingTimer();
    if (this.pingIntervalMs > 0) {
      this.pingTimer = setInterval(() => {
        // Plain "ping" triggers hibernatable WebSocket auto-response ("pong").
        this.sendPingWithWatchdog();
      }, this.pingIntervalMs);
    }
  }

  private handlePrimarySocketClose(
    ws: WebSocketLike,
    event: { code?: number; reason?: string } | undefined,
    opened: boolean,
    sentUpgradeToken: string | null,
  ): void {
    if (this.ws !== ws) return;
    this.clearIdleCloseTimer();
    const socketAuthErr = this.lastSocketAuthError;
    this.ws = null;
    // Reconnect owns replay after primary loss. A late rotation ACK must not
    // advance the cursor or promote a second socket alongside that reconnect.
    this.abortPendingOverlap("primary_closed");
    this.lastSocketAuthError = null;
    this.serverSupportsRpc = false;
    this.autoWsWarm = false;
    this.clearPingTimer();
    this.clearTokenRefreshTimer();
    this.clearHandshakeTimer();
    this.clearStableResetTimer();
    this.awaitingInitialMessageAuth = false;
    this.awaitingHello = false;
    this.receivedHello = false;
    this.handshakeCompleted = false;
    this.handshakeSubscribed = false;

    const classifiedAuth = classifyWsCloseAuthError(
      event,
      opened,
      sentUpgradeToken,
      socketAuthErr,
    );
    if (classifiedAuth) {
      this.directScope++;
      this.setAuthState(INITIAL_AUTH_STATE);
      if (!classifiedAuth.emitted) {
        this.emitError(classifiedAuth.error);
      }
      this.rejectPendingAuth(classifiedAuth.error);
      this.rejectPendingRpcs(classifiedAuth.error);
      this.rejectReadyWaiters(classifiedAuth.error);
    } else {
      this.rejectPendingAuth(
        new AndromedusError("network", "WebSocket closed while waiting for auth acknowledgement."),
      );
      this.rejectPendingRpcs(
        new AndromedusError("network", "WebSocket closed while waiting for RPC response."),
      );
      this.rejectReadyWaiters(
        new AndromedusError("network", "WebSocket closed while waiting for RPC response."),
      );
    }

    let closeDecision: "retry" | "stop" | void = undefined;
    if (this.onCloseCallback) {
      closeDecision = this.onCloseCallback({
        code: typeof event?.code === "number" ? event.code : 1006,
        reason: typeof event?.reason === "string" ? event.reason : "",
      });
      if (closeDecision === "stop") {
        this.stoppedByClose = true;
        this.explicitlyConnected = false;
        this.clearReconnectTimer();
        this.setStatus("idle");
        return;
      }
    }

    if (
      this.pausedForOffline &&
      !this.pausedForBackground &&
      !this.stoppedByClose &&
      (this.explicitlyConnected || this.hasActiveWork())
    ) {
      this.clearReconnectTimer();
      this.setStatus("reconnecting");
      return;
    }

    if (!this.shouldBeConnected() || (classifiedAuth && !this.getTokenFn && closeDecision !== "retry")) {
      this.setStatus("idle");
      return;
    }
    this.scheduleReconnect();
  }

  private rotateTokenWithOverlap(token: string): Promise<LiveAuthState> {
    this.abortPendingOverlap("superseded");
    const rotationGen = this.overlapRotationGen;
    const connGen = this.connectGeneration;

    let WebSocketImpl: WebSocketConstructor;
    try {
      WebSocketImpl = this.resolveWebSocketCtor();
    } catch (err) {
      return Promise.reject(
        err instanceof AndromedusError
          ? err
          : new AndromedusError("unavailable", "Unable to construct WebSocket.", { cause: err }),
      );
    }

    // Never send `{ type: "auth" }` in-band when rotating via reconnect-overlap.
    const effectiveAuthTransport: LiveAuthTransport =
      this.authTransport === "message" ? "subprotocol" : this.authTransport;
    const { wsUrl, protocols, headers, fallbackProtocols } = this.buildSocketUpgradeParams(
      token,
      effectiveAuthTransport,
    );

    const { ws: nextWs } = createSocketWithFallback(
      WebSocketImpl,
      wsUrl,
      protocols,
      Object.keys(headers).length > 0 ? headers : undefined,
      fallbackProtocols,
    );

    this.pendingOverlapWs = nextWs;

    return new Promise<LiveAuthState>((resolve, reject) => {
      let swapped = false;
      let settled = false;
      let opened = false;
      let receivedOverlapHello = false;
      let sentOverlapSubscribes = false;
      let overlapHadResync = false;
      let overlapHadSeqRegression = false;
      let nextAuthState: LiveAuthState | null = null;
      let nextServerSupportsRpc = false;
      let pendingAuthErr: { error: AndromedusError; emitted: boolean } | null = null;
      const expectedTopics = new Set<string>();
      const ackedTopics = new Set<string>();
      const overlapRequestedSince = new Map<string, number>();
      const bufferedMessages: ServerLiveMessage[] = [];
      let timer: ReturnType<typeof setTimeout> | null = null;

      const clearTimer = () => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
      };

      const failPending = (err: AndromedusError) => {
        if (settled) return;
        settled = true;
        clearTimer();
        if (this.pendingOverlapWs === nextWs) {
          this.pendingOverlapWs = null;
        }
        if (nextWs.readyState === WS_OPEN || nextWs.readyState === WS_CONNECTING) {
          try {
            nextWs.close(1000, "rotation_failed");
          } catch {
            // Ignore close failure
          }
        }
        // A full room may already have moved to the pending socket when
        // another subscription fails. Reclaim just those streams.
        if (connGen === this.connectGeneration && rotationGen === this.overlapRotationGen) {
          for (const topic of expectedTopics) {
            if (this.streams.get(topic)?.replaced)
              this.sendMessage(this.subscription(topic));
          }
        }
        reject(err);
      };

      const sendOverlapSubscribes = () => {
        if (sentOverlapSubscribes) return;
        sentOverlapSubscribes = true;
        for (const topic of this.activeTopics()) {
          expectedTopics.add(topic);
          const since = this.topicSeq.get(topic);
          if (since !== undefined) {
            overlapRequestedSince.set(topic, since);
          }
          // Overlap sockets discard binary data until swap. Use independent
          // v1 frames here so a skipped binding cannot strand the receiver.
          nextWs.send(JSON.stringify(this.subscription(topic, since, true)));
          const presenceData = this.localPresence.get(topic);
          if (presenceData) {
            nextWs.send(JSON.stringify({ type: "presence", topic, data: presenceData }));
          }
        }
        for (const [subId, sub] of this.querySubs) {
          sub.rows = undefined;
          nextWs.send(JSON.stringify({ type: "query_subscribe", subId, path: sub.path, args: sub.args }));
        }
      };

      const finishSwap = () => {
        if (settled || swapped) return;
        if (
          this.pendingOverlapWs !== nextWs ||
          rotationGen !== this.overlapRotationGen ||
          connGen !== this.connectGeneration
        ) {
          failPending(new AndromedusError("unavailable", "Token rotation superseded."));
          return;
        }
        swapped = true;
        settled = true;
        clearTimer();
        this.clearHandshakeTimer();

        const oldWs = this.ws;
        this.pendingOverlapWs = null;
        this.ws = nextWs;
        this.lastSocketAuthError = null;
        this.awaitingInitialMessageAuth = false;
        this.awaitingHello = false;
        this.receivedHello = receivedOverlapHello;
        this.handshakeCompleted = true;
        this.handshakeSubscribed = true;
        this.hasConnectedOnce = true;
        this.needsPostOpenAuth = false;
        this.serverSupportsRpc = nextServerSupportsRpc;
        this.setStatus("connected");
        this.startPingTimer();
        this.scheduleStableReset();

        // Subscribe any topic added after nextWs opened but before swap completed.
        for (const topic of this.activeTopics()) {
          if (!expectedTopics.has(topic)) {
            const since = this.topicSeq.get(topic);
            this.sendMessage(this.subscription(topic, since));
            const presenceData = this.localPresence.get(topic);
            if (presenceData) {
              this.sendMessage({ type: "presence", topic, data: presenceData });
            }
          }
        }

        if (nextAuthState) {
          this.setAuthState(nextAuthState);
          this.scheduleProactiveRefresh(nextAuthState.expiresAt);
        } else {
          this.scheduleProactiveRefresh(this.resolveTokenExpiresAt(null, token));
        }

        if (oldWs && oldWs !== nextWs && (oldWs.readyState === WS_OPEN || oldWs.readyState === WS_CONNECTING)) {
          oldWs.close(1000, "token_rotated");
        }

        for (const buffered of bufferedMessages) {
          this.handleServerMessage(buffered);
        }
        bufferedMessages.length = 0;

        this.resolveReadyWaiters();
        const allTopicsSentSince =
          expectedTopics.size > 0 &&
          [...expectedTopics].every((t) => overlapRequestedSince.has(t));
        const caughtUpViaSince =
          allTopicsSentSince && !overlapHadResync && !overlapHadSeqRegression;
        this.onReadyCallback?.({
          reconnected: true,
          seamless: true,
          caughtUpViaSince,
        });
        resolve(this.authState);
      };

      const maybeCompleteSwap = () => {
        if (!opened || swapped || settled) return;
        if (this.waitForHello && !receivedOverlapHello) return;
        if (!sentOverlapSubscribes) return;
        if (expectedTopics.size === 0) {
          if (nextAuthState) finishSwap();
          return;
        }
        for (const topic of expectedTopics) {
          if (!ackedTopics.has(topic)) return;
        }
        finishSwap();
      };

      if (this.authTimeoutMs > 0 && Number.isFinite(this.authTimeoutMs)) {
        timer = setTimeout(() => {
          timer = null;
          failPending(new AndromedusError("timeout", "Timed out waiting for reconnect-overlap token rotation."));
        }, this.authTimeoutMs);
      }

      nextWs.addEventListener("open", () => {
        if (
          settled ||
          this.pendingOverlapWs !== nextWs ||
          rotationGen !== this.overlapRotationGen ||
          connGen !== this.connectGeneration
        ) {
          if (nextWs.readyState === WS_OPEN || nextWs.readyState === WS_CONNECTING) {
            nextWs.close(1000, "superseded");
          }
          return;
        }
        opened = true;
        if (!this.waitForHello || receivedOverlapHello) {
          sendOverlapSubscribes();
        }
        maybeCompleteSwap();
      });

      if ("binaryType" in nextWs) nextWs.binaryType = "arraybuffer";
      nextWs.addEventListener("message", (event) => {
        if (typeof event.data !== "string" && swapped && this.ws === nextWs) this.receiveStream(event.data);
        if (swapped && this.ws === nextWs) {
          this.clearPongTimer();
          if (event.data === "pong") this.streamPacing?.pong(nextWs);
        }
        const raw = typeof event.data === "string" ? event.data : "";
        if (!raw || raw === "pong") return;
        let msg: ServerLiveMessage;
        try {
          msg = JSON.parse(raw) as ServerLiveMessage;
        } catch {
          if (this.strictFrames) {
            const err = new AndromedusError("invalid", "Received malformed JSON frame from server.");
            this.emitError(err);
            if (swapped) {
              if (this.ws === nextWs) this.failCurrentSocket(4002, "malformed_frame");
            } else {
              failPending(err);
            }
          }
          return;
        }
        if (swapped) {
          if (this.ws !== nextWs) return;
          this.handleServerMessage(msg);
          return;
        }
        if (this.pendingOverlapWs !== nextWs || settled) return;

        if (msg.type === "hello") {
          if (receivedOverlapHello && this.strictFrames) {
            const err = new AndromedusError("invalid", "Received duplicate hello frame.");
            this.emitError(err);
            failPending(err);
            return;
          }
          receivedOverlapHello = true;
          if (this.validateHelloCallback) {
            let valid = false;
            try {
              valid = Boolean(this.validateHelloCallback(msg, nextWs));
            } catch {
              valid = false;
            }
            if (!valid) {
              const err = new AndromedusError("unauthorized", "Server hello validation failed.", {
                status: 401,
              });
              this.emitError(err);
              failPending(err);
              return;
            }
          }
          nextServerSupportsRpc = (msg as { rpc?: boolean }).rpc === true;
          const expiresAt = this.resolveTokenExpiresAt(msg.expiresAt, token);
          nextAuthState = {
            authenticated: Boolean(msg.user),
            user: msg.user,
            expiresAt,
          };
          if (opened && !sentOverlapSubscribes) {
            sendOverlapSubscribes();
          }
          maybeCompleteSwap();
          return;
        }
        if (msg.type === "subscribed") {
          const reqSince = overlapRequestedSince.get(msg.topic);
          if (reqSince !== undefined && this.isValidSeq(msg.seq) && msg.seq < reqSince) {
            overlapHadSeqRegression = true;
          }
          ackedTopics.add(msg.topic);
          bufferedMessages.push(msg);
          maybeCompleteSwap();
          return;
        }
        if (msg.type === "resync") {
          overlapHadResync = true;
          bufferedMessages.push(msg);
          return;
        }
        if (msg.type === "error") {
          const err = new AndromedusError(normalizeServerErrorCode(msg.code), msg.message, {
            topic: msg.topic,
          });
          this.emitError(err);
          failPending(err);
          return;
        }
        if (msg.type === "unsubscribed" && this.strictFrames) {
          const err = new AndromedusError(
            "invalid",
            msg.reason || `Server unexpectedly unsubscribed topic "${msg.topic}".`,
            { topic: msg.topic },
          );
          this.emitError(err);
          failPending(err);
          return;
        }
        bufferedMessages.push(msg);
      });

      nextWs.addEventListener("close", (event) => {
        if (swapped) {
          this.handlePrimarySocketClose(nextWs, event, opened, token);
          return;
        }
        if (settled) return;
        const wasAbortedByClient =
          this.pendingOverlapWs !== nextWs ||
          rotationGen !== this.overlapRotationGen ||
          connGen !== this.connectGeneration;
        if (wasAbortedByClient) {
          failPending(new AndromedusError("unavailable", "Token rotation aborted."));
          return;
        }
        const closeCode = typeof event?.code === "number" ? event.code : 1006;
        const closeReason = typeof event?.reason === "string" ? event.reason : "";
        const classified = classifyWsCloseAuthError(event, opened, token, pendingAuthErr);
        const err =
          classified?.error ??
          new AndromedusError("network", "Pending rotation WebSocket closed before completing.");
        if (classified && !classified.emitted) {
          this.emitError(classified.error);
        }
        let closeDecision: "retry" | "stop" | void = undefined;
        if (this.onCloseCallback) {
          closeDecision = this.onCloseCallback({
            code: closeCode,
            reason: closeReason,
            pending: true,
          });
        }
        failPending(err);
        if (closeDecision === "stop") {
          this.stopDueToClose(err);
        }
      });

      nextWs.addEventListener("error", (event) => {
        const authErr = extractWsErrorEventAuthError(event);
        if (swapped) {
          if (this.ws !== nextWs) return;
          if (authErr && !this.lastSocketAuthError) {
            this.lastSocketAuthError = { error: authErr, emitted: false };
          }
          return;
        }
        if (authErr && !pendingAuthErr) {
          pendingAuthErr = { error: authErr, emitted: false };
        }
      });
    });
  }

  private openConnection(): void {
    if (!this.shouldBeConnected()) return;
    this.clearReconnectTimer();
    this.clearHandshakeTimer();
    this.clearStableResetTimer();

    const gen = ++this.connectGeneration;
    this.setStatus(this.reconnectAttempt > 0 ? "reconnecting" : "connecting");
    this.receivedHello = false;
    this.awaitingHello = false;
    this.handshakeCompleted = false;
    this.handshakeSubscribed = false;
    this.handshakeExpectedTopics.clear();
    this.handshakeAckedTopics.clear();
    this.handshakeRequestedSince.clear();
    this.handshakeHadResync = false;
    this.handshakeHadSeqRegression = false;

    const connectAbort = typeof AbortController !== "undefined" ? new AbortController() : null;
    this.connectAbortController = connectAbort;

    if (this.hasHandshakeTimeout()) {
      this.handshakeTimer = setTimeout(() => {
        this.handshakeTimer = null;
        if (gen !== this.connectGeneration || this.handshakeCompleted) return;
        const err = new AndromedusError(
          "timeout",
          `WebSocket handshake timed out after ${this.handshakeTimeoutMs}ms.`,
        );
        const currentWs = this.ws;
        if (!currentWs) {
          this.connectGeneration += 1;
          connectAbort?.abort();
          this.abortTokenFetch();
          if (!this.explicitlyConnected && !this.hasActiveWork()) {
            this.autoWsWarm = false;
            this.clearIdleCloseTimer();
          }
          this.emitError(err);
          this.rejectPendingAuth(err);
          this.rejectReadyWaiters(err);
          if (!this.shouldBeConnected()) {
            this.setStatus("idle");
            return;
          }
          this.scheduleReconnect();
          return;
        }
        connectAbort?.abort();
        this.abortTokenFetch();
        this.emitError(err);
        this.rejectPendingAuth(err);
        this.rejectReadyWaiters(err);
        if (gen !== this.connectGeneration || !this.shouldBeConnected()) return;
        if (currentWs.readyState === WS_OPEN || currentWs.readyState === WS_CONNECTING) {
          currentWs.close(4000, "handshake_timeout");
        } else {
          this.scheduleReconnect();
        }
      }, this.handshakeTimeoutMs);
    }

    const start = async () => {
      let token = this.currentToken;
      if (this.getTokenFn) {
        try {
          const fetched = await this.readToken(connectAbort?.signal);
          if (gen !== this.connectGeneration || !this.shouldBeConnected()) return;
          token = fetched ?? null;
          this.replaceToken(token, { preserveCursors: this.preserveCursorsOnReconnect });
        } catch (err) {
          if (gen !== this.connectGeneration) return;
          this.clearHandshakeTimer();
          if (!this.explicitlyConnected && !this.hasActiveWork()) {
            this.autoWsWarm = false;
            this.clearIdleCloseTimer();
          }
          const liveErr =
            err instanceof AndromedusError
              ? err
              : new AndromedusError("unauthorized", err instanceof Error ? err.message : "Failed to fetch auth token.", {
                  cause: err,
                });
          this.emitError(liveErr);
          this.rejectReadyWaiters(liveErr);
          if (gen !== this.connectGeneration || !this.shouldBeConnected()) {
            if (!this.shouldBeConnected()) this.setStatus("idle");
            return;
          }
          this.scheduleReconnect();
          return;
        }
      }

      if (gen !== this.connectGeneration || !this.shouldBeConnected()) return;

      let WebSocketImpl: WebSocketConstructor;
      try {
        WebSocketImpl = this.resolveWebSocketCtor();
      } catch (err) {
        this.clearHandshakeTimer();
        this.autoWsWarm = false;
        this.clearIdleCloseTimer();
        const liveErr =
          err instanceof AndromedusError
            ? err
            : new AndromedusError("unavailable", "Unable to construct WebSocket.", { cause: err });
        this.emitError(liveErr);
        this.rejectReadyWaiters(liveErr);
        this.setStatus("idle");
        return;
      }

      const effectiveAuthTransport: LiveAuthTransport =
        this.tokenRotation === "reconnect-overlap" && this.authTransport === "message"
          ? "subprotocol"
          : this.authTransport;
      const { wsUrl, protocols, headers, fallbackProtocols } = this.buildSocketUpgradeParams(
        token,
        effectiveAuthTransport,
      );

      const { ws, headersSent } = createSocketWithFallback(
        WebSocketImpl,
        wsUrl,
        protocols,
        Object.keys(headers).length > 0 ? headers : undefined,
        fallbackProtocols,
      );

      if (gen !== this.connectGeneration) {
        ws.close(1000, "superseded");
        return;
      }

      if ("binaryType" in ws) ws.binaryType = "arraybuffer";
      this.ws = ws;
      this.lastSocketAuthError = null;
      const shouldSendMessageAuthOnOpen =
        this.tokenRotation !== "reconnect-overlap" &&
        Boolean(token) &&
        (this.authTransport === "message" || (this.authTransport === "header" && !headersSent));
      const sentUpgradeToken = shouldSendMessageAuthOnOpen ? null : token;
      let opened = false;
      this.awaitingInitialMessageAuth = shouldSendMessageAuthOnOpen;

      ws.addEventListener("open", () => {
        if (this.ws !== ws) return;
        opened = true;
        this.lastSocketAuthError = null;
        if (this.stableResetMs <= 0 && !this.waitForHello && !this.hasHandshakeTimeout()) {
          this.reconnectAttempt = 0;
        }
        this.serverSupportsRpc = false;
        this.setStatus("connected");
        this.startPingTimer();

        if (this.needsPostOpenAuth && this.currentToken && this.tokenRotation !== "reconnect-overlap") {
          this.needsPostOpenAuth = false;
          this.awaitingInitialMessageAuth = true;
          this.awaitingHello = this.waitForHello;
          this.sendMessage({ type: "auth", token: this.currentToken });
          return;
        }

        if (shouldSendMessageAuthOnOpen && this.currentToken) {
          this.awaitingHello = this.waitForHello;
          this.sendMessage({ type: "auth", token: this.currentToken });
          return;
        }

        this.awaitingInitialMessageAuth = false;
        if (this.waitForHello && !this.receivedHello) {
          this.awaitingHello = true;
          return;
        }
        this.awaitingHello = false;
        this.flushSubscriptions();
        this.resolveReadyWaiters();
        if (this.getTokenExpiresAtFn || this.scheduledTokenExpiresAt !== null) {
          const fallbackExp = this.resolveTokenExpiresAt(null, this.currentToken);
          if (fallbackExp !== null) {
            this.scheduleProactiveRefresh(fallbackExp);
          }
        }
        this.maybeCompleteHandshake();
      });

      ws.addEventListener("message", (event) => {
        if (this.ws !== ws) return;
        this.clearPongTimer();
        if (event.data === "pong") this.streamPacing?.pong(ws);
        if (typeof event.data !== "string") return this.receiveStream(event.data);
        const raw = typeof event.data === "string" ? event.data : "";
        if (!raw || raw === "pong") return;
        let msg: ServerLiveMessage;
        try {
          msg = JSON.parse(raw) as ServerLiveMessage;
        } catch {
          if (this.strictFrames) {
            const err = new AndromedusError("invalid", "Received malformed JSON frame from server.");
            this.emitError(err);
            this.failCurrentSocket(4002, "malformed_frame");
          }
          return;
        }
        this.handleServerMessage(msg);
      });

      ws.addEventListener("close", (event) => {
        this.handlePrimarySocketClose(ws, event, opened, sentUpgradeToken);
      });

      ws.addEventListener("error", (event) => {
        if (this.ws !== ws) return;
        const authErr = extractWsErrorEventAuthError(event);
        if (authErr && !this.lastSocketAuthError) {
          this.lastSocketAuthError = { error: authErr, emitted: false };
        }
      });
    };

    void start();
  }

  private handleServerMessage(msg: ServerLiveMessage): void {
    switch (msg.type) {
      case "hello": {
        if (this.receivedHello && this.strictFrames) {
          const err = new AndromedusError("invalid", "Received duplicate hello frame.");
          this.emitError(err);
          this.failCurrentSocket(4002, "duplicate_hello");
          return;
        }
        this.receivedHello = true;
        if (this.validateHelloCallback && this.ws) {
          let valid = false;
          try {
            valid = Boolean(this.validateHelloCallback(msg, this.ws));
          } catch {
            valid = false;
          }
          if (!valid) {
            const err = new AndromedusError("unauthorized", "Server hello validation failed.", {
              status: 401,
            });
            this.emitError(err);
            this.failCurrentSocket(4002, "invalid_hello");
            return;
          }
        }
        this.serverSupportsRpc = (msg as { rpc?: boolean }).rpc === true;
        if (this.autoWsWarm && !this.serverSupportsRpc && !this.explicitlyConnected && !this.hasActiveWork()) {
          this.disconnect();
          return;
        }
        const expiresAt = this.resolveTokenExpiresAt(msg.expiresAt, this.currentToken);
        const nextAuth: LiveAuthState = {
          authenticated: Boolean(msg.user),
          user: msg.user,
          expiresAt,
        };
        this.setAuthState(nextAuth);
        if (this.awaitingHello) {
          this.awaitingHello = false;
          if (!this.awaitingInitialMessageAuth) {
            this.flushSubscriptions();
            this.resolveReadyWaiters();
          }
        }
        if (!this.awaitingInitialMessageAuth) {
          this.scheduleProactiveRefresh(expiresAt);
          this.maybeCompleteHandshake();
        }
        break;
      }

      case "auth_ok": {
        for (const stream of this.streams.values()) {
          if (stream.dictionary) stream.dictionary = { epoch: 0, ids: [] };
        }
        this.lastSocketAuthError = null;
        const expiresAt = this.resolveTokenExpiresAt(msg.expiresAt, this.currentToken);
        const nextAuth: LiveAuthState = {
          authenticated: Boolean(msg.user),
          user: msg.user,
          expiresAt,
        };
        this.setAuthState(nextAuth);
        this.resolvePendingAuth(nextAuth);
        if (this.awaitingInitialMessageAuth) {
          this.awaitingInitialMessageAuth = false;
          if (!this.awaitingHello) {
            this.flushSubscriptions();
            this.resolveReadyWaiters();
            this.maybeCompleteHandshake();
          }
        }
        this.scheduleProactiveRefresh(expiresAt);
        break;
      }

      case "auth_error": {
        this.directScope++;
        const err = new AndromedusError(normalizeServerErrorCode(msg.code), msg.message, {
          status: msg.code === "limit_exceeded" ? 429 : 401,
        });
        this.lastSocketAuthError = { error: err, emitted: true };
        this.rejectPendingAuth(err);
        this.emitError(err);
        if (this.awaitingInitialMessageAuth) {
          this.awaitingInitialMessageAuth = false;
          this.setAuthState(INITIAL_AUTH_STATE);
          if (!this.awaitingHello) {
            this.flushSubscriptions();
          }
          this.rejectReadyWaiters(err);
        }
        break;
      }

      case "subscribed": {
        const stream = this.streams.get(msg.topic);
        if (stream) {
          stream.replaced = false;
          stream.dictionary = msg.streamVersion === 2 ? { epoch: 0, ids: [] } : undefined;
          stream.readyOn = msg.streamVersion === 1 || msg.streamVersion === 2 ? this.ws : null;
          if (!stream.readyOn) this.emitError(new AndromedusError("invalid", "This server does not support binary streams.", { topic: msg.topic }));
        }
        const prior = this.topicSeq.get(msg.topic);
        const hasValidSeq = this.isValidSeq(msg.seq);
        if (!this.handshakeCompleted && this.handshakeExpectedTopics.has(msg.topic)) {
          const requestedSince = this.handshakeRequestedSince.get(msg.topic);
          if (requestedSince !== undefined && hasValidSeq && msg.seq < requestedSince) {
            this.handshakeHadSeqRegression = true;
          }
          this.handshakeAckedTopics.add(msg.topic);
        }
        if (hasValidSeq) {
          this.topicSeq.set(msg.topic, msg.seq);
        }
        // Older servers skip replay at zero. A reset, a missing replay, or a
        // legacy query without a cursor needs one fresh read after subscribe.
        if (hasValidSeq && prior !== msg.seq && (prior !== undefined ||
          (msg.seq > 0 && /^__fn:(sub|table|dirty):/.test(msg.topic)))) {
          for (const listener of this.resyncListeners.get(msg.topic) ?? []) {
            listener(msg.topic, msg.seq);
          }
        }
        if (Array.isArray(msg.peers)) {
          this.topicPeers.set(msg.topic, msg.peers);
          for (const listener of this.presenceListeners.get(msg.topic) ?? []) {
            listener(msg.peers);
          }
        }
        if (hasValidSeq && this.onSubscribed && this.isTopicActive(msg.topic)) this.onSubscribed(msg.topic, msg.seq);
        this.maybeCompleteHandshake();
        break;
      }

      case "event": {
        if (msg.kind !== "ephemeral" && this.isValidSeq(msg.seq)) {
          const prev = this.topicSeq.get(msg.topic) ?? 0;
          if (msg.seq <= prev) return;
          this.topicSeq.set(msg.topic, msg.seq);
        }
        const liveEvent: LiveEventMessage = {
          seq: msg.seq,
          topic: msg.topic,
          kind: msg.kind,
          event: msg.event,
          payload: msg.payload,
          ts: msg.ts,
        };
        for (const listener of this.eventListeners.get(msg.topic) ?? []) {
          listener(liveEvent);
        }
        break;
      }

      case "resync": {
        if (!this.handshakeCompleted) {
          this.handshakeHadResync = true;
        }
        if (this.isValidSeq(msg.seq)) {
          this.topicSeq.set(msg.topic, msg.seq);
        }
        for (const listener of this.resyncListeners.get(msg.topic) ?? []) {
          listener(msg.topic, msg.seq);
        }
        break;
      }

      case "presence": {
        if (Array.isArray(msg.peers)) {
          this.topicPeers.set(msg.topic, msg.peers);
          for (const listener of this.presenceListeners.get(msg.topic) ?? []) {
            listener(msg.peers);
          }
        }
        break;
      }

      case "query_data": {
        const sub = this.querySubs.get(msg.subId);
        if (sub) {
          if (Array.isArray(msg.value)) {
            sub.rows = msg.value.map((el) => {
              const isObj = el !== null && typeof el === "object" && !Array.isArray(el);
              const rec = el as Record<string, unknown>;
              return {
                id: isObj && typeof rec._id === "string" ? rec._id : undefined,
                row: rec,
              };
            });
          } else {
            sub.rows = undefined;
          }
          sub.onUpdate(msg.value);
        }
        break;
      }

      case "query_delta": {
        const sub = this.querySubs.get(msg.subId);
        if (!sub) break;
        if (!sub.rows) {
          if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth && !this.awaitingHello) {
            this.sendMessage({
              type: "query_subscribe",
              subId: msg.subId,
              path: sub.path,
              args: sub.args,
            });
          }
          break;
        }
        const nextRows = sub.rows.slice();
        for (const op of msg.ops) {
          if (op.op === "delete") {
            for (let i = nextRows.length - 1; i >= 0; i--) {
              const entry = nextRows[i]!;
              if (entry.id === op.id || entry.row?._id === op.id) {
                nextRows.splice(i, 1);
              }
            }
          } else if (op.op === "upsert") {
            const idx = nextRows.findIndex(
              (entry) => entry.id === op.id || entry.row?._id === op.id,
            );
            const nextEntry: QuerySubRowEntry = {
              id: op.id,
              sortKey: op.sortKey,
              row: op.row,
            };
            if (idx !== -1) {
              nextRows[idx] = nextEntry;
            } else {
              nextRows.push(nextEntry);
            }
          }
        }
        if (msg.order) {
          const orderField = msg.order.field;
          const isDesc = msg.order.dir === "desc";
          const readSortKey = (entry: QuerySubRowEntry): string | number | null | undefined => {
            if (entry.sortKey !== undefined) return entry.sortKey;
            if (orderField && entry.row && typeof entry.row === "object") {
              return entry.row[orderField] as string | number | null | undefined;
            }
            return undefined;
          };
          nextRows.sort((a, b) => {
            const aKey = readSortKey(a);
            const bKey = readSortKey(b);
            const aNull = aKey === null || aKey === undefined;
            const bNull = bKey === null || bKey === undefined;
            if (aNull && bNull) {
              // Fall through to tie-breaker
            } else if (aNull) {
              return isDesc ? 1 : -1;
            } else if (bNull) {
              return isDesc ? -1 : 1;
            } else {
              const cmp = compareSqlValues(aKey, bKey);
              if (cmp !== 0) {
                return isDesc ? -cmp : cmp;
              }
            }
            const aId = a.id ?? (typeof a.row?._id === "string" ? a.row._id : undefined);
            const bId = b.id ?? (typeof b.row?._id === "string" ? b.row._id : undefined);
            if (aId !== undefined && bId !== undefined && aId !== bId) {
              return aId < bId ? -1 : 1;
            }
            return 0;
          });
        }
        if (typeof msg.limit === "number" && msg.limit >= 0 && nextRows.length > msg.limit) {
          nextRows.length = msg.limit;
        }
        sub.rows = nextRows;
        sub.onUpdate(nextRows.map((entry) => entry.row));
        break;
      }

      case "query_error": {
        const err = normalizeWireError(msg, msg.message || "Live query failed.");
        const sub = this.querySubs.get(msg.subId);
        if (sub?.onError) {
          sub.onError(err);
        } else {
          this.emitError(err);
        }
        break;
      }

      case "rpc_res": {
        const pending = this.pendingRpcs.get(msg.id);
        if (!pending) break;
        this.pendingRpcs.delete(msg.id);
        pending.cleanup();
        if (msg.ok) {
          if (pending.timing && this.onRpcTiming) {
            const { started, sent, kind, path } = pending.timing;
            try {
              this.onRpcTiming({ kind, path, elapsedMs: Date.now() - started, socketWaitMs: sent - started,
                hub: msg.timing?.hub, locationHint: msg.timing?.locationHint,
                admissionMs: msg.timing?.admissionMs, executionMs: msg.timing?.executionMs });
            } catch { /* Diagnostics must never interfere with delivery. */ }
          }
          pending.resolve({
            value: msg.value,
            ...(msg.tables !== undefined ? { tables: msg.tables } : {}),
            ...(msg.tableSeq !== undefined ? { tableSeq: msg.tableSeq } : {}),
            ...(msg.reactivity !== undefined ? { reactivity: msg.reactivity } : {}),
          });
        } else {
          pending.reject(normalizeWireError(msg, msg.message || "RPC failed."));
        }
        if (this.pendingRpcs.size === 0 && !this.explicitlyConnected && this.transport !== "ws") {
          this.maybeScheduleIdleClose(msg.ok);
        }
        break;
      }

      case "error": {
        const serverErr: LiveServerError = msg;
        // Older hubs report a generic frame budget even for presence.
        const suggestStream = serverErr.code === "limit_exceeded" && this.localPresence.size > 0 &&
          serverErr.message === "WebSocket message rate limit exceeded (max 60 frames per 10s).";
        const message = suggestStream
          ? serverErr.message + " For frequent position updates, use client.stream() instead of presence."
          : serverErr.message;
        const err = new AndromedusError(normalizeServerErrorCode(serverErr.code), message, {
          topic: serverErr.topic,
        });
        if (!this.strictFrames && serverErr.topic && serverErr.code === "limit_exceeded" &&
            serverErr.message === "Stream room full.") {
          this.retryStreamRejoin(serverErr.topic);
        }
        this.emitError(err);
        if (this.strictFrames) {
          this.failCurrentSocket(4002, "server_error");
        }
        break;
      }

      case "unsubscribed": {
        const stream = this.streams.get(msg.topic);
        if (stream) {
          stream.readyOn = null;
          stream.replaced = msg.reason === "replaced";
        }
        if (stream?.replaced && this.tokenRotation === "reconnect-overlap") {
          // A failed rotation may be observed before the old socket gets
          // its handoff notice. A successful swap ignores old-socket frames.
          if (!this.pendingOverlapWs) this.sendMessage(this.subscription(msg.topic));
          break;
        }
        if (this.strictFrames && (this.isTopicActive(msg.topic) || Boolean(msg.reason))) {
          const err = new AndromedusError(
            "invalid",
            msg.reason || `Server unexpectedly unsubscribed topic "${msg.topic}".`,
            { topic: msg.topic },
          );
          this.emitError(err);
          this.failCurrentSocket(4002, "unexpected_unsubscribed");
        }
        break;
      }

      case "pong":
        break;
    }
  }

  private scheduleReconnect(): void {
    if (
      Number.isFinite(this.maxReconnectAttempts) &&
      this.reconnectAttempt >= this.maxReconnectAttempts
    ) {
      this.clearReconnectTimer();
      this.setStatus("disconnected");
      this.onMaxReconnectAttemptsCallback?.();
      return;
    }
    this.setStatus("reconnecting");
    // Established sessions often lose the socket without an offline event.
    // Bound just the first few retries, then resume the original exponential
    // schedule. Initial joins and explicitly configured backoff stay intact.
    const attempt = this.reconnectAttempt;
    const recovering = this.hasConnectedOnce && this.useRecoveryBackoff;
    const delay = recovering && attempt < 5
      ? Math.min(800, 200 * 2 ** attempt)
      : this.baseBackoffMs * 2 ** (recovering ? attempt - 3 : attempt);
    const base = Math.min(this.maxBackoffMs, delay);
    const jitter = Math.floor(Math.random() * Math.min(1_000, base * 0.3));
    this.reconnectAttempt += 1;
    this.clearReconnectTimer();
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.openConnection();
    }, base + jitter);
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private clearPongTimer(): void {
    if (this.pongTimer) {
      clearTimeout(this.pongTimer);
      this.pongTimer = null;
    }
  }

  private clearPingTimer(): void {
    this.clearPongTimer();
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  private clearIdleCloseTimer(): void {
    this.quietIdleUntil = 0;
    if (this.idleCloseTimer) {
      clearTimeout(this.idleCloseTimer);
      this.idleCloseTimer = null;
    }
  }

  private clearTokenRefreshTimer(): void {
    if (this.tokenRefreshTimer) {
      clearTimeout(this.tokenRefreshTimer);
      this.tokenRefreshTimer = null;
    }
  }

  private clearHandshakeTimer(): void {
    for (const retry of this.streamRejoins.values()) clearTimeout(retry.timer);
    this.streamRejoins.clear();
    if (this.handshakeTimer) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = null;
    }
  }

  private clearStableResetTimer(): void {
    if (this.stableResetTimer) {
      clearTimeout(this.stableResetTimer);
      this.stableResetTimer = null;
    }
  }
}

/** Create a new isomorphic Andromedus client. */
export function createAndromedusClient(options: AndromedusClientOptions): AndromedusClient {
  return new AndromedusClient(options);
}

/** Backwards-compatible alias for `createAndromedusClient`. */
export const createLiveClient = createAndromedusClient;

/**
 * Pool for caching and sharing multiplexed `AndromedusClient` instances per `(hub, shardKey)`
 * across an application.
 */
export class AndromedusClientPool {
  private readonly defaults: AndromedusClientOptions;
  private readonly clients = new Map<string, AndromedusClient>();
  private currentToken: string | null;
  private currentGetToken?: TokenProvider;

  constructor(defaults: AndromedusClientOptions) {
    this.defaults = defaults;
    this.currentToken = defaults.token ?? null;
    this.currentGetToken = defaults.getToken;
  }

  private keyFor(opts?: LiveRoutingOptions): string {
    const hub = opts?.hub?.trim() || this.defaults.hub?.trim() || DEFAULT_HUB;
    const shardKey = opts?.shardKey ?? this.defaults.shardKey ?? "";
    return `${hub}\0${shardKey}`;
  }

  get(opts?: LiveRoutingOptions): AndromedusClient {
    const key = this.keyFor(opts);
    let client = this.clients.get(key);
    if (!client) {
      client = new AndromedusClient({
        ...this.defaults,
        hub: opts?.hub ?? this.defaults.hub,
        shardKey: opts?.shardKey ?? this.defaults.shardKey,
        token: this.currentToken,
        getToken: this.currentGetToken,
      });
      this.clients.set(key, client);
    }
    return client;
  }

  get size(): number {
    return this.clients.size;
  }

  setTokenProvider(getToken: TokenProvider | undefined): void {
    this.currentGetToken = getToken;
    for (const client of this.clients.values()) {
      client.setTokenProvider(getToken);
    }
  }

  async setToken(token: string | null): Promise<void> {
    this.currentToken = token;
    await Promise.all([...this.clients.values()].map((c) => c.setToken(token)));
  }

  async refreshAuth(): Promise<void> {
    await Promise.all([...this.clients.values()].map((c) => c.refreshAuth()));
  }

  disconnectAll(options?: { discardSession?: boolean }): void {
    if (options?.discardSession) {
      this.currentToken = null;
      this.currentGetToken = undefined;
    }
    for (const client of this.clients.values()) {
      client.disconnect(options);
    }
    this.clients.clear();
  }
}

export function createAndromedusClientPool(options: AndromedusClientOptions): AndromedusClientPool {
  return new AndromedusClientPool(options);
}

/** Backwards-compatible alias for `createAndromedusClientPool`. */
export const createLiveClientPool = createAndromedusClientPool;

export {
  AndromedusClient as DurangoLiveClient,
  AndromedusClientPool as DurangoLiveClientPool,
  type AndromedusClientOptions as DurangoLiveClientOptions,
};

export { AndromedusError, DurangoLiveError } from "./types.js";
