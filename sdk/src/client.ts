import {
  getFunctionPath, snapshotQuery, type SnapshotRefs, type SnapshotArgs, type SnapshotResult,
  type FunctionArgs,
  type FunctionReference,
  type FunctionReturnType,
} from "./functions.js";
import type { QueryReactivitySpec } from "./reactivity.js";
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

export type TokenProvider = () => string | null | Promise<string | null>;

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
  /** Milliseconds before token expiry to proactively refresh in-band (default `60_000`). */
  tokenRefreshLeadMs?: number;
  /** Pluggable WebSocket constructor (falls back to `globalThis.WebSocket`). */
  WebSocket?: WebSocketConstructor;
  /** Optional custom `fetch` implementation for Phase 2 function RPC calls (defaults to `globalThis.fetch`). */
  fetch?: ClientFetchLike;
  /**
   * Transport used for function RPC (`query`, `mutation`, `action`):
   * - `"auto"` (default): uses multiplexed WebSocket RPC when connected to a server that advertises `rpc: true` in `hello`, otherwise uses HTTP `fetch`.
   * - `"ws"`: connects and sends function calls over the persistent WebSocket via `rpc_req`.
   * - `"http"`: always uses HTTP `fetch`.
   */
  transport?: LiveFunctionTransport;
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
  /** Close idle socket after all subscribers leave (ms, default `2_000`, set `0` for immediate, `Infinity` to disable). */
  idleCloseMs?: number;
  /** Keepalive `"ping"` interval in ms (default `25_000`, set `0` to disable). */
  pingIntervalMs?: number;
  /** Initial reconnect backoff in ms (default `500`). */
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

export interface SubscribeHandlers<T = unknown> {
  /** Topic cursor read atomically with the initial query. Zero is a valid cursor. */
  since?: number;
  onEvent?: EventListener<T>;
  onResync?: ResyncListener;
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

function jwtPayload(token: string | null): { exp?: unknown; sub?: unknown } | null {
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

  const trimmedPath = parsed.pathname.replace(/\/+$/, "");
  if (options.project && !trimmedPath.includes("/v1/projects/")) {
    parsed.pathname = `${trimmedPath}/v1/projects/${encodeURIComponent(options.project)}/ws`;
  } else if (trimmedPath === "" || /\/v1\/projects\/[^/]+$/.test(trimmedPath)) {
    parsed.pathname = `${trimmedPath}/ws`;
  } else {
    parsed.pathname = trimmedPath;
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
  private readonly scopeListeners = new Set<() => void>();
  private tokenEpoch = 0;
  private pendingToken?: Promise<string | null>;
  private hasResolvedToken: boolean;

  readonly getCacheScope = (): number => this.cacheScope;

  readonly onCacheScope = (listener: () => void): (() => void) => {
    this.scopeListeners.add(listener);
    return () => { this.scopeListeners.delete(listener); };
  };

  private replaceToken(token: string | null): void {
    const changed = this.currentToken !== token && this.hasResolvedToken;
    this.currentToken = token;
    this.hasResolvedToken = true;
    if (changed) {
      this.cacheScope = ++nextCacheScope;
      this.topicSeq.clear();
      this.topicPeers.clear();
      for (const listener of this.scopeListeners) listener();
    }
  }

  private async readToken(): Promise<string | null> {
    if (!this.getTokenFn) return this.currentToken;
    const epoch = this.tokenEpoch;
    const pending = this.pendingToken ??= Promise.resolve(this.getTokenFn()).then(t => t ?? null);
    try {
      const token = await pending;
      if (epoch !== this.tokenEpoch) {
        throw new AndromedusError("unauthorized", "Auth changed while resolving a credential.");
      }
      return token;
    } finally {
      if (this.pendingToken === pending) this.pendingToken = undefined;
    }
  }

  readonly url: string;
  readonly project?: string;
  readonly hub: string;
  readonly shardKey?: string;
  readonly authTransport: LiveAuthTransport;
  readonly transport: LiveFunctionTransport;

  private readonly publishableKey?: string;
  private readonly customHeaders?: Record<string, string>;
  private readonly wsCtor?: WebSocketConstructor;
  private readonly fetchImpl?: ClientFetchLike;
  private readonly fnEndpoints: Record<"query" | "mutation" | "action", string>;
  private readonly baseHeaders: Record<string, string>;
  private readonly tokenRefreshLeadMs: number;
  private readonly idleCloseMs: number;
  private readonly pingIntervalMs: number;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly authTimeoutMs: number;
  private readonly rpcTimeoutMs: number;
  private readonly disconnectOnBackground: boolean;
  private readonly lifecycleAdapter: LiveLifecycleAdapter | null;

  private getTokenFn?: TokenProvider;
  private currentToken: string | null;
  private lastRefreshedToken: string | null = null;
  private authState: LiveAuthState = INITIAL_AUTH_STATE;

  private ws: WebSocketLike | null = null;
  private status: LiveConnectionStatus = "idle";
  private explicitlyConnected = false;
  private connectGeneration = 0;
  private reconnectAttempt = 0;
  private awaitingInitialMessageAuth = false;
  private needsPostOpenAuth = false;
  private pausedForBackground = false;
  private serverSupportsRpc = false;
  private wsRpcActivated = false;
  private lastSocketAuthError: { error: AndromedusError; emitted: boolean } | null = null;

  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private idleCloseTimer: ReturnType<typeof setTimeout> | null = null;
  private tokenRefreshTimer: ReturnType<typeof setTimeout> | null = null;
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
    this.publishableKey = options.publishableKey;
    this.hub = options.hub?.trim() || DEFAULT_HUB;
    this.shardKey = options.shardKey;
    this.customHeaders = options.headers;
    this.wsCtor = options.WebSocket;
    this.fetchImpl = options.fetch;
    this.currentToken = options.token ?? null;
    this.getTokenFn = options.getToken;
    this.hasResolvedToken = Boolean(options.token) || !options.getToken;
    this.authTransport = options.authTransport ?? (options.headers ? "header" : "subprotocol");
    this.transport = options.transport ?? "auto";
    this.tokenRefreshLeadMs = options.tokenRefreshLeadMs ?? DEFAULT_TOKEN_REFRESH_LEAD_MS;
    this.idleCloseMs = options.idleCloseMs ?? DEFAULT_IDLE_CLOSE_MS;
    this.pingIntervalMs = options.pingIntervalMs ?? DEFAULT_PING_INTERVAL_MS;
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
      this.tokenEpoch++;
      this.pendingToken = undefined;
    }
    this.getTokenFn = getToken;
  }

  // -------------------------------------------------------------------------
  // Lifecycle control
  // -------------------------------------------------------------------------

  connect(): void {
    this.explicitlyConnected = true;
    this.pausedForBackground = false;
    this.clearIdleCloseTimer();
    this.attachLifecycle();
    if (!this.ws || this.ws.readyState === WS_CLOSED) {
      this.openConnection();
    }
  }

  disconnect(options?: { discardSession?: boolean }): void {
    this.explicitlyConnected = false;
    this.wsRpcActivated = false;
    this.pausedForBackground = false;
    this.serverSupportsRpc = false;
    this.connectGeneration += 1;
    this.clearReconnectTimer();
    this.clearPingTimer();
    this.clearIdleCloseTimer();
    this.clearTokenRefreshTimer();
    this.detachLifecycle();
    this.awaitingInitialMessageAuth = false;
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
      this.tokenEpoch++;
      this.pendingToken = undefined;
      this.getTokenFn = undefined;
      this.currentToken = this.lastRefreshedToken = null;
      this.setAuthState(INITIAL_AUTH_STATE);
      this.cacheScope = ++nextCacheScope;
      this.topicSeq.clear();
      this.topicPeers.clear();
      for (const listener of this.scopeListeners) listener();
    }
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
    this.tokenEpoch++;
    this.pendingToken = undefined;
    const hadToken = Boolean(this.currentToken);
    this.replaceToken(token);

    if (!token) {
      this.clearAuthAndReconnectOnSignOut(hadToken);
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

  subscribe<T = unknown>(topic: string, handlers: SubscribeHandlers<T>): () => void {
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

    this.ensureConnected();
    if (!wasActive && this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth) {
      const since = this.topicSeq.get(topic);
      this.sendMessage({ type: "subscribe", topic, ...(since !== undefined ? { since } : {}) });
    }

    return () => {
      if (wrappedEvent) this.eventListeners.get(topic)?.delete(wrappedEvent);
      if (handlers.onResync) this.resyncListeners.get(topic)?.delete(handlers.onResync);
      if (!this.isTopicActive(topic)) {
        if (this.ws?.readyState === WS_OPEN) {
          this.sendMessage({ type: "unsubscribe", topic });
        }
        this.maybeScheduleIdleClose();
      }
    };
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
    if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth) {
      if (!wasActive) {
        const since = this.topicSeq.get(topic);
        this.sendMessage({ type: "subscribe", topic, ...(since !== undefined ? { since } : {}) });
      }
      this.sendMessage({ type: "presence", topic, data: initialData });
    }

    let left = false;
    return {
      update: (data: T) => {
        if (left) return;
        this.localPresence.set(topic, data);
        if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth) {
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
    const subId = `q${++this.nextQuerySubId}`;
    const safeArgs =
      args && typeof args === "object" && !Array.isArray(args)
        ? (args as Record<string, unknown>)
        : {};
    this.querySubs.set(subId, {
      path,
      args: safeArgs,
      onUpdate: onUpdate as (value: unknown) => void,
      onError,
    });
    this.ensureConnected();
    if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth) {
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

  private async invokeFunction<T>(
    kind: "query" | "mutation" | "action",
    fnRefOrPath: FunctionReference<any, any, any, any> | string,
    args?: unknown,
    opts?: {
      signal?: AbortSignal;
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
    const path = getFunctionPath(fnRefOrPath);
    const effectiveHub = opts?.hub?.trim() || this.hub;
    const effectiveShardKey = opts?.shardKey !== undefined ? opts.shardKey : this.shardKey;
    const hasRoutingOverride =
      effectiveHub !== this.hub || effectiveShardKey !== this.shardKey;
    const requiresHttp = Boolean(opts?.journal || opts?.subscription || hasRoutingOverride);

    if (!requiresHttp) {
      if (this.transport === "ws") {
        return this.invokeFunctionViaWs<T>(kind, path, args, opts);
      }
      if (
        this.transport === "auto" &&
        this.ws?.readyState === WS_OPEN &&
        !this.awaitingInitialMessageAuth &&
        this.serverSupportsRpc
      ) {
        return this.invokeFunctionViaWs<T>(kind, path, args, opts);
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
        void this.sendInBandAuth(token).catch(() => {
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

    let endpoint = this.fnEndpoints[kind];
    if (hasRoutingOverride) {
      const ep = new URL(buildLiveHttpEndpoint(this.url, this.project, `/fn/${kind}`));
      if (effectiveHub && effectiveHub !== DEFAULT_HUB) ep.searchParams.set("hub", effectiveHub);
      if (effectiveShardKey) ep.searchParams.set("shardKey", effectiveShardKey);
      endpoint = ep.toString();
    }
    const headers: Record<string, string> = token
      ? { ...this.baseHeaders, Authorization: `Bearer ${token}` }
      : this.baseHeaders;

    const payload: Record<string, unknown> = {
      path,
      args: args ?? {},
      ...(opts?.subscription ? { subscription: opts.subscription } : {}),
      ...(opts?.idempotencyKey ? { idempotencyKey: opts.idempotencyKey } : {}),
      ...(opts?.journal ? { expectedSubject: opts.journal.userId } : {}),
    };
    if (effectiveHub && effectiveHub !== DEFAULT_HUB) {
      payload.hub = effectiveHub;
    }
    if (effectiveShardKey) {
      payload.shardKey = effectiveShardKey;
    }

    let res: Response;
    try {
      res = await fetchFn(endpoint, {
        method: "POST",
        headers,
        body: JSON.stringify(payload),
        signal: opts?.signal,
      });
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

    const rawText = await res.text();
    let parsed: unknown = {};
    if (rawText) {
      try {
        parsed = JSON.parse(rawText);
      } catch {
        parsed = { message: rawText };
      }
    }

    if (!res.ok) {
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
    if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth) {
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
        await this.sendInBandAuth(token);
      } else if (this.inflightInBandAuth) {
        await this.inflightInBandAuth;
      } else if (!this.ws || this.ws.readyState !== WS_OPEN || this.awaitingInitialMessageAuth) {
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
      id,
      kind,
      path,
      args: safeArgs,
      ...(opts?.idempotencyKey ? { idempotencyKey: opts.idempotencyKey } : {}),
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
      this.pendingRpcs.set(id, { resolve, reject, cleanup });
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
    for (const topic of this.localPresence.keys()) topics.add(topic);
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
    return !this.pausedForBackground && (this.explicitlyConnected || this.hasActiveWork());
  }

  private isTopicActive(topic: string): boolean {
    return (
      (this.eventListeners.get(topic)?.size ?? 0) > 0 ||
      (this.resyncListeners.get(topic)?.size ?? 0) > 0 ||
      (this.presenceListeners.get(topic)?.size ?? 0) > 0 ||
      this.localPresence.has(topic)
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
        this.handleResume();
      },
      onForeground: () => {
        this.pausedForBackground = false;
        this.handleResume();
      },
      onBackground: () => {
        if (!this.disconnectOnBackground) return;
        this.pausedForBackground = true;
        this.pauseSocket();
      },
    });
  }

  private detachLifecycle(): void {
    if (this.lifecycleUnsub) {
      this.lifecycleUnsub();
      this.lifecycleUnsub = null;
    }
  }

  private handleResume(): void {
    if (!this.shouldBeConnected()) return;
    if (!this.ws || this.ws.readyState === WS_CLOSED) {
      this.reconnectAttempt = 0;
      this.openConnection();
    } else if (this.ws.readyState === WS_OPEN) {
      this.ws.send("ping");
    }
  }

  private pauseSocket(): void {
    this.connectGeneration += 1;
    this.serverSupportsRpc = false;
    this.clearReconnectTimer();
    this.clearPingTimer();
    this.clearTokenRefreshTimer();
    const ws = this.ws;
    this.ws = null;
    if (ws && (ws.readyState === WS_OPEN || ws.readyState === WS_CONNECTING)) {
      ws.close(1000, "background");
    }
    this.rejectPendingRpcs(new AndromedusError("network", "WebSocket closed while waiting for RPC response."));
    this.rejectReadyWaiters(new AndromedusError("network", "WebSocket closed while waiting for RPC response."));
    this.setStatus("idle");
  }

  private ensureConnected(): void {
    this.clearIdleCloseTimer();
    this.attachLifecycle();
    if (this.pausedForBackground) return;
    if (!this.ws || this.ws.readyState === WS_CLOSED) {
      this.openConnection();
    }
  }

  private maybeScheduleIdleClose(): void {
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
    this.idleCloseTimer = setTimeout(closeNow, this.idleCloseMs);
  }

  private reconnectNow(closeError?: AndromedusError): void {
    this.connectGeneration += 1;
    this.serverSupportsRpc = false;
    this.awaitingInitialMessageAuth = false;
    this.needsPostOpenAuth = false;
    this.lastSocketAuthError = null;
    this.clearReconnectTimer();
    this.clearPingTimer();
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
    for (const topic of this.activeTopics()) {
      const since = this.topicSeq.get(topic);
      this.sendMessage({ type: "subscribe", topic, ...(since !== undefined ? { since } : {}) });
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

  private scheduleProactiveRefresh(expiresAt: number | null): void {
    this.clearTokenRefreshTimer();
    if (!this.getTokenFn || !expiresAt || !Number.isFinite(expiresAt)) return;
    if (!this.ws || this.ws.readyState !== WS_OPEN) return;

    const now = Date.now();
    const rawDelay = expiresAt - now - this.tokenRefreshLeadMs;
    const sameAsLast =
      this.lastRefreshedToken !== null &&
      this.currentToken !== null &&
      this.lastRefreshedToken === this.currentToken;
    const minDelay = sameAsLast ? Math.max(500, Math.min(5_000, expiresAt - now)) : 25;
    const delay = Math.max(minDelay, rawDelay);

    this.tokenRefreshTimer = setTimeout(() => {
      this.tokenRefreshTimer = null;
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

  private openConnection(): void {
    if (!this.shouldBeConnected()) return;
    this.clearReconnectTimer();

    const gen = ++this.connectGeneration;
    this.setStatus(this.reconnectAttempt > 0 ? "reconnecting" : "connecting");

    const start = async () => {
      let token = this.currentToken;
      if (this.getTokenFn) {
        try {
          const fetched = await this.readToken();
          if (gen !== this.connectGeneration || !this.shouldBeConnected()) return;
          token = fetched ?? null;
          this.replaceToken(token);
        } catch (err) {
          if (gen !== this.connectGeneration) return;
          const liveErr =
            err instanceof AndromedusError
              ? err
              : new AndromedusError("unauthorized", err instanceof Error ? err.message : "Failed to fetch auth token.", {
                  cause: err,
                });
          this.emitError(liveErr);
          this.rejectReadyWaiters(liveErr);
          this.scheduleReconnect();
          return;
        }
      }

      if (gen !== this.connectGeneration || !this.shouldBeConnected()) return;

      let WebSocketImpl: WebSocketConstructor;
      try {
        WebSocketImpl = this.resolveWebSocketCtor();
      } catch (err) {
        const liveErr =
          err instanceof AndromedusError
            ? err
            : new AndromedusError("unavailable", "Unable to construct WebSocket.", { cause: err });
        this.emitError(liveErr);
        this.rejectReadyWaiters(liveErr);
        this.setStatus("idle");
        return;
      }

      const protocols: string[] = [WS_SUBPROTOCOL_V1];
      if (this.authTransport === "subprotocol") {
        if (this.publishableKey) {
          protocols.push(`${WS_SUBPROTOCOL_PK_PREFIX}${this.publishableKey}`);
        }
        if (token) {
          protocols.push(`${WS_SUBPROTOCOL_AUTH_PREFIX}${token}`);
        }
      }

      const headers: Record<string, string> = { ...(this.customHeaders ?? {}) };
      if (this.authTransport === "header") {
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
        hub: this.hub,
        shardKey: this.shardKey,
        publishableKey: this.publishableKey,
        token,
        includeTokenInQuery: this.authTransport === "query",
        includePublishableKeyInQuery:
          this.authTransport !== "header" && this.authTransport !== "subprotocol",
      });

      const fallbackProtocols =
        this.authTransport === "header" && this.publishableKey
          ? [WS_SUBPROTOCOL_V1, `${WS_SUBPROTOCOL_PK_PREFIX}${this.publishableKey}`]
          : undefined;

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

      this.ws = ws;
      this.lastSocketAuthError = null;
      const shouldSendMessageAuthOnOpen =
        Boolean(token) && (this.authTransport === "message" || (this.authTransport === "header" && !headersSent));
      const sentUpgradeToken = shouldSendMessageAuthOnOpen ? null : token;
      let opened = false;
      this.awaitingInitialMessageAuth = shouldSendMessageAuthOnOpen;

      ws.addEventListener("open", () => {
        if (this.ws !== ws) return;
        opened = true;
        this.lastSocketAuthError = null;
        this.reconnectAttempt = 0;
        this.serverSupportsRpc = false;
        this.setStatus("connected");

        if (this.pingIntervalMs > 0) {
          this.clearPingTimer();
          this.pingTimer = setInterval(() => {
            if (this.ws && this.ws.readyState === WS_OPEN) {
              // Plain "ping" triggers hibernatable WebSocket auto-response ("pong").
              this.ws.send("ping");
            }
          }, this.pingIntervalMs);
        }

        if (this.needsPostOpenAuth && this.currentToken) {
          this.needsPostOpenAuth = false;
          this.awaitingInitialMessageAuth = true;
          this.sendMessage({ type: "auth", token: this.currentToken });
          return;
        }

        if (shouldSendMessageAuthOnOpen && this.currentToken) {
          this.sendMessage({ type: "auth", token: this.currentToken });
          return;
        }

        this.awaitingInitialMessageAuth = false;
        this.flushSubscriptions();
        this.resolveReadyWaiters();
      });

      ws.addEventListener("message", (event) => {
        if (this.ws !== ws) return;
        const raw = typeof event.data === "string" ? event.data : "";
        if (!raw || raw === "pong") return;
        let msg: ServerLiveMessage;
        try {
          msg = JSON.parse(raw) as ServerLiveMessage;
        } catch {
          return;
        }
        this.handleServerMessage(msg);
      });

      ws.addEventListener("close", (event) => {
        if (this.ws !== ws) return;
        const socketAuthErr = this.lastSocketAuthError;
        this.ws = null;
        this.lastSocketAuthError = null;
        this.serverSupportsRpc = false;
        this.clearPingTimer();
        this.clearTokenRefreshTimer();
        this.awaitingInitialMessageAuth = false;

        const classifiedAuth = classifyWsCloseAuthError(
          event,
          opened,
          sentUpgradeToken,
          socketAuthErr,
        );
        if (classifiedAuth) {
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

        if (!this.shouldBeConnected()) {
          this.setStatus("idle");
          return;
        }
        this.scheduleReconnect();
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
        this.serverSupportsRpc = (msg as { rpc?: boolean }).rpc === true;
        const expiresAt = msg.expiresAt ?? decodeJwtExpMs(this.currentToken);
        const nextAuth: LiveAuthState = {
          authenticated: Boolean(msg.user),
          user: msg.user,
          expiresAt,
        };
        this.setAuthState(nextAuth);
        if (!this.awaitingInitialMessageAuth) {
          this.scheduleProactiveRefresh(expiresAt);
        }
        break;
      }

      case "auth_ok": {
        this.lastSocketAuthError = null;
        const expiresAt = msg.expiresAt ?? decodeJwtExpMs(this.currentToken);
        const nextAuth: LiveAuthState = {
          authenticated: Boolean(msg.user),
          user: msg.user,
          expiresAt,
        };
        this.setAuthState(nextAuth);
        this.resolvePendingAuth(nextAuth);
        if (this.awaitingInitialMessageAuth) {
          this.awaitingInitialMessageAuth = false;
          this.flushSubscriptions();
          this.resolveReadyWaiters();
        }
        this.scheduleProactiveRefresh(expiresAt);
        break;
      }

      case "auth_error": {
        const err = new AndromedusError(normalizeServerErrorCode(msg.code), msg.message, {
          status: 401,
        });
        this.lastSocketAuthError = { error: err, emitted: true };
        this.rejectPendingAuth(err);
        this.emitError(err);
        if (this.awaitingInitialMessageAuth) {
          this.awaitingInitialMessageAuth = false;
          this.setAuthState(INITIAL_AUTH_STATE);
          this.flushSubscriptions();
          this.rejectReadyWaiters(err);
        }
        break;
      }

      case "subscribed": {
        const prior = this.topicSeq.get(msg.topic);
        this.topicSeq.set(msg.topic, msg.seq);
        // Older servers skip replay at zero. A reset, a missing replay, or a
        // legacy query without a cursor needs one fresh read after subscribe.
        if (prior !== msg.seq && (prior !== undefined ||
          (msg.seq > 0 && /^__fn:(sub|table|dirty):/.test(msg.topic)))) {
          for (const listener of this.resyncListeners.get(msg.topic) ?? []) {
            listener(msg.topic, msg.seq);
          }
        }
        this.topicPeers.set(msg.topic, msg.peers);
        for (const listener of this.presenceListeners.get(msg.topic) ?? []) {
          listener(msg.peers);
        }
        break;
      }

      case "event": {
        if (msg.kind !== "ephemeral") {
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
        this.topicSeq.set(msg.topic, msg.seq);
        for (const listener of this.resyncListeners.get(msg.topic) ?? []) {
          listener(msg.topic, msg.seq);
        }
        break;
      }

      case "presence": {
        this.topicPeers.set(msg.topic, msg.peers);
        for (const listener of this.presenceListeners.get(msg.topic) ?? []) {
          listener(msg.peers);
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
          if (this.ws?.readyState === WS_OPEN && !this.awaitingInitialMessageAuth) {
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
              let cmp = 0;
              if (typeof aKey === "number" && typeof bKey === "number") {
                cmp = aKey < bKey ? -1 : aKey > bKey ? 1 : 0;
              } else {
                const aStr = String(aKey);
                const bStr = String(bKey);
                cmp = aStr < bStr ? -1 : aStr > bStr ? 1 : 0;
              }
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
          pending.resolve({
            value: msg.value,
            ...(msg.tables !== undefined ? { tables: msg.tables } : {}),
            ...(msg.tableSeq !== undefined ? { tableSeq: msg.tableSeq } : {}),
          });
        } else {
          pending.reject(normalizeWireError(msg, msg.message || "RPC failed."));
        }
        if (this.pendingRpcs.size === 0 && !this.explicitlyConnected && this.transport !== "ws") {
          this.maybeScheduleIdleClose();
        }
        break;
      }

      case "error": {
        const serverErr: LiveServerError = msg;
        this.emitError(
          new AndromedusError(normalizeServerErrorCode(serverErr.code), serverErr.message, {
            topic: serverErr.topic,
          }),
        );
        break;
      }

      case "unsubscribed":
      case "pong":
        break;
    }
  }

  private scheduleReconnect(): void {
    this.setStatus("reconnecting");
    const base = Math.min(this.maxBackoffMs, this.baseBackoffMs * 2 ** this.reconnectAttempt);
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

  private clearPingTimer(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  private clearIdleCloseTimer(): void {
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
