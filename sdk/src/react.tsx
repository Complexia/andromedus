import type { ComputeJob, ComputeJobId } from "./compute-jobs.js";
export type { ComputeJob, ComputeJobId } from "./compute-jobs.js";
export type { ComputeReference } from "./functions.js";
import { AppAuthProvider } from "./managed-react.js";
import type { AppAuthMode } from "./managed-auth.js";
export { useUser, SignIn, UserButton } from "./managed-react.js";
export { createAppAuth, type AppAuthClient, type AppAuthMode, type AppAuthOptions, type AppAuthState, type AppSession, type AppUser, type SignInMethods, type AuthBranding, type SignInMethod, type SocialProvider, type MailPurpose, type AccountSecurity, type AuthenticatorSetup } from "./managed-auth.js";
import { signInWithDurango, type DurangoSession } from "./app-auth.js";
export type { DurangoSession } from "./app-auth.js";
import { enqueueMutation, recoverMutations, queryPersistence, type QueryPersistence, type MutationPersistence } from "./react-offline.js";
export { createIndexedDBStorage, type AsyncOfflineStorage } from "./offline-storage.js";
export type { QueryPersistence, MutationPersistence } from "./react-offline.js";
import {
  QueryClientContext,
  onlineManager,
  hashKey,
  type QueryKey,
  type UseQueryOptions,
  type UseQueryResult,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import {
  type ReactNode,
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import {
  DurangoLiveClient,
  DurangoLiveClientPool,
  type DurangoLiveClientOptions,
  type OptionalArgsTuple,
  type PresenceHandle,
} from "./client.js";
import type { DocObject } from "./doc-engine.js";
import type { LiveDoc, LiveDocOptions, LiveDocSnapshot } from "./live-doc.js";
export type { LiveDoc, LiveDocOptions, LiveDocSnapshot, LiveDocStatus } from "./live-doc.js";
import {
  getFunctionPath, snapshotQuery, type SnapshotRefs, type SnapshotArgs, type SnapshotResult,
  isFunctionReference,
  type FunctionArgs,
  type FunctionReference,
  type FunctionReturnType,
  type PaginateResult,
} from "./functions.js";
import {
  ROW_DIFF_EVENT,
  applyRowDiffToCache,
  applyRowDiffToPaginatedPages,
  flattenPaginatedPages,
  isRowDiffPayload,
  type PaginatedPage,
  type QueryReactivitySpec,
  type RowDiffPayload,
} from "./reactivity.js";
import {
  AndromedusError,
  DurangoLiveError,
  type LiveAuthState,
  type LiveConnectionStatus,
  type LiveEventMessage,
  type LivePresencePeer,
  type LiveRoutingOptions,
} from "./types.js";

const IDLE_AUTH_STATE: LiveAuthState = Object.freeze({
  authenticated: false,
  user: null,
  expiresAt: null,
});

export interface DurangoSignInButtonProps {
  project: string;
  /** Supply session?.token ?? null to the provider for this project. */
  onSession: (session: DurangoSession | null) => void;
  className?: string;
}

/** User-initiated sign-in for a hosted app. Revokes local access on expiry, project switch or unmount. */
export function DurangoSignInButton({ project, onSession, className }: DurangoSignInButtonProps) {
  const callback = useRef(onSession);
  callback.current = onSession;
  const pending = useRef<AbortController | null>(null);
  const active = useRef(false);
  const [expiresAt, setExpiresAt] = useState<number | null>(null);
  const [waiting, setWaiting] = useState(false);
  const [message, setMessage] = useState("");

  const clear = useCallback((expired = false) => {
    active.current = false;
    setExpiresAt(null);
    setMessage(expired ? "Session expired. Sign in again." : "Signed out.");
    callback.current(null);
  }, []);

  useEffect(() => {
    setWaiting(false);
    setExpiresAt(null);
    setMessage("");
    return () => {
      pending.current?.abort();
      pending.current = null;
      if (active.current) callback.current(null);
      active.current = false;
    };
  }, [project]);

  useEffect(() => {
    if (!expiresAt) return;
    let timeout: ReturnType<typeof setTimeout>;
    const check = () => {
      clearTimeout(timeout);
      if (!active.current) return;
      const remaining = expiresAt - Date.now();
      if (remaining <= 0) clear(true);
      else timeout = setTimeout(check, Math.min(remaining, 2_147_483_647));
    };
    check();
    document.addEventListener("visibilitychange", check);
    window.addEventListener("pageshow", check);
    return () => {
      clearTimeout(timeout);
      document.removeEventListener("visibilitychange", check);
      window.removeEventListener("pageshow", check);
    };
  }, [expiresAt, clear]);

  const click = async () => {
    if (active.current) return clear();
    if (pending.current) return pending.current.abort();
    const controller = new AbortController();
    pending.current = controller;
    setWaiting(true);
    setMessage("Complete sign-in in the Durango window.");
    try {
      const session = await signInWithDurango(project, controller.signal);
      if (controller.signal.aborted) return;
      active.current = true;
      setExpiresAt(session.expiresAt);
      setMessage("Signed in.");
      callback.current(session);
    } catch (err) {
      if (pending.current === controller) setMessage(err instanceof Error ? err.message : "Sign-in failed.");
    } finally {
      if (pending.current === controller) {
        pending.current = null;
        setWaiting(false);
      }
    }
  };
  return (
    <span>
      <button type="button" className={className} onClick={click}>
        {waiting ? "Cancel sign-in" : expiresAt ? "Sign out" : "Sign in with Durango"}
      </button>
      <span role="status" aria-live="polite">{message}</span>
    </span>
  );
}

interface LiveContextValue {
  switchingToken?: boolean;
  getClient: (opts?: LiveRoutingOptions) => DurangoLiveClient;
}

const DurangoLiveContext = createContext<LiveContextValue | null>(null);

export interface LiveHookOptions extends LiveRoutingOptions {
  /** Optional explicit client override (bypasses `AndromedusProvider` / `DurangoLiveProvider` context). */
  client?: DurangoLiveClient;
}

export type DurangoLiveProviderProps =
  | {
      /** Pre-configured single client instance. */
      client: DurangoLiveClient;
      pool?: undefined;
      children: ReactNode;
    }
  | {
      /** Pre-configured client pool instance. */
      pool: DurangoLiveClientPool;
      client?: undefined;
      children: ReactNode;
    }
  | (DurangoLiveClientOptions & {
      client?: undefined;
      pool?: undefined;
      auth?: AppAuthMode;
      authOrigin?: string;
      children: ReactNode;
    });

/**
 * React context provider for Andromedus.
 *
 * Accepts either a pre-built `client` / `pool` or connection config (`url`, `project`, `getToken`,
 * `token`, etc.). Works seamlessly with Clerk, WorkOS, Better Auth, NextAuth, or custom JWTs:
 * changing `token` updates auth in-band without dropping the WebSocket.
 */
export function DurangoLiveProvider(props: DurangoLiveProviderProps): ReactNode {
  if ("auth" in props && props.auth) {
    const { auth, authOrigin, project, publishableKey, ...config } = props;
    if (!project || !publishableKey || config.getToken || config.token != null) {
      throw new Error("Managed auth needs a project and publishable key without an external token provider.");
    }
    return (
      <AppAuthProvider project={project} publishableKey={publishableKey} mode={auth} authOrigin={authOrigin} fetch={config.fetch}>
        {(session, client) => (
          <LiveProvider {...config} key={project + ":" + (session?.user.id ?? "signed-out")} project={project} publishableKey={publishableKey}
            token={session?.token ?? null} getToken={client.getToken} />
        )}
      </AppAuthProvider>
    );
  }
  return <LiveProvider {...props} />;
}

function LiveProvider(props: DurangoLiveProviderProps): ReactNode {
  const { children } = props;

  const isExternalClient = "client" in props && props.client !== undefined;
  const isExternalPool = "pool" in props && props.pool !== undefined;

  const externalClient = isExternalClient ? props.client : undefined;
  const externalPool = isExternalPool ? props.pool : undefined;

  const configProps =
    !isExternalClient && !isExternalPool
      ? (props as DurangoLiveClientOptions & { children: ReactNode })
      : null;

  // Keep latest getToken / fetch / lifecycle / WebSocket / headers in refs so re-renders with inline
  // callbacks never tear down active WebSocket connections.
  const getTokenRef = useRef(configProps?.getToken);
  getTokenRef.current = configProps?.getToken;
  const fetchRef = useRef(configProps?.fetch);
  fetchRef.current = configProps?.fetch;

  const stableGetToken = useMemo(() => {
    if (!configProps?.getToken) return undefined;
    return () => getTokenRef.current?.() ?? null;
  }, [Boolean(configProps?.getToken)]);

  const stableFetch = useMemo(() => {
    if (!configProps?.fetch) return undefined;
    return (input: string | URL | Request, init?: RequestInit) =>
      fetchRef.current!(input, init);
  }, [Boolean(configProps?.fetch)]);

  const ownedPool = useMemo(() => {
    if (!configProps) return null;
    return new DurangoLiveClientPool({
      url: configProps.url,
      project: configProps.project,
      publishableKey: configProps.publishableKey,
      hub: configProps.hub,
      shardKey: configProps.shardKey,
      token: configProps.token,
      getToken: stableGetToken,
      tokenRefreshLeadMs: configProps.tokenRefreshLeadMs,
      WebSocket: configProps.WebSocket,
      fetch: stableFetch,
      transport: configProps.transport,
      headers: configProps.headers,
      authTransport: configProps.authTransport,
      lifecycle: configProps.lifecycle,
      idleCloseMs: configProps.idleCloseMs,
      pingIntervalMs: configProps.pingIntervalMs,
      baseBackoffMs: configProps.baseBackoffMs,
      maxBackoffMs: configProps.maxBackoffMs,
      authTimeoutMs: configProps.authTimeoutMs,
      rpcTimeoutMs: configProps.rpcTimeoutMs,
      disconnectOnBackground: configProps.disconnectOnBackground,
    });
    // Recreate pool only when core endpoint identity changes.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    configProps?.url,
    configProps?.project,
    configProps?.publishableKey,
    configProps?.authTransport,
    configProps?.transport,
    configProps?.hub,
    configProps?.shardKey,
  ]);

  // Keep owned pool's getToken in sync if the prop toggles between defined and undefined.
  useEffect(() => {
    ownedPool?.setTokenProvider(stableGetToken);
  }, [ownedPool, stableGetToken]);

  // Propagate static `token` prop updates in-band without reconnecting.
  const firstTokenRenderRef = useRef(true);
  const configToken = configProps?.token;
  // Children render before the effect updates the pool. Hide documents until
  // setToken has synchronously invalidated the previous account's handles.
  const [appliedToken, setAppliedToken] = useState(configToken);
  const switchingToken = !!ownedPool && configToken !== appliedToken;
  useEffect(() => {
    if (!ownedPool) return;
    if (firstTokenRenderRef.current) {
      firstTokenRenderRef.current = false;
      setAppliedToken(configToken);
      return;
    }
    void ownedPool.setToken(configToken ?? null).catch(() => {
      // Errors are surfaced via client.onError listeners.
    });
    setAppliedToken(configToken);
  }, [ownedPool, configToken]);

  // React StrictMode remounts effects synchronously with the same pool.
  // Discard credentials and queued requests only after a real teardown.
  const mountedPool = useRef<DurangoLiveClientPool | null>(null);
  useEffect(() => {
    if (!ownedPool) return;
    mountedPool.current = ownedPool;
    return () => {
      mountedPool.current = null;
      queueMicrotask(() => {
        if (mountedPool.current !== ownedPool) ownedPool.disconnectAll({ discardSession: true });
      });
    };
  }, [ownedPool]);

  const contextValue = useMemo<LiveContextValue>(() => {
    if (externalClient) {
      return {
        getClient: () => externalClient,
      };
    }
    const pool = externalPool ?? ownedPool!;
    return {
      switchingToken,
      getClient: (opts) => pool.get(opts),
    };
  }, [externalClient, externalPool, ownedPool, switchingToken]);

  return (
    <DurangoLiveContext.Provider value={contextValue}>
      {children}
    </DurangoLiveContext.Provider>
  );
}

/** Retrieve the active `AndromedusClient` (`DurangoLiveClient`) for a hub / shardKey. */
export function useLiveClient(opts?: LiveHookOptions): DurangoLiveClient {
  const ctx = useContext(DurangoLiveContext);
  const explicitClient = opts?.client;
  const hub = opts?.hub;
  const shardKey = opts?.shardKey;

  return useMemo(() => {
    if (explicitClient) return explicitClient;
    if (!ctx) {
      throw new DurangoLiveError(
        "invalid",
        "useLiveClient must be used inside a <DurangoLiveProvider> or passed an explicit `client` option.",
      );
    }
    return ctx.getClient({ hub, shardKey });
  }, [ctx, explicitClient, hub, shardKey]);
}

/** Observe the WebSocket connection status ("idle" | "connecting" | "connected" | "reconnecting"). */
export function useLiveStatus(opts?: LiveHookOptions): LiveConnectionStatus {
  const client = useLiveClient(opts);
  const subscribe = useCallback(
    (onStoreChange: () => void) => {
      let initialized = false;
      return client.onStatus(() => {
        if (!initialized) {
          initialized = true;
          return;
        }
        onStoreChange();
      });
    },
    [client],
  );
  const getSnapshot = useCallback(() => client.getStatus(), [client]);
  const getServerSnapshot = useCallback((): LiveConnectionStatus => "idle", []);
  return useSyncExternalStore(subscribe, getSnapshot, getServerSnapshot);
}

/**
 * Lazy connection-status subscription used by query hooks: components that never
 * read `liveStatus` pay zero re-renders on WebSocket reconnect transitions.
 */
function useLazyLiveStatus(client: DurangoLiveClient): () => LiveConnectionStatus {
  const trackedRef = useRef(false);
  const subscribe = useCallback(
    (onStoreChange: () => void) => {
      let initialized = false;
      return client.onStatus(() => {
        if (!initialized) {
          initialized = true;
          return;
        }
        if (trackedRef.current) {
          onStoreChange();
        }
      });
    },
    [client],
  );
  const getSnapshot = useCallback(
    (): LiveConnectionStatus | null => (trackedRef.current ? client.getStatus() : null),
    [client],
  );
  const getServerSnapshot = useCallback((): LiveConnectionStatus | null => null, []);
  useSyncExternalStore(subscribe, getSnapshot, getServerSnapshot);
  return useCallback((): LiveConnectionStatus => {
    trackedRef.current = true;
    return client.getStatus();
  }, [client]);
}

/** Observe the current Andromedus session auth state (`{ user, expiresAt, authenticated }`). */
export function useLiveAuth(opts?: LiveHookOptions): LiveAuthState {
  const client = useLiveClient(opts);
  const subscribe = useCallback(
    (onStoreChange: () => void) => {
      let initialized = false;
      return client.onAuth(() => {
        if (!initialized) {
          initialized = true;
          return;
        }
        onStoreChange();
      });
    },
    [client],
  );
  const getSnapshot = useCallback(() => client.getAuthState(), [client]);
  const getServerSnapshot = useCallback(() => IDLE_AUTH_STATE, []);
  return useSyncExternalStore(subscribe, getSnapshot, getServerSnapshot);
}

/** Subscribe imperatively to push events on a topic (notifications, toasts, cursors). SSR-safe. */
export function useLiveEvent<T = unknown>(
  topic: string | null | undefined,
  onEvent: (event: LiveEventMessage<T>) => void,
  opts?: LiveHookOptions & { enabled?: boolean },
): void {
  const client = useLiveClient(opts);
  const handlerRef = useRef(onEvent);
  handlerRef.current = onEvent;
  const enabled = opts?.enabled ?? true;

  useEffect(() => {
    if (!enabled || !topic) return;
    return client.subscribe<T>(topic, {
      onEvent: (msg) => handlerRef.current(msg),
    });
  }, [client, enabled, topic]);
}

function stableSerialize(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean" || typeof value === "number" || typeof value === "string") {
    return JSON.stringify(value);
  }
  if (value instanceof Date) {
    return JSON.stringify(value.toISOString());
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => stableSerialize(item)).join(",")}]`;
  }
  if (typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>)
      .filter(([, v]) => v !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${stableSerialize(v)}`).join(",")}}`;
  }
  return JSON.stringify(String(value));
}

export interface UseLiveQueryOptions<
  TQueryFnData,
  TError = Error,
  TData = TQueryFnData,
  TQueryKey extends QueryKey = QueryKey,
> extends Omit<UseQueryOptions<TQueryFnData, TError, TData, TQueryKey>, "queryKey" | "queryFn">,
    LiveHookOptions {
  queryKey: TQueryKey;
  queryFn: () => Promise<TQueryFnData>;
  /** Topic(s) to subscribe to. Publishing deltas or invalidations updates this query in real time. */
  topic: string | readonly string[] | null | undefined;
  /**
   * Optional direct-delta reducer: return the updated cached value to patch TanStack Query in-place
   * with zero DB reads per viewer. Return `undefined` to fall back to invalidating and refetching.
   */
  onEvent?: (
    previous: TQueryFnData | undefined,
    event: LiveEventMessage,
  ) => TQueryFnData | undefined;
}

interface LiveQueryMeta {
  tables: string[];
  reactivity?: QueryReactivitySpec;
  tableSeq?: Record<string, number>;
}

// TanStack deduplicates the fetch across all observers. Keep its subscription metadata
// with that same Query so a second observer still receives updates after the first leaves.
const liveMeta = new WeakMap<object, LiveQueryMeta>();
function useQueryMeta(qc: ReturnType<typeof useQueryClient>, key: QueryKey, enabled = true) {
  const keyHash = enabled ? hashKey(key) : "";
  const get = useCallback(() => {
    if (!enabled) return undefined;
    const q = qc.getQueryCache().get(keyHash);
    return q ? liveMeta.get(q) : undefined;
  }, [qc, keyHash, enabled]);
  const listen = useCallback((change: () => void) => {
    if (!enabled) return () => {};
    const cache = qc.getQueryCache();
    return cache.subscribe(event => {
      if (event.query.queryHash !== keyHash) return;
      if (
        (event.type === "updated" && event.action.type === "success") ||
        event.type === "removed"
      ) {
        change();
      }
    });
  }, [qc, keyHash, enabled]);
  return useSyncExternalStore(listen, get, get);
}

// Deduplicate per-event row.diff patching & fallback invalidations when multiple
// components mount the same query key simultaneously.
const handledQueryEventByCache = new WeakMap<LiveEventMessage, WeakMap<object, Set<string>>>();
function claimQueryEvent(
  qc: ReturnType<typeof useQueryClient>,
  msg: LiveEventMessage,
  scope: number,
  queryKey: QueryKey,
): boolean {
  let byQc = handledQueryEventByCache.get(msg);
  if (!byQc) handledQueryEventByCache.set(msg, (byQc = new WeakMap()));
  let keys = byQc.get(qc);
  if (!keys) byQc.set(qc, (keys = new Set()));
  const token = `${scope}\0${hashKey(queryKey)}`;
  if (keys.has(token)) return false;
  keys.add(token);
  return true;
}

function startSeq(meta: LiveQueryMeta | undefined, topic: string) {
  if (meta?.reactivity?.subscriptionTopic === topic) return meta.reactivity.startSeq;
  if (topic.startsWith("__fn:dirty:")) return meta?.tableSeq?.[topic.slice("__fn:dirty:".length)];
}

// All notifications for one hosted transaction carry the same commit sequence.
// Refresh each affected query once, in a single TanStack batch. Track per query,
// since reconnect replay may contain only one table of a multi-table commit.
const lastDirtyCommit = new WeakMap<object, number>();
const handledByCache = new WeakMap<LiveEventMessage, WeakSet<object>>();
function refreshHosted(
  qc: ReturnType<typeof useQueryClient>,
  scope: number,
  msg: LiveEventMessage,
): boolean {
  if (msg.kind !== "invalidate" || !msg.topic.startsWith("__fn:dirty:")) return false;
  const payload = msg.payload as { commitSeq?: number; tables?: unknown[] } | null;
  const commit = payload?.commitSeq;
  if (!payload || !Number.isSafeInteger(commit) || !Array.isArray(payload.tables)) return false;
  let seen = handledByCache.get(msg);
  if (seen?.has(qc)) return true;
  if (!seen) handledByCache.set(msg, seen = new WeakSet());
  seen.add(qc);
  const tables = new Set(payload.tables);
  const topicTable = msg.topic.slice("__fn:dirty:".length);
  tables.add(topicTable);
  const affected = new Set<object>();
  for (const query of qc.getQueryCache().getAll()) {
    if (query.queryKey[1] !== scope || lastDirtyCommit.get(query) === commit) continue;
    const meta = liveMeta.get(query);
    if (!meta?.tableSeq || !meta.tables.some(name => tables.has(name))) continue;
    // A refresh can overtake reconnect replay or a later live frame. Only
    // compare sequences within the same topic. Other observers may still need
    // this commit even when this query has already read through it.
    const through = meta.tableSeq[topicTable];
    if (typeof through === "number" && msg.seq <= through) continue;
    lastDirtyCommit.set(query, commit!);
    affected.add(query);
  }
  if (affected.size) void qc.invalidateQueries({ predicate: query => affected.has(query) });
  return true;
}

function useCacheScope(client: DurangoLiveClient) {
  return useSyncExternalStore(client.onCacheScope, client.getCacheScope, client.getCacheScope);
}

/** Follow one job using status reads. Pass null to stop watching. */
export function useJob<T = unknown>(
  id: ComputeJobId<T> | null | undefined,
  options?: Pick<LiveHookOptions, "client">,
): { job: ComputeJob<T> | null; error: AndromedusError | null; isLoading: boolean } {
  const client = useLiveClient(options);
  const context = useContext(DurangoLiveContext);
  const switching = !options?.client && context?.switchingToken;
  const scope = useSyncExternalStore(client.onCacheScope, client.getComputeScope, client.getComputeScope);
  const [state, setState] = useState<{
    client: DurangoLiveClient; scope: number; id: string;
    job: ComputeJob<T> | null; error: AndromedusError | null;
  } | null>(null);
  useEffect(() => {
    if (!id || switching) return;
    return client.jobs.watch<T>(id,
      job => setState({ client, id, scope, job, error: null }),
      error => setState({ client, id, scope, job: null, error }),
    );
  }, [client, id, scope, switching]);
  const current = !switching && state?.client === client && state.id === id && state.scope === scope ? state : null;
  return { job: current?.job ?? null, error: current?.error ?? null, isLoading: Boolean(id && !current) };
}

/** One request, read set, and cache entry for a coherent group of public queries. */
export function useLiveSnapshot<R extends SnapshotRefs>(
  refs:R, args: SnapshotArgs<R>, options?:UseTypedLiveQueryOptions<SnapshotResult<R>>,
) {
  const [ref,input] = snapshotQuery(refs,args);
  return useLiveQuery(ref,input,options);
}

export interface UseTypedLiveQueryOptions<TData = unknown, TSelected = TData>
  extends Omit<
      UseQueryOptions<TData, AndromedusError, TSelected, QueryKey>,
      "queryKey" | "queryFn"
    >,
    LiveHookOptions {
  /** Persist only the last successful JSON result. Use a unique scope per user and tenant. */
  persist?: QueryPersistence;
  /** Share a server-pushed query. Defaults on for explicitly selected WS transport. */
  watch?: boolean;
  /** Additional custom topics to subscribe to alongside auto-tracked tables and `__fn:reload`. */
  topics?: readonly string[];
}

/**
 * Reactive live query on top of TanStack Query + Andromedus:
 * - Phase 1 options mode: runs `queryFn` with direct-delta cache patching & topic invalidations.
 * - Phase 2/3 function mode: pass a typed `FunctionReference` (`api.tasks.list`) and args (or `"skip"`).
 *   When the server returns a Phase 3 `QueryReactivitySpec`, subscribes to the fine-grained
 *   `__fn:sub:<id>` topic + `__fn:reload` and applies incoming `row.diff` deltas directly to the
 *   TanStack Query cache with zero extra refetches. Falls back seamlessly to `__fn:table:<table>`
 *   invalidation when `reactivity` is absent.
 * - Never opens a WebSocket during SSR; connects and subscribes cleanly after client mount.
 */
export function useLiveQuery<
  TQueryFnData,
  TError = Error,
  TData = TQueryFnData,
  TQueryKey extends QueryKey = QueryKey,
>(
  options: UseLiveQueryOptions<TQueryFnData, TError, TData, TQueryKey>,
): UseQueryResult<TData, TError> & { liveStatus: LiveConnectionStatus };
export function useLiveQuery<
  Ref extends FunctionReference<"query", "public", any, any>,
  TSelected = FunctionReturnType<Ref>,
>(
  fnRef: Ref,
  args?: FunctionArgs<Ref> | "skip",
  options?: UseTypedLiveQueryOptions<FunctionReturnType<Ref>, TSelected>,
): UseQueryResult<TSelected, AndromedusError> & {
  liveStatus: LiveConnectionStatus;
};
export function useLiveQuery(
  firstArg:
    | UseLiveQueryOptions<any, any, any, any>
    | FunctionReference<"query", "public", any, any>,
  secondArg?: unknown,
  thirdArg?: UseTypedLiveQueryOptions<any, any>,
): UseQueryResult<any, any> & { liveStatus: LiveConnectionStatus } {
  const isFnMode = isFunctionReference(firstArg);
  const fnOptions = isFnMode ? thirdArg : undefined;
  const legacyOptions = !isFnMode ? (firstArg as UseLiveQueryOptions<any, any, any, any>) : undefined;

  const hub = isFnMode ? fnOptions?.hub : legacyOptions?.hub;
  const shardKey = isFnMode ? fnOptions?.shardKey : legacyOptions?.shardKey;
  const explicitClient = isFnMode ? fnOptions?.client : legacyOptions?.client;

  const client = useLiveClient({ hub, shardKey, client: explicitClient });
  const queryClient = useQueryClient();
  const scope = useCacheScope(client);
  const fnPath = isFnMode ? getFunctionPath(firstArg) : "";
  const isSkipped = isFnMode && secondArg === "skip";
  const fnArgs = isFnMode && !isSkipped ? (secondArg ?? {}) : undefined;
  const serializedArgs = isFnMode ? (isSkipped ? "__skip__" : stableSerialize(fnArgs)) : "";

  const persistence = fnOptions?.persist;
  const fnQueryKey = useMemo<QueryKey>(
    () => ["andromedus:fn", scope, fnPath, serializedArgs, ...(persistence ? [persistence.scope] : [])],
    [scope, fnPath, serializedArgs, persistence?.scope],
  );

  const subscription = useMemo(() => isFnMode ? globalThis.crypto?.randomUUID?.() : undefined, [isFnMode, fnQueryKey]);
  const legacyHash = isFnMode ? "" : hashKey(legacyOptions!.queryKey);
  const effectiveQueryKey: QueryKey = useMemo(() => isFnMode ? fnQueryKey : legacyOptions!.queryKey, [fnQueryKey, isFnMode, legacyHash]);
  const enabled = isFnMode
    ? !isSkipped && fnOptions?.enabled !== false
    : legacyOptions!.enabled !== false;

  const isFnModeRef = useRef(isFnMode);
  isFnModeRef.current = isFnMode;
  const onEventRef = useRef(legacyOptions?.onEvent);
  onEventRef.current = legacyOptions?.onEvent;
  const queryKeyRef = useRef(effectiveQueryKey);
  queryKeyRef.current = effectiveQueryKey;
  const queryClientRef = useRef(queryClient);
  queryClientRef.current = queryClient;

  const cache = useMemo(() => enabled ? queryPersistence(client, persistence, fnPath, serializedArgs) : undefined,
    [enabled, client, persistence?.scope, persistence?.storage, persistence?.maxAgeMs, fnPath, serializedArgs, scope]);
  useEffect(() => {
    if (!cache || queryClient.getQueryData(fnQueryKey) !== undefined) return;
    let current = true;
    void cache.load().then(value => {
      const state = queryClient.getQueryState(fnQueryKey);
      if (current && scope === client.getCacheScope() && value !== undefined &&
          state && state.data === undefined && !state.error) {
        queryClient.setQueryData(fnQueryKey, value, { updatedAt: 1 });
      }
    });
    return () => { current = false; };
  }, [cache, queryClient, fnQueryKey, scope, client]);

  const [fallback, setFallback] = useState<QueryKey>();
  const watching = isFnMode && enabled && (fnOptions?.watch ?? client.transport === "ws") && fallback !== fnQueryKey;
  useEffect(() => {
    if (!watching || !isFunctionReference(firstArg)) return;
    // Older servers may not implement query_subscribe. Retain the normal
    // request + topics path on an error or if no snapshot arrives.
    const timer = setTimeout(() => setFallback(fnQueryKey), 10_000);
    const close = client.watchQuery(firstArg, fnArgs as any, value => {
      clearTimeout(timer);
      if (client.getCacheScope() !== scope) return;
      queryClient.setQueryData(fnQueryKey, value);
      void cache?.save(value);
    }, error => {
      clearTimeout(timer);
      if (client.getCacheScope() !== scope) return;
      if (error.status === 401 || error.status === 403) void cache?.clear();
      setFallback(fnQueryKey);
    });
    return () => { clearTimeout(timer); close(); };
  }, [watching, client, scope, fnQueryKey, queryClient, cache]);

  let resolvedQueryOptions: UseQueryOptions<any, any, any, QueryKey>;
  if (isFnMode) {
    const {
      hub: _hub,
      shardKey: _shardKey,
      client: _client,
      topics: _topics,
      persist: _persist,
      watch: _watch,
      enabled: _enabled,
      ...restFnQueryOptions
    } = fnOptions ?? {};

    resolvedQueryOptions = {
      ...restFnQueryOptions,
      queryKey: fnQueryKey,
      enabled: enabled && !watching,
      queryFn: async ({ signal }) => {
        if (client.getCacheScope() !== scope) throw new AndromedusError("unauthorized", "Session changed.");
        const res = await client.queryWithMeta(firstArg, fnArgs as any, { signal, subscription }).catch(error => {
          if (error?.status === 401 || error?.status === 403) cache?.clear();
          throw error;
        });
        if (!signal.aborted && client.getCacheScope() === scope) {
          const q = queryClient.getQueryCache().get(hashKey(fnQueryKey));
          if (q) liveMeta.set(q, { reactivity: res.reactivity, tables: res.tables, tableSeq: res.tableSeq });
          cache?.save(res.value);
        }
        return res.value;
      },
    };
  } else {
    const {
      topic: _topic,
      hub: _hub,
      shardKey: _shardKey,
      client: _client,
      onEvent: _onEvent,
      ...restLegacyQueryOptions
    } = legacyOptions!;
    resolvedQueryOptions = restLegacyQueryOptions;
  }

  const query = useQuery<any, any, any, QueryKey>(resolvedQueryOptions);
  const readLiveStatus = useLazyLiveStatus(client);

  const meta = useQueryMeta(queryClient, fnQueryKey, isFnMode);
  const reactivitySpec = meta?.reactivity;
  const reactivitySpecRef = useRef(reactivitySpec);
  reactivitySpecRef.current = reactivitySpec;
  const trackedTables = meta?.tables ?? [];
  const legacyTopic = legacyOptions?.topic;
  const extraTopicsKey = fnOptions?.topics ? fnOptions.topics.join("\0") : "";
  const tableTopicPrefix = meta?.tableSeq ? "__fn:dirty:" : "__fn:table:";
  const trackedTablesKey = trackedTables.join("\0");
  const reactivityTopic = reactivitySpec?.subscriptionTopic ?? "";

  const topicKey = useMemo<string>(() => {
    if (isFnMode) {
      if (watching) return extraTopicsKey;
      const topics = new Set<string>(["__fn:reload"]);
      if (reactivityTopic) {
        topics.add(reactivityTopic);
      } else if (trackedTablesKey) {
        for (const table of trackedTablesKey.split("\0")) {
          if (table) topics.add(tableTopicPrefix + table);
        }
      }
      if (extraTopicsKey) {
        for (const t of extraTopicsKey.split("\0")) {
          if (t) topics.add(t);
        }
      }
      return [...topics].sort().join("\0");
    }
    if (!legacyTopic) return "";
    return typeof legacyTopic === "string" ? legacyTopic : legacyTopic.join("\0");
  }, [isFnMode, watching, reactivityTopic, tableTopicPrefix, trackedTablesKey, extraTopicsKey, legacyTopic]);

  const activeSubsRef = useRef<{
    client: DurangoLiveClient | null;
    key?: QueryKey;
    scope?: number;
    subs: Map<string, () => void>;
  }>({ client: null, subs: new Map() });

  useEffect(() => {
    const state = activeSubsRef.current;

    const clearAll = () => {
      for (const unsub of state.subs.values()) {
        unsub();
      }
      state.subs.clear();
    };

    if (!enabled || !topicKey) {
      clearAll();
      state.client = client;
      state.scope = scope;
      return;
    }

    const subscribedKey = queryKeyRef.current;
    const staleSubs: Array<() => void> = [];
    if (state.client !== client || state.key !== subscribedKey || state.scope !== scope) {
      for (const unsub of state.subs.values()) {
        staleSubs.push(unsub);
      }
      state.subs.clear();
      state.key = subscribedKey;
      state.scope = scope;
      state.client = client;
    }

    const desiredTopics = new Set(topicKey.split("\0").filter(Boolean));

    // Subscribe to newly added topics first so subscriber count never drops to zero mid-update.
    for (const t of desiredTopics) {
      if (state.subs.has(t)) continue;
      const unsub = client.subscribe(t, {
        since: startSeq(meta, t),
        onEvent: (msg) => {
          if (client.getCacheScope() !== scope || subscribedKey !== queryKeyRef.current) return;
          if (isFnModeRef.current) {
            if (refreshHosted(queryClientRef.current, scope, msg)) return;
            if (!claimQueryEvent(queryClientRef.current, msg, scope, queryKeyRef.current)) return;
            const spec = reactivitySpecRef.current;
            const diffPayload = msg.payload;
            if (
              msg.kind === "delta" &&
              msg.event === ROW_DIFF_EVENT &&
              spec &&
              isRowDiffPayload(diffPayload)
            ) {
              let handled = false;
              queryClientRef.current.setQueryData(queryKeyRef.current, (prev: unknown) => {
                const patched = applyRowDiffToCache(prev, diffPayload, spec);
                if (patched.handled) {
                  handled = true;
                  return patched.next;
                }
                return prev;
              });
              if (handled) {
                notifyRowDiffObservers(queryClientRef.current, queryKeyRef.current, {
                  payload: diffPayload,
                  spec,
                  isPaginated: false,
                });
                return;
              }
            }
          } else if ((msg.kind === "delta" || msg.kind === "ephemeral") && onEventRef.current) {
            let handled = false;
            queryClientRef.current.setQueryData(queryKeyRef.current, (prev: unknown) => {
              const next = onEventRef.current?.(prev, msg);
              if (next !== undefined) {
                handled = true;
                return next;
              }
              return prev;
            });
            if (handled) return;
          }
          void queryClientRef.current.invalidateQueries({ queryKey: queryKeyRef.current });
        },
        onResync: () => {
          if (client.getCacheScope() !== scope || subscribedKey !== queryKeyRef.current) return;
          void queryClientRef.current.invalidateQueries({ queryKey: queryKeyRef.current });
        },
      });
      state.subs.set(t, unsub);
    }

    for (const unsub of staleSubs) {
      unsub();
    }

    for (const [t, unsub] of state.subs.entries()) {
      if (!desiredTopics.has(t)) {
        unsub();
        state.subs.delete(t);
      }
    }
  }, [client, enabled, topicKey, effectiveQueryKey, scope]);

  useEffect(() => {
    return () => {
      for (const unsub of activeSubsRef.current.subs.values()) {
        unsub();
      }
      activeSubsRef.current.subs.clear();
    };
  }, []);

  return Object.defineProperty({ ...query }, "liveStatus", {
    enumerable: true,
    configurable: true,
    get: readLiveStatus,
  }) as UseQueryResult<any, any> & { liveStatus: LiveConnectionStatus };
}

function buildFnQueryKey(
  scope: number,
  fnRef: FunctionReference<"query", "public", any, any>,
  args?: unknown,
): QueryKey {
  return ["andromedus:fn", scope, getFunctionPath(fnRef), stableSerialize(args ?? {})];
}

function buildPaginatedQueryKey(
  scope: number,
  fnRef: FunctionReference<"query", "public", any, any>,
  args?: Record<string, unknown>,
): QueryKey {
  return ["andromedus:paginated", scope, getFunctionPath(fnRef), stableSerialize(args ?? {})];
}

interface ObservedRowDiff {
  payload: RowDiffPayload;
  spec: QueryReactivitySpec | null;
  isPaginated: boolean;
}

type RowDiffObserver = (diff: ObservedRowDiff) => void;

const rowDiffObserversByClient = new WeakMap<
  ReturnType<typeof useQueryClient>,
  Map<string, Set<RowDiffObserver>>
>();

function subscribeRowDiffObserver(
  qc: ReturnType<typeof useQueryClient>,
  keyHash: string,
  observer: RowDiffObserver,
): () => void {
  let byKey = rowDiffObserversByClient.get(qc);
  if (!byKey) {
    byKey = new Map();
    rowDiffObserversByClient.set(qc, byKey);
  }
  let set = byKey.get(keyHash);
  if (!set) {
    set = new Set();
    byKey.set(keyHash, set);
  }
  set.add(observer);
  return () => {
    set?.delete(observer);
    if (set && set.size === 0) {
      byKey?.delete(keyHash);
    }
  };
}

function notifyRowDiffObservers(
  qc: ReturnType<typeof useQueryClient>,
  queryKey: QueryKey,
  diff: ObservedRowDiff,
): void {
  const byKey = rowDiffObserversByClient.get(qc);
  if (!byKey || byKey.size === 0) return;
  const set = byKey.get(hashKey(queryKey));
  if (!set) return;
  for (const fn of set) {
    fn(diff);
  }
}

export interface OptimisticLocalStore {
  getQuery<Ref extends FunctionReference<"query", "public", any, any>>(
    fnRef: Ref,
    args?: FunctionArgs<Ref>,
  ): FunctionReturnType<Ref> | undefined;
  setQuery<Ref extends FunctionReference<"query", "public", any, any>>(
    fnRef: Ref,
    args: FunctionArgs<Ref> | undefined,
    value: FunctionReturnType<Ref> | undefined,
  ): void;
  getAllQueries<Ref extends FunctionReference<"query", "public", any, any>>(
    fnRef: Ref,
  ): Array<{
    argsKey: string;
    queryKey: QueryKey;
    value: FunctionReturnType<Ref> | undefined;
  }>;
  updatePaginatedQuery<
    Ref extends FunctionReference<"query", "public", any, PaginateResult<any>>,
  >(
    fnRef: Ref,
    args: Omit<FunctionArgs<Ref>, "paginationOpts" | "cursor" | "limit"> | undefined,
    updater: (
      pages: PaginatedPage<
        FunctionReturnType<Ref> extends PaginateResult<infer TItem> ? TItem : Record<string, unknown>
      >[],
    ) => PaginatedPage<
      FunctionReturnType<Ref> extends PaginateResult<infer TItem> ? TItem : Record<string, unknown>
    >[],
  ): void;
}

export type OptimisticUpdateFn<Args = any> = (
  localStore: OptimisticLocalStore,
  args: Args,
) => void;

export type PaginatedQueryStatus =
  | "LoadingFirstPage"
  | "CanLoadMore"
  | "LoadingMore"
  | "Exhausted";

export interface UseLivePaginatedQueryOptions extends LiveHookOptions {
  /** Number of items to fetch for the first page. */
  initialNumItems: number;
  /** Disable fetching and WebSocket subscriptions when `false` (default `true`). */
  enabled?: boolean;
  /** Additional custom topics to subscribe to alongside auto-tracked tables and `__fn:reload`. */
  topics?: readonly string[];
}

export interface UseLivePaginatedQueryResult<TItem = Record<string, unknown>> {
  results: TItem[];
  pages: PaginatedPage<TItem>[];
  status: PaginatedQueryStatus;
  isLoading: boolean;
  loadMore: (numItems: number) => Promise<void>;
  error: AndromedusError | null;
  liveStatus: LiveConnectionStatus;
}

function normalizePaginatedPage<TItem>(value: PaginateResult<TItem>): PaginatedPage<TItem> {
  return {
    items: Array.isArray(value?.items) ? [...value.items] : [],
    nextCursor: typeof value?.nextCursor === "string" ? value.nextCursor : null,
    isDone: Boolean(value?.isDone),
  };
}

/**
 * Reactive cursor-paginated live query backed by TanStack Query + Andromedus row-level reactivity.
 *
 * - Loads page 1 with `{ ...baseArgs, cursor: null, limit: initialNumItems }` and appends subsequent
 *   pages via `loadMore(numItems)` without losing scroll position.
 * - Patches incoming `row.diff` deltas directly across loaded pages in-place via
 *   `applyRowDiffToPaginatedPages` (zero extra refetches, zero duplicates, zero scroll jumps).
 * - On `invalidate`, `functions.reloaded`, or `onResync`, sequentially refreshes the currently
 *   loaded page window in-place.
 */
export function useLivePaginatedQuery<
  Ref extends FunctionReference<"query", "public", any, PaginateResult<any>>,
>(
  fnRef: Ref,
  args: Omit<FunctionArgs<Ref>, "paginationOpts" | "cursor" | "limit"> | "skip",
  options: UseLivePaginatedQueryOptions,
): UseLivePaginatedQueryResult<
  FunctionReturnType<Ref> extends PaginateResult<infer TItem> ? TItem : Record<string, unknown>
> {
  type TItem =
    FunctionReturnType<Ref> extends PaginateResult<infer U> ? U : Record<string, unknown>;

  const client = useLiveClient({
    hub: options.hub,
    shardKey: options.shardKey,
    client: options.client,
  });
  const queryClient = useQueryClient();
  const readLiveStatus = useLazyLiveStatus(client);

  const fnPath = getFunctionPath(fnRef);
  const isSkipped = args === "skip";
  const baseArgs = (isSkipped ? undefined : (args ?? {})) as Record<string, unknown> | undefined;
  const serializedBaseArgs = isSkipped ? "__skip__" : stableSerialize(baseArgs);
  const enabled = !isSkipped && options.enabled !== false;
  const initialNumItems = options.initialNumItems;

  const scope = useCacheScope(client);
  const [isLoadingMore, setIsLoadingMore] = useState(false);
  const [loadMoreError, setLoadMoreError] = useState<AndromedusError | null>(null);

  const loadingMoreRef = useRef(false);
  const pageLimitsRef = useRef<number[]>([initialNumItems]);

  const identityKey = `${scope}\0${fnPath}\0${serializedBaseArgs}\0${initialNumItems}`;
  const latestIdentityRef = useRef(identityKey);
  latestIdentityRef.current = identityKey;

  const prevIdentityRef = useRef({ fnPath, identityKey });
  useEffect(() => {
    const prev = prevIdentityRef.current;
    if (prev.identityKey !== identityKey) {
      prevIdentityRef.current = { fnPath, identityKey };
      pageLimitsRef.current = [initialNumItems];
      loadingMoreRef.current = false;
      setIsLoadingMore(false);
      setLoadMoreError(null);
    }
  }, [fnPath, identityKey, initialNumItems]);

  const queryKey = useMemo<QueryKey>(
    () => ["andromedus:paginated", scope, fnPath, serializedBaseArgs],
    [scope, fnPath, serializedBaseArgs],
  );

  const fnRefRef = useRef(fnRef);
  fnRefRef.current = fnRef;
  const baseArgsRef = useRef(baseArgs);
  baseArgsRef.current = baseArgs;
  const queryKeyRef = useRef(queryKey);
  queryKeyRef.current = queryKey;
  const queryClientRef = useRef(queryClient);
  queryClientRef.current = queryClient;
  const initialNumItemsRef = useRef(initialNumItems);
  initialNumItemsRef.current = initialNumItems;

  const mountedRef = useRef(true);
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  const query = useQuery<PaginatedPage<TItem>[], AndromedusError, PaginatedPage<TItem>[], QueryKey>({
    queryKey,
    enabled,
    queryFn: async ({ signal }) => {
      const expectedIdentity = identityKey;
      if (client.getCacheScope() !== scope) throw new AndromedusError("unauthorized", "Session changed.");
      let firstMeta: LiveQueryMeta | undefined;
      const limits =
        pageLimitsRef.current.length > 0
          ? [...pageLimitsRef.current]
          : [initialNumItemsRef.current];
      const refreshedPages: PaginatedPage<TItem>[] = [];
      let cursor: string | null = null;

      for (let i = 0; i < limits.length; i++) {
        const limit = limits[i]!;
        if (signal.aborted || client.getCacheScope() !== scope) throw new AndromedusError("unavailable", "Query cancelled.");
        const res: LiveQueryMeta & { value: PaginateResult<TItem> } = await client.queryWithMeta(
          fnRef,
          { ...(baseArgs ?? {}), cursor, limit } as any,
          { signal },
        );
        if (i === 0) {
          firstMeta = { reactivity: res.reactivity, tables: res.tables, tableSeq: res.tableSeq };
        }
        const page: PaginatedPage<TItem> = normalizePaginatedPage(res.value);
        refreshedPages.push(page);
        if (page.isDone || !page.nextCursor) {
          break;
        }
        cursor = page.nextCursor;
      }

      if (!signal.aborted && firstMeta && client.getCacheScope() === scope && latestIdentityRef.current === expectedIdentity) {
        const q = queryClient.getQueryCache().get(hashKey(queryKey));
        if (q) liveMeta.set(q, firstMeta);
        pageLimitsRef.current = limits.slice(0, Math.max(1, refreshedPages.length));
        if (mountedRef.current) {
          setLoadMoreError(null);
        }
      }
      return refreshedPages;
    },
  });

  const meta = useQueryMeta(queryClient, queryKey);
  const reactivitySpec = meta?.reactivity;
  const reactivitySpecRef = useRef(reactivitySpec);
  reactivitySpecRef.current = reactivitySpec;
  const trackedTables = meta?.tables ?? [];
  const extraTopicsKey = options.topics ? options.topics.join("\0") : "";
  const tableTopicPrefix = meta?.tableSeq ? "__fn:dirty:" : "__fn:table:";
  const trackedTablesKey = trackedTables.join("\0");
  const reactivityTopic = reactivitySpec?.subscriptionTopic ?? "";

  const topicKey = useMemo<string>(() => {
    const topics = new Set<string>(["__fn:reload"]);
    if (reactivityTopic) {
      topics.add(reactivityTopic);
    } else if (trackedTablesKey) {
      for (const table of trackedTablesKey.split("\0")) {
        if (table) topics.add(tableTopicPrefix + table);
      }
    }
    if (extraTopicsKey) {
      for (const t of extraTopicsKey.split("\0")) {
        if (t) topics.add(t);
      }
    }
    return [...topics].sort().join("\0");
  }, [reactivityTopic, tableTopicPrefix, trackedTablesKey, extraTopicsKey]);

  const activeSubsRef = useRef<{
    client: DurangoLiveClient | null;
    key?: QueryKey;
    scope?: number;
    subs: Map<string, () => void>;
  }>({ client: null, subs: new Map() });

  useEffect(() => {
    const state = activeSubsRef.current;

    const clearAll = () => {
      for (const unsub of state.subs.values()) {
        unsub();
      }
      state.subs.clear();
    };

    if (!enabled || !topicKey) {
      clearAll();
      state.client = client;
      state.scope = scope;
      return;
    }

    const subscribedKey = queryKeyRef.current;
    const staleSubs: Array<() => void> = [];
    if (state.client !== client || state.key !== subscribedKey || state.scope !== scope) {
      for (const unsub of state.subs.values()) {
        staleSubs.push(unsub);
      }
      state.subs.clear();
      state.key = subscribedKey;
      state.scope = scope;
      state.client = client;
    }

    const desiredTopics = new Set(topicKey.split("\0").filter(Boolean));

    for (const t of desiredTopics) {
      if (state.subs.has(t)) continue;
      const unsub = client.subscribe(t, {
        since: startSeq(meta, t),
        onEvent: (msg) => {
          if (client.getCacheScope() !== scope || subscribedKey !== queryKeyRef.current) return;
          if (refreshHosted(queryClientRef.current, scope, msg)) return;
          if (!claimQueryEvent(queryClientRef.current, msg, scope, queryKeyRef.current)) return;
          const spec = reactivitySpecRef.current;
          const diffPayload = msg.payload;
          if (
            msg.kind === "delta" &&
            msg.event === ROW_DIFF_EVENT &&
            isRowDiffPayload(diffPayload) &&
            (!spec?.table || !diffPayload.table || spec.table === diffPayload.table)
          ) {
            let handled = false;
            queryClientRef.current.setQueryData<PaginatedPage<TItem>[]>(
              queryKeyRef.current,
              (prev) => {
                if (!prev || prev.length === 0) return prev;
                const patched = applyRowDiffToPaginatedPages(
                  prev as unknown as PaginatedPage<Record<string, unknown>>[],
                  diffPayload,
                  spec ?? {},
                );
                if (patched.handled) {
                  handled = true;
                  return patched.pages as unknown as PaginatedPage<TItem>[];
                }
                return prev;
              },
            );
            if (handled) {
              notifyRowDiffObservers(queryClientRef.current, queryKeyRef.current, {
                payload: diffPayload,
                spec: spec ?? null,
                isPaginated: true,
              });
              return;
            }
          }
          void queryClientRef.current.invalidateQueries({ queryKey: queryKeyRef.current });
        },
        onResync: () => {
          if (client.getCacheScope() !== scope || subscribedKey !== queryKeyRef.current) return;
          void queryClientRef.current.invalidateQueries({ queryKey: queryKeyRef.current });
        },
      });
      state.subs.set(t, unsub);
    }

    for (const unsub of staleSubs) {
      unsub();
    }

    for (const [t, unsub] of state.subs.entries()) {
      if (!desiredTopics.has(t)) {
        unsub();
        state.subs.delete(t);
      }
    }
  }, [client, enabled, topicKey, queryKey, scope]);

  useEffect(() => {
    return () => {
      for (const unsub of activeSubsRef.current.subs.values()) {
        unsub();
      }
      activeSubsRef.current.subs.clear();
    };
  }, []);

  const loadMore = useCallback(
    async (numItems: number): Promise<void> => {
      if (!enabled || loadingMoreRef.current) return;
      const currentPages = queryClientRef.current.getQueryData<PaginatedPage<TItem>[]>(
        queryKeyRef.current,
      );
      if (!currentPages || currentPages.length === 0) return;
      const lastPage = currentPages[currentPages.length - 1]!;
      if (lastPage.isDone || !lastPage.nextCursor) return;

      const expectedIdentity = identityKey;
      if (latestIdentityRef.current !== expectedIdentity || client.getCacheScope() !== scope) return;
      loadingMoreRef.current = true;
      if (mountedRef.current) {
        setIsLoadingMore(true);
        setLoadMoreError(null);
      }

      try {
        const res = await client.queryWithMeta(fnRefRef.current, {
          ...(baseArgsRef.current ?? {}),
          cursor: lastPage.nextCursor,
          limit: numItems,
        } as any);

        if (latestIdentityRef.current !== expectedIdentity || client.getCacheScope() !== scope) return;
        if (queryClientRef.current.getQueryData(queryKeyRef.current) !== currentPages) {
          // A refetch or delta changed a page while fetching its successor.
          // Rebuild the requested window from the new first page.
          pageLimitsRef.current = [...pageLimitsRef.current, numItems];
          await queryClientRef.current.invalidateQueries({ queryKey: queryKeyRef.current, exact: true });
          return;
        }

        const nextPage = normalizePaginatedPage(res.value as PaginateResult<TItem>);
        pageLimitsRef.current = [...pageLimitsRef.current, numItems];
        queryClientRef.current.setQueryData<PaginatedPage<TItem>[]>(
          queryKeyRef.current,
          (prev) => [...(prev ?? currentPages), nextPage],
        );
      } catch (err) {
        if (latestIdentityRef.current !== expectedIdentity) return;
        const liveErr =
          err instanceof AndromedusError
            ? err
            : new AndromedusError(
                "internal",
                err instanceof Error ? err.message : String(err),
                { cause: err },
              );
        if (mountedRef.current) {
          setLoadMoreError(liveErr);
        }
        throw liveErr;
      } finally {
        if (latestIdentityRef.current === expectedIdentity) {
          loadingMoreRef.current = false;
          if (mountedRef.current) {
            setIsLoadingMore(false);
          }
        }
      }
    },
    [client, enabled, scope, identityKey],
  );

  const pages = query.data ?? [];
  const results = useMemo(
    () =>
      flattenPaginatedPages(
        pages as unknown as readonly PaginatedPage<{ _id?: string }>[],
      ) as unknown as TItem[],
    [pages],
  );

  let status: PaginatedQueryStatus;
  if (!enabled) {
    status = "Exhausted";
  } else if (pages.length === 0) {
    status = query.isPending || query.isFetching ? "LoadingFirstPage" : "Exhausted";
  } else if (isLoadingMore) {
    status = "LoadingMore";
  } else {
    const lastPage = pages[pages.length - 1]!;
    status = lastPage.isDone || !lastPage.nextCursor ? "Exhausted" : "CanLoadMore";
  }

  const isLoading = status === "LoadingFirstPage" || status === "LoadingMore";
  const error = query.error ?? loadMoreError;

  return Object.defineProperty(
    {
      results,
      pages,
      status,
      isLoading,
      loadMore,
      error,
    },
    "liveStatus",
    {
      enumerable: true,
      configurable: true,
      get: readLiveStatus,
    },
  ) as UseLivePaginatedQueryResult<TItem>;
}

export interface UseLiveMutationOptions<Args = any, Return = any> extends LiveHookOptions {
  /** Opt into a transient FIFO, or provide a journal for authenticated hosted mutations. */
  offline?: "queue" | MutationPersistence;
  optimisticUpdate?: OptimisticUpdateFn<Args>;
  onSuccess?: (data: Return, args: Args) => void | Promise<void>;
  onError?: (error: AndromedusError, args: Args) => void | Promise<void>;
  onSettled?: (
    data: Return | undefined,
    error: AndromedusError | null,
    args: Args,
  ) => void | Promise<void>;
}

export type LiveMutationHandle<Args, Return> = ((
  ...args: OptionalArgsTuple<Args>
) => Promise<Return>) & {
  mutate: (...args: OptionalArgsTuple<Args>) => void;
  mutateAsync: (...args: OptionalArgsTuple<Args>) => Promise<Return>;
  withOptimisticUpdate: (updater: OptimisticUpdateFn<Args>) => LiveMutationHandle<Args, Return>;
  isPending: boolean;
  error: AndromedusError | null;
  data: Return | undefined;
  reset: () => void;
};

export type UseLiveActionOptions<Args = any, Return = any> = UseLiveMutationOptions<Args, Return>;
export type LiveActionHandle<Args, Return> = LiveMutationHandle<Args, Return>;

interface OptimisticSnapshotEntry {
  queryKey: QueryKey;
  previousValue: unknown;
  optimisticValue?: unknown;
}

function useLiveCallable<Args, Return>(
  kind: "mutation" | "action",
  fnRef: FunctionReference<"mutation" | "action", "public", Args, Return>,
  options?: UseLiveMutationOptions<Args, Return>,
): LiveMutationHandle<Args, Return> {
  const client = useLiveClient(options);
  const scope = useCacheScope(client);
  const activeScope = useRef(scope);
  activeScope.current = scope;
  const queryClient = useContext(QueryClientContext);
  const [isPending, setIsPending] = useState(false);
  const [error, setError] = useState<AndromedusError | null>(null);
  const [data, setData] = useState<Return | undefined>(undefined);

  const mountedRef = useRef(true);
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  const inflightRef = useRef(0);
  useEffect(() => {
    inflightRef.current = 0;
    setData(undefined);
    setError(null);
    setIsPending(false);
  }, [scope]);
  const fnRefRef = useRef(fnRef);
  fnRefRef.current = fnRef;
  const optionsRef = useRef(options);
  optionsRef.current = options;
  const queryClientRef = useRef(queryClient);
  queryClientRef.current = queryClient;

  const journal = kind === "mutation" && typeof options?.offline === "object" ? options.offline : undefined;
  const journalPath = journal ? getFunctionPath(fnRef) : "";
  useEffect(() => {
    if (!journalPath) return;
    const recover = () => {
      const config = optionsRef.current?.offline;
      if (typeof config !== "object" || client.getCacheScope() !== scope) return;
      recoverMutations(client, scope,
        fnRefRef.current as FunctionReference<"mutation", "public", Args, Return>,
        { ...config, onReplayError(err, key) {
          const current = optionsRef.current?.offline;
          if (mountedRef.current && typeof current === "object" && current.scope === config.scope &&
              current.userId === config.userId && activeScope.current === scope) {
            setError(err);
            current.onReplayError(err, key);
          }
        } },
      );
    };
    recover();
    return onlineManager.subscribe(online => { if (online) recover(); });
  }, [journalPath, journal?.storage, journal?.userId, journal?.scope, journal?.maxAgeMs, client, scope]);

  const executeWithOptimistic = useCallback(
    async (
      optimisticOverride: OptimisticUpdateFn<Args> | undefined,
      ...args: OptionalArgsTuple<Args>
    ): Promise<Return> => {
      if (client.getCacheScope() !== scope) throw new AndromedusError("unauthorized", "Session changed.");
      const argValue = args[0] as Args;
      const optimisticFn = optimisticOverride ?? optionsRef.current?.optimisticUpdate;

      const snapshots = new Map<string, OptimisticSnapshotEntry>();
      const serverUpdatedKeys = new Set<string>();
      const serverDiffsByKey = new Map<string, ObservedRowDiff[]>();
      const diffUnsubs: Array<() => void> = [];
      let unsubscribeCache: (() => void) | null = null;
      const qc = queryClientRef.current;

      const watchKeyDiffs = (keyHash: string) => {
        if (!qc || serverDiffsByKey.has(keyHash)) return;
        serverDiffsByKey.set(keyHash, []);
        diffUnsubs.push(
          subscribeRowDiffObserver(qc, keyHash, (diff) => {
            serverDiffsByKey.get(keyHash)?.push(diff);
          }),
        );
      };

      const cleanupListeners = () => {
        if (unsubscribeCache) {
          unsubscribeCache();
          unsubscribeCache = null;
        }
        while (diffUnsubs.length > 0) {
          diffUnsubs.pop()?.();
        }
      };

      const rollbackSnapshots = () => {
        if (!qc) return;
        for (const [keyHash, entry] of snapshots) {
          // A new server response is authoritative. Concurrent deltas and other
          // optimistic writes need a fresh read instead of a stale rollback.
          if (serverUpdatedKeys.has(keyHash)) continue;
          if (entry.previousValue === undefined || (serverDiffsByKey.get(keyHash)?.length ?? 0) > 0 ||
              qc.getQueryData(entry.queryKey) !== entry.optimisticValue) {
            void qc.resetQueries({ queryKey: entry.queryKey, exact: true });
          } else {
            qc.setQueryData(entry.queryKey, () => entry.previousValue);
          }
        }
      };

      if (optimisticFn) {
        if (!qc) {
          throw new AndromedusError(
            "invalid",
            "Optimistic updates require useLiveMutation to be rendered inside a <QueryClientProvider>.",
          );
        }

        let applyingOptimistic = false;
        unsubscribeCache = qc.getQueryCache().subscribe((event) => {
          if (applyingOptimistic) return;
          if (
            event.type === "updated" &&
            event.action.type === "success" &&
            !event.action.manual &&
            snapshots.has(event.query.queryHash)
          ) {
            serverUpdatedKeys.add(event.query.queryHash);
          }
        });

        const localStore: OptimisticLocalStore = {
          getQuery(qRef, qArgs) {
            const key = buildFnQueryKey(scope, qRef, qArgs);
            return qc.getQueryData(key);
          },
          setQuery(qRef, qArgs, value) {
            const key = buildFnQueryKey(scope, qRef, qArgs);
            const keyHash = hashKey(key);
            if (!snapshots.has(keyHash)) {
              snapshots.set(keyHash, {
                queryKey: key,
                previousValue: qc.getQueryData(key),
              });
              watchKeyDiffs(keyHash);
            }
            applyingOptimistic = true;
            try {
              snapshots.get(keyHash)!.optimisticValue = qc.setQueryData(key, () => value);
            } finally {
              applyingOptimistic = false;
            }
          },
          getAllQueries(qRef) {
            const targetPath = getFunctionPath(qRef);
            const matches = qc.getQueriesData<any>({
              queryKey: ["andromedus:fn", scope, targetPath],
            });
            return matches.map(([key, value]) => ({
              argsKey: typeof key[3] === "string" ? key[3] : "",
              queryKey: key,
              value,
            }));
          },
          updatePaginatedQuery(qRef, qArgs, updater) {
            const key = buildPaginatedQueryKey(scope, qRef, qArgs);
            const keyHash = hashKey(key);
            const current = qc.getQueryData<PaginatedPage<any>[]>(key);
            if (!snapshots.has(keyHash)) {
              snapshots.set(keyHash, {
                queryKey: key,
                previousValue: current
                  ? current.map((p) => ({ ...p, items: [...p.items] }))
                  : undefined,
              });
              watchKeyDiffs(keyHash);
            }
            const clonedPages = current
              ? current.map((p) => ({ ...p, items: [...p.items] }))
              : [];
            const nextPages = updater(clonedPages);
            applyingOptimistic = true;
            try {
              snapshots.get(keyHash)!.optimisticValue = qc.setQueryData(key, () => nextPages);
            } finally {
              applyingOptimistic = false;
            }
          },
        };

        try {
          optimisticFn(localStore, argValue);
        } catch (err) {
          cleanupListeners();
          rollbackSnapshots();
          throw err;
        }
      }

      inflightRef.current += 1;
      if (mountedRef.current) {
        setIsPending(true);
        setError(null);
      }

      let committed = false;
      try {
        const offline = optionsRef.current?.offline;
        const result =
          kind === "mutation" && offline
            ? await enqueueMutation(client, scope,
                fnRefRef.current as FunctionReference<"mutation", "public", Args, Return>, argValue,
                offline === "queue" ? undefined : offline)
            : kind === "mutation"
            ? await client.mutation(
                fnRefRef.current as FunctionReference<"mutation", "public", Args, Return>,
                ...(args as any),
              )
            : await client.action(
                fnRefRef.current as FunctionReference<"action", "public", Args, Return>,
                ...(args as any),
              );

        committed = true;
        cleanupListeners();
        if (qc && snapshots.size > 0) {
          for (const [keyHash, entry] of snapshots.entries()) {
            const receivedDiffs = serverDiffsByKey.get(keyHash) ?? [];
            if (serverUpdatedKeys.has(keyHash)) {
              continue;
            }
            if (receivedDiffs.length > 0) {
              // Replay authoritative in-flight row.diff deltas cleanly onto the pre-optimistic
              // snapshot so temporary optimistic items vanish with zero redundant refetches!
              let current = entry.previousValue;
              let allHandled = true;
              for (const diff of receivedDiffs) {
                if (diff.isPaginated) {
                  if (!Array.isArray(current)) {
                    allHandled = false;
                    break;
                  }
                  const res = applyRowDiffToPaginatedPages(
                    current as PaginatedPage<Record<string, unknown>>[],
                    diff.payload,
                    diff.spec ?? {},
                  );
                  if (!res.handled) {
                    allHandled = false;
                    break;
                  }
                  current = res.pages;
                } else if (diff.spec) {
                  const res = applyRowDiffToCache(current, diff.payload, diff.spec);
                  if (!res.handled) {
                    allHandled = false;
                    break;
                  }
                  current = res.next;
                } else {
                  allHandled = false;
                  break;
                }
              }
              if (allHandled) {
                qc.setQueryData(entry.queryKey, () => current);
                continue;
              }
            }
            void qc.invalidateQueries({ queryKey: entry.queryKey });
          }
        }

        if (client.getCacheScope() !== scope || activeScope.current !== scope) return result;
        inflightRef.current = Math.max(0, inflightRef.current - 1);
        if (mountedRef.current) {
          setData(result);
          setIsPending(inflightRef.current > 0);
        }
        await optionsRef.current?.onSuccess?.(result, argValue);
        await optionsRef.current?.onSettled?.(result, null, argValue);
        return result;
      } catch (err) {
        cleanupListeners();
        if (committed) throw err;
        rollbackSnapshots();

        const liveErr =
          err instanceof AndromedusError
            ? err
            : new AndromedusError(
                "internal",
                err instanceof Error ? err.message : String(err),
                { cause: err },
              );
        if (client.getCacheScope() !== scope || activeScope.current !== scope) throw liveErr;
        inflightRef.current = Math.max(0, inflightRef.current - 1);
        if (mountedRef.current) {
          setError(liveErr);
          setIsPending(inflightRef.current > 0);
        }
        await optionsRef.current?.onError?.(liveErr, argValue);
        await optionsRef.current?.onSettled?.(undefined, liveErr, argValue);
        throw liveErr;
      }
    },
    [client, kind, scope],
  );

  const reset = useCallback(() => {
    setError(null);
    setData(undefined);
  }, []);

  const buildHandle = useCallback(
    (optimisticOverride?: OptimisticUpdateFn<Args>): LiveMutationHandle<Args, Return> => {
      const boundMutateAsync = (...args: OptionalArgsTuple<Args>) =>
        executeWithOptimistic(optimisticOverride, ...args);
      const boundMutate = (...args: OptionalArgsTuple<Args>): void => {
        void boundMutateAsync(...args).catch(() => {
          // Error is captured in hook state and forwarded to onError.
        });
      };
      const callable = ((...args: OptionalArgsTuple<Args>) =>
        boundMutateAsync(...args)) as LiveMutationHandle<Args, Return>;
      return Object.assign(callable, {
        mutate: boundMutate,
        mutateAsync: boundMutateAsync,
        withOptimisticUpdate: (updater: OptimisticUpdateFn<Args>) => buildHandle(updater),
        isPending,
        error,
        data,
        reset,
      });
    },
    [executeWithOptimistic, isPending, error, data, reset],
  );

  return useMemo(() => buildHandle(undefined), [buildHandle]);
}

/**
 * Typed live mutation hook supporting both Convex-style direct invocation (`await createTask(args)`)
 * and TanStack-style state/methods (`createTask.mutate(args)`, `createTask.isPending`, `createTask.error`).
 */
export function useLiveMutation<
  Ref extends FunctionReference<"mutation", "public", any, any>,
>(
  fnRef: Ref,
  options?: UseLiveMutationOptions<FunctionArgs<Ref>, FunctionReturnType<Ref>>,
): LiveMutationHandle<FunctionArgs<Ref>, FunctionReturnType<Ref>> {
  return useLiveCallable("mutation", fnRef, options);
}

/**
 * Typed live action hook supporting both direct invocation (`await summarize(args)`)
 * and state/methods (`summarize.mutate(args)`, `summarize.isPending`, `summarize.error`).
 */
export function useLiveAction<
  Ref extends FunctionReference<"action", "public", any, any>,
>(
  fnRef: Ref,
  options?: UseLiveActionOptions<FunctionArgs<Ref>, FunctionReturnType<Ref>>,
): LiveActionHandle<FunctionArgs<Ref>, FunctionReturnType<Ref>> {
  return useLiveCallable("action", fnRef, options);
}

export interface UseLiveDocOptions extends LiveHookOptions, LiveDocOptions {}

export interface UseLiveDocResult<T extends object> extends LiveDocSnapshot<T> {
  change: (edit: (draft: T) => void) => void;
  set: (value: T) => void;
  add: (path: string | readonly string[], amount: number) => void;
  /** For `saved()`, `pending` and `version`. Null until the component has mounted. */
  doc: LiveDoc<T> | null;
}

const NO_DOC: LiveDocSnapshot<any> = Object.freeze({ data: Object.freeze({}), status: "loading", error: null });

/**
 * A live document in a component: shared with everyone who has it open,
 * editable offline and saved as it changes. Pass null to open nothing.
 */
export function useLiveDoc<T extends object = DocObject>(
  id: string | null | undefined,
  options?: UseLiveDocOptions,
): UseLiveDocResult<T> {
  const client = useLiveClient(options);
  const scope = useCacheScope(client);
  const context = useContext(DurangoLiveContext);
  const switching = context?.switchingToken;
  const latest = useRef(options);
  latest.current = options;
  const [handle, setHandle] = useState<{ client: DurangoLiveClient; scope: number; doc: LiveDoc<T> } | null>(null);
  useEffect(() => {
    if (!id || switching) return;
    const { persist, flushMs } = latest.current ?? {};
    const opened = client.doc<T>(id, { persist, flushMs });
    setHandle({ client, scope, doc: opened });
    return () => {
      setHandle(null);
      opened.close();
    };
  }, [client, id, scope, switching]);
  const current = !switching && handle?.client === client && handle.scope === scope && handle.doc.id === id
    ? handle.doc : null;
  const subscribe = useCallback((listener: () => void) => current?.subscribe(listener) ?? (() => {}), [current]);
  const snapshot = useSyncExternalStore<LiveDocSnapshot<T>>(subscribe, () => current?.getSnapshot() ?? NO_DOC, () => NO_DOC);
  const actions = useMemo(() => {
    const open = () => {
      if (current) return current;
      throw new AndromedusError("unavailable", "The document is not open yet.");
    };
    return {
      change: (edit: (draft: T) => void) => open().change(edit),
      set: (value: T) => open().set(value),
      add: (path: string | readonly string[], amount: number) => open().add(path, amount),
    };
  }, [current]);
  return { ...snapshot, ...actions, doc: current };
}

/** Real-time presence for rooms, documents, or channels over the shared multiplexed WebSocket. SSR-safe. */
export function usePresence<T extends Record<string, unknown> = Record<string, unknown>>(
  topic: string | null | undefined,
  myState: T,
  opts?: LiveHookOptions & { enabled?: boolean },
): {
  peers: LivePresencePeer<T>[];
  count: number;
  status: LiveConnectionStatus;
  update: (next: T) => void;
} {
  const client = useLiveClient(opts);
  const status = useLiveStatus({ client });
  const enabled = opts?.enabled ?? true;
  const [peers, setPeers] = useState<LivePresencePeer<T>[]>([]);
  const handleRef = useRef<PresenceHandle<T> | null>(null);
  const myStateRef = useRef(myState);
  myStateRef.current = myState;
  const serializedState = JSON.stringify(myState ?? {});

  useEffect(() => {
    if (!enabled || !topic) {
      setPeers([]);
      return;
    }
    const initial = (myStateRef.current ?? {}) as T;
    const handle = client.joinPresence<T>(topic, initial, (nextPeers) => {
      setPeers(nextPeers);
    });
    handleRef.current = handle;
    return () => {
      handle.leave();
      if (handleRef.current === handle) {
        handleRef.current = null;
      }
    };
    // Join/leave only when client, topic, or enabled changes; state diffs flow via the effect below.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [client, enabled, topic]);

  const prevSerializedRef = useRef(serializedState);
  useEffect(() => {
    if (prevSerializedRef.current === serializedState) return;
    prevSerializedRef.current = serializedState;
    if (!enabled || !topic || !handleRef.current) return;
    handleRef.current.update((myStateRef.current ?? {}) as T);
  }, [enabled, serializedState, topic]);

  const update = useCallback((next: T) => {
    handleRef.current?.update(next);
  }, []);

  return { peers, count: peers.length, status, update };
}

export { DurangoLiveProvider as AndromedusProvider, type DurangoLiveProviderProps as AndromedusProviderProps };

export {
  AndromedusClient,
  AndromedusClientPool,
  DurangoLiveClient,
  DurangoLiveClientPool,
  createAndromedusClient,
  createAndromedusClientPool,
  createLiveClient,
  createLiveClientPool,
  type AndromedusClientOptions,
  type ClientFetchLike,
  type DurangoLiveClientOptions,
  type OptionalArgsTuple,
} from "./client.js";
export {
  anyApi,
  getFunctionPath,
  isFunctionReference,
  makeFunctionReference,
  type FunctionArgs,
  type FunctionReference,
  type FunctionReturnType,
  type PaginateResult,
} from "./functions.js";
export type { PaginatedPage } from "./reactivity.js";
export type {
  LiveAuthState,
  LiveConnectionStatus,
  LiveEventMessage,
  LiveFunctionTransport,
  LivePresencePeer,
  LiveRoutingOptions,
  LiveUser,
} from "./types.js";
