import {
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
  type PresenceHandle,
} from "./client.js";
import {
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

interface LiveContextValue {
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
  const { children } = props;

  const isExternalClient = "client" in props && props.client !== undefined;
  const isExternalPool = "pool" in props && props.pool !== undefined;

  const externalClient = isExternalClient ? props.client : undefined;
  const externalPool = isExternalPool ? props.pool : undefined;

  const configProps =
    !isExternalClient && !isExternalPool
      ? (props as DurangoLiveClientOptions & { children: ReactNode })
      : null;

  // Keep latest getToken / lifecycle / WebSocket / headers in refs so re-renders with inline
  // callbacks never tear down active WebSocket connections.
  const getTokenRef = useRef(configProps?.getToken);
  getTokenRef.current = configProps?.getToken;

  const stableGetToken = useMemo(() => {
    if (!configProps?.getToken) return undefined;
    return () => getTokenRef.current?.() ?? null;
  }, [Boolean(configProps?.getToken)]);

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
      headers: configProps.headers,
      authTransport: configProps.authTransport,
      lifecycle: configProps.lifecycle,
      idleCloseMs: configProps.idleCloseMs,
      pingIntervalMs: configProps.pingIntervalMs,
      baseBackoffMs: configProps.baseBackoffMs,
      maxBackoffMs: configProps.maxBackoffMs,
      authTimeoutMs: configProps.authTimeoutMs,
      disconnectOnBackground: configProps.disconnectOnBackground,
    });
    // Recreate pool only when core endpoint identity changes.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    configProps?.url,
    configProps?.project,
    configProps?.publishableKey,
    configProps?.authTransport,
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
  useEffect(() => {
    if (!ownedPool) return;
    if (firstTokenRenderRef.current) {
      firstTokenRenderRef.current = false;
      return;
    }
    if (configToken !== undefined) {
      void ownedPool.setToken(configToken).catch(() => {
        // Errors are surfaced via client.onError listeners.
      });
    }
  }, [ownedPool, configToken]);

  // Clean up owned pool on unmount or endpoint change.
  useEffect(() => {
    if (!ownedPool) return;
    return () => {
      ownedPool.disconnectAll();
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
      getClient: (opts) => pool.get(opts),
    };
  }, [externalClient, externalPool, ownedPool]);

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

/**
 * Reactive live query on top of TanStack Query + Andromedus:
 * - Runs `queryFn` via TanStack Query with full caching, deduping, retries, and SSR hydration.
 * - Never opens a WebSocket during SSR; connects and subscribes cleanly after client mount.
 * - Direct deltas: if `onEvent` returns a value, updates the query cache with zero refetches.
 * - Invalidation pings & reconnect resyncs: automatically invalidates and refetches the query.
 */
export function useLiveQuery<
  TQueryFnData,
  TError = Error,
  TData = TQueryFnData,
  TQueryKey extends QueryKey = QueryKey,
>(
  options: UseLiveQueryOptions<TQueryFnData, TError, TData, TQueryKey>,
): UseQueryResult<TData, TError> & { liveStatus: LiveConnectionStatus } {
  const { topic, hub, shardKey, client: explicitClient, onEvent, ...queryOptions } = options;
  const client = useLiveClient({ hub, shardKey, client: explicitClient });
  const queryClient = useQueryClient();
  const query = useQuery<TQueryFnData, TError, TData, TQueryKey>(queryOptions);
  const liveStatus = useLiveStatus({ client });

  const onEventRef = useRef(onEvent);
  onEventRef.current = onEvent;
  const queryKeyRef = useRef(queryOptions.queryKey);
  queryKeyRef.current = queryOptions.queryKey;

  const topicKey = useMemo<string>(() => {
    if (!topic) return "";
    return typeof topic === "string" ? topic : topic.join("\0");
  }, [topic]);

  const enabled = queryOptions.enabled !== false;

  useEffect(() => {
    if (!enabled || !topicKey) return;
    const topics = topicKey.split("\0").filter(Boolean);
    const unsubs = topics.map((t) =>
      client.subscribe(t, {
        onEvent: (msg) => {
          if (msg.kind === "delta" && onEventRef.current) {
            let handled = false;
            queryClient.setQueryData<TQueryFnData>(queryKeyRef.current, (prev) => {
              const next = onEventRef.current?.(prev, msg);
              if (next !== undefined) {
                handled = true;
                return next;
              }
              return prev;
            });
            if (handled) return;
          }
          void queryClient.invalidateQueries({ queryKey: queryKeyRef.current });
        },
        onResync: () => {
          void queryClient.invalidateQueries({ queryKey: queryKeyRef.current });
        },
      }),
    );

    return () => {
      for (const unsub of unsubs) unsub();
    };
  }, [client, enabled, queryClient, topicKey]);

  return { ...query, liveStatus };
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
  const serializedState = JSON.stringify(myState ?? {});

  useEffect(() => {
    if (!enabled || !topic) {
      setPeers([]);
      return;
    }
    const initial = JSON.parse(serializedState) as T;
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
    handleRef.current.update(JSON.parse(serializedState) as T);
  }, [enabled, serializedState, topic]);

  const update = useCallback((next: T) => {
    handleRef.current?.update(next);
  }, []);

  return { peers, count: peers.length, status, update };
}

export { DurangoLiveProvider as AndromedusProvider, type DurangoLiveProviderProps as AndromedusProviderProps };

export {
  DurangoLiveClient,
  DurangoLiveClient as AndromedusClient,
  DurangoLiveClientPool,
  DurangoLiveClientPool as AndromedusClientPool,
  createLiveClient,
  createLiveClient as createAndromedusClient,
  createLiveClientPool,
  createLiveClientPool as createAndromedusClientPool,
  type DurangoLiveClientOptions,
  type DurangoLiveClientOptions as AndromedusClientOptions,
} from "./client.js";
export type {
  LiveAuthState,
  LiveConnectionStatus,
  LiveEventMessage,
  LivePresencePeer,
  LiveRoutingOptions,
  LiveUser,
} from "./types.js";
