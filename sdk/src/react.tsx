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
  type OptionalArgsTuple,
  type PresenceHandle,
} from "./client.js";
import {
  getFunctionPath,
  isFunctionReference,
  type FunctionArgs,
  type FunctionReference,
  type FunctionReturnType,
} from "./functions.js";
import {
  ROW_DIFF_EVENT,
  applyRowDiffToCache,
  isRowDiffPayload,
  type QueryReactivitySpec,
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

export interface UseTypedLiveQueryOptions<TData = unknown>
  extends Omit<
      UseQueryOptions<TData, AndromedusError, TData, QueryKey>,
      "queryKey" | "queryFn"
    >,
    LiveHookOptions {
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
export function useLiveQuery<Ref extends FunctionReference<"query", "public", any, any>>(
  fnRef: Ref,
  args?: FunctionArgs<Ref> | "skip",
  options?: UseTypedLiveQueryOptions<FunctionReturnType<Ref>>,
): UseQueryResult<FunctionReturnType<Ref>, AndromedusError> & {
  liveStatus: LiveConnectionStatus;
};
export function useLiveQuery(
  firstArg:
    | UseLiveQueryOptions<any, any, any, any>
    | FunctionReference<"query", "public", any, any>,
  secondArg?: unknown,
  thirdArg?: UseTypedLiveQueryOptions<any>,
): UseQueryResult<any, any> & { liveStatus: LiveConnectionStatus } {
  const isFnMode = isFunctionReference(firstArg);
  const fnOptions = isFnMode ? thirdArg : undefined;
  const legacyOptions = !isFnMode ? (firstArg as UseLiveQueryOptions<any, any, any, any>) : undefined;

  const hub = isFnMode ? fnOptions?.hub : legacyOptions?.hub;
  const shardKey = isFnMode ? fnOptions?.shardKey : legacyOptions?.shardKey;
  const explicitClient = isFnMode ? fnOptions?.client : legacyOptions?.client;

  const client = useLiveClient({ hub, shardKey, client: explicitClient });
  const queryClient = useQueryClient();
  const [trackedTables, setTrackedTables] = useState<string[]>([]);
  const [reactivitySpec, setReactivitySpec] = useState<QueryReactivitySpec | null>(null);
  const reactivitySpecRef = useRef<QueryReactivitySpec | null>(null);
  reactivitySpecRef.current = reactivitySpec;

  const fnPath = isFnMode ? getFunctionPath(firstArg) : "";
  const isSkipped = isFnMode && secondArg === "skip";
  const fnArgs = isFnMode && !isSkipped ? (secondArg ?? {}) : undefined;
  const serializedArgs = isFnMode ? (isSkipped ? "__skip__" : stableSerialize(fnArgs)) : "";

  const latestFnIdentityRef = useRef<{ fnPath: string; serializedArgs: string }>({
    fnPath,
    serializedArgs,
  });
  latestFnIdentityRef.current = { fnPath, serializedArgs };

  const prevFnIdentityRef = useRef<{ fnPath: string; serializedArgs: string }>({
    fnPath,
    serializedArgs,
  });
  useEffect(() => {
    const prev = prevFnIdentityRef.current;
    if (prev.fnPath !== fnPath || prev.serializedArgs !== serializedArgs) {
      if (prev.fnPath !== fnPath) {
        setTrackedTables([]);
      }
      prevFnIdentityRef.current = { fnPath, serializedArgs };
      reactivitySpecRef.current = null;
      setReactivitySpec(null);
    }
  }, [fnPath, serializedArgs]);

  const fnQueryKey = useMemo<QueryKey>(
    () => ["andromedus:fn", fnPath, serializedArgs],
    [fnPath, serializedArgs],
  );

  const effectiveQueryKey: QueryKey = isFnMode ? fnQueryKey : legacyOptions!.queryKey;
  const enabled = isFnMode
    ? !isSkipped && fnOptions?.enabled !== false
    : legacyOptions!.enabled !== false;

  const isFnModeRef = useRef(isFnMode);
  isFnModeRef.current = isFnMode;
  const fnRefRef = useRef(isFnMode ? firstArg : null);
  fnRefRef.current = isFnMode ? firstArg : null;
  const fnArgsRef = useRef(fnArgs);
  fnArgsRef.current = fnArgs;
  const onEventRef = useRef(legacyOptions?.onEvent);
  onEventRef.current = legacyOptions?.onEvent;
  const queryKeyRef = useRef(effectiveQueryKey);
  queryKeyRef.current = effectiveQueryKey;
  const queryClientRef = useRef(queryClient);
  queryClientRef.current = queryClient;

  let resolvedQueryOptions: UseQueryOptions<any, any, any, QueryKey>;
  if (isFnMode) {
    const {
      hub: _hub,
      shardKey: _shardKey,
      client: _client,
      topics: _topics,
      enabled: _enabled,
      ...restFnQueryOptions
    } = fnOptions ?? {};

    resolvedQueryOptions = {
      ...restFnQueryOptions,
      queryKey: fnQueryKey,
      enabled,
      queryFn: async ({ signal }) => {
        const expectedPath = latestFnIdentityRef.current.fnPath;
        const expectedArgs = latestFnIdentityRef.current.serializedArgs;
        const res = await client.queryWithMeta(fnRefRef.current!, fnArgsRef.current as any, {
          signal,
        });
        if (
          latestFnIdentityRef.current.fnPath === expectedPath &&
          latestFnIdentityRef.current.serializedArgs === expectedArgs
        ) {
          const nextSpec = res.reactivity ?? null;
          reactivitySpecRef.current = nextSpec;
          setReactivitySpec((prev) => {
            if (prev === nextSpec) return prev;
            if (
              prev &&
              nextSpec &&
              prev.subscriptionId === nextSpec.subscriptionId &&
              prev.subscriptionTopic === nextSpec.subscriptionTopic &&
              prev.mode === nextSpec.mode &&
              prev.table === nextSpec.table &&
              prev.limit === nextSpec.limit &&
              prev.order?.field === nextSpec.order?.field &&
              prev.order?.direction === nextSpec.order?.direction
            ) {
              return prev;
            }
            return nextSpec;
          });
          const nextTables = [...new Set(res.tables)].sort();
          setTrackedTables((prev) => {
            if (
              prev.length === nextTables.length &&
              prev.every((t, i) => t === nextTables[i])
            ) {
              return prev;
            }
            return nextTables;
          });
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
  const liveStatus = useLiveStatus({ client });

  const legacyTopic = legacyOptions?.topic;
  const extraTopicsKey = fnOptions?.topics ? fnOptions.topics.join("\0") : "";
  const trackedTablesKey = trackedTables.join("\0");
  const reactivityTopic = reactivitySpec?.subscriptionTopic ?? "";

  const topicKey = useMemo<string>(() => {
    if (isFnMode) {
      const topics = new Set<string>(["__fn:reload"]);
      if (reactivityTopic) {
        topics.add(reactivityTopic);
      } else if (trackedTablesKey) {
        for (const table of trackedTablesKey.split("\0")) {
          if (table) topics.add(`__fn:table:${table}`);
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
  }, [isFnMode, reactivityTopic, trackedTablesKey, extraTopicsKey, legacyTopic]);

  const activeSubsRef = useRef<{
    client: DurangoLiveClient | null;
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
      return;
    }

    if (state.client !== client) {
      clearAll();
      state.client = client;
    }

    const desiredTopics = new Set(topicKey.split("\0").filter(Boolean));

    // Subscribe to newly added topics first so subscriber count never drops to zero mid-update.
    for (const t of desiredTopics) {
      if (state.subs.has(t)) continue;
      const unsub = client.subscribe(t, {
        onEvent: (msg) => {
          if (isFnModeRef.current) {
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
              if (handled) return;
            }
          } else if (msg.kind === "delta" && onEventRef.current) {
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
          void queryClientRef.current.invalidateQueries({ queryKey: queryKeyRef.current });
        },
      });
      state.subs.set(t, unsub);
    }

    for (const [t, unsub] of state.subs.entries()) {
      if (!desiredTopics.has(t)) {
        unsub();
        state.subs.delete(t);
      }
    }
  }, [client, enabled, topicKey]);

  useEffect(() => {
    return () => {
      for (const unsub of activeSubsRef.current.subs.values()) {
        unsub();
      }
      activeSubsRef.current.subs.clear();
    };
  }, []);

  return { ...query, liveStatus };
}

export interface UseLiveMutationOptions<Args = any, Return = any> extends LiveHookOptions {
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
  isPending: boolean;
  error: AndromedusError | null;
  data: Return | undefined;
  reset: () => void;
};

export type UseLiveActionOptions<Args = any, Return = any> = UseLiveMutationOptions<Args, Return>;
export type LiveActionHandle<Args, Return> = LiveMutationHandle<Args, Return>;

function useLiveCallable<Args, Return>(
  kind: "mutation" | "action",
  fnRef: FunctionReference<"mutation" | "action", "public", Args, Return>,
  options?: UseLiveMutationOptions<Args, Return>,
): LiveMutationHandle<Args, Return> {
  const client = useLiveClient(options);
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
  const fnRefRef = useRef(fnRef);
  fnRefRef.current = fnRef;
  const optionsRef = useRef(options);
  optionsRef.current = options;

  const mutateAsync = useCallback(
    async (...args: OptionalArgsTuple<Args>): Promise<Return> => {
      const argValue = args[0] as Args;
      inflightRef.current += 1;
      if (mountedRef.current) {
        setIsPending(true);
        setError(null);
      }

      try {
        const result =
          kind === "mutation"
            ? await client.mutation(
                fnRefRef.current as FunctionReference<"mutation", "public", Args, Return>,
                ...(args as any),
              )
            : await client.action(
                fnRefRef.current as FunctionReference<"action", "public", Args, Return>,
                ...(args as any),
              );

        inflightRef.current = Math.max(0, inflightRef.current - 1);
        if (mountedRef.current) {
          setData(result);
          setIsPending(inflightRef.current > 0);
        }
        await optionsRef.current?.onSuccess?.(result, argValue);
        await optionsRef.current?.onSettled?.(result, null, argValue);
        return result;
      } catch (err) {
        const liveErr =
          err instanceof AndromedusError
            ? err
            : new AndromedusError(
                "internal",
                err instanceof Error ? err.message : String(err),
                { cause: err },
              );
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
    [client, kind],
  );

  const mutate = useCallback(
    (...args: OptionalArgsTuple<Args>): void => {
      void mutateAsync(...args).catch(() => {
        // Error is captured in hook state and forwarded to onError.
      });
    },
    [mutateAsync],
  );

  const reset = useCallback(() => {
    setError(null);
    setData(undefined);
  }, []);

  return useMemo(() => {
    const callable = ((...args: OptionalArgsTuple<Args>) =>
      mutateAsync(...args)) as LiveMutationHandle<Args, Return>;
    return Object.assign(callable, {
      mutate,
      mutateAsync,
      isPending,
      error,
      data,
      reset,
    });
  }, [mutate, mutateAsync, isPending, error, data, reset]);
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
} from "./functions.js";
export type {
  LiveAuthState,
  LiveConnectionStatus,
  LiveEventMessage,
  LivePresencePeer,
  LiveRoutingOptions,
  LiveUser,
} from "./types.js";
