export type { ComputeJob, ComputeJobId } from "./compute-jobs.js";
export type { ComputeReference } from "./functions.js";
import {
  DurangoLiveClient,
  DurangoLiveClientPool,
  type DurangoLiveClientOptions,
} from "./client.js";
import type { LiveLifecycleAdapter } from "./types.js";

export type ReactNativeAppStateStatus =
  | "active"
  | "background"
  | "inactive"
  | "unknown"
  | "extension";

export interface ReactNativeSubscription {
  remove(): void;
}

export interface ReactNativeAppStateLike {
  currentState?: ReactNativeAppStateStatus;
  addEventListener(
    type: "change",
    listener: (nextState: ReactNativeAppStateStatus) => void,
  ): ReactNativeSubscription | (() => void);
}

export interface ReactNativeNetInfoState {
  isConnected: boolean | null;
  isInternetReachable?: boolean | null;
}

export interface ReactNativeNetInfoLike {
  addEventListener(listener: (state: ReactNativeNetInfoState) => void): () => void;
}

export interface ReactNativeLiveClientOptions
  extends Omit<DurangoLiveClientOptions, "lifecycle"> {
  /** React Native `AppState` module (`import { AppState } from "react-native"`). */
  appState?: ReactNativeAppStateLike;
  /** Optional `@react-native-community/netinfo` module for automatic reconnect on network recovery. */
  netInfo?: ReactNativeNetInfoLike;
  /** Optional custom lifecycle override (takes precedence over `appState` / `netInfo`). */
  lifecycle?: LiveLifecycleAdapter;
}

function removeSubscription(sub: ReactNativeSubscription | (() => void) | null | undefined): void {
  if (!sub) return;
  if (typeof sub === "function") {
    sub();
  } else if (typeof sub.remove === "function") {
    sub.remove();
  }
}

/**
 * Create an Expo / React Native lifecycle adapter backed by `AppState` and optional `NetInfo`.
 * Has zero `window` or `document` dependencies.
 */
export function createReactNativeLifecycle(
  appState?: ReactNativeAppStateLike,
  netInfo?: ReactNativeNetInfoLike,
): LiveLifecycleAdapter {
  return {
    subscribe(handlers) {
      let lastAppState: ReactNativeAppStateStatus = appState?.currentState ?? "active";
      let wasOnline: boolean | null = null;

      const appSub = appState?.addEventListener("change", (nextState) => {
        const prev = lastAppState;
        lastAppState = nextState;
        if (nextState === "active" && prev !== "active") {
          handlers.onForeground();
        } else if (
          (nextState === "background" || nextState === "inactive") &&
          prev === "active"
        ) {
          handlers.onBackground?.();
        }
      });

      const netSub = netInfo?.addEventListener((state) => {
        const isOnline = state.isConnected === true && state.isInternetReachable !== false;
        const prevOnline = wasOnline;
        wasOnline = isOnline;
        if (isOnline && prevOnline === false) {
          handlers.onOnline();
        } else if (!isOnline && prevOnline !== false) {
          handlers.onOffline?.();
        }
      });

      return () => {
        removeSubscription(appSub);
        removeSubscription(netSub);
      };
    },
  };
}

/**
 * Create an Andromedus client pre-configured for Expo / React Native:
 * - Uses `authTransport: "header"` by default (sending `Authorization: Bearer <token>` on upgrade,
 *   automatically falling back to in-band `"message"` auth if the runtime WebSocket rejects headers).
 * - Attaches `AppState` (and optional `NetInfo`) lifecycle listeners with zero browser globals.
 */
export function createReactNativeLiveClient(
  options: ReactNativeLiveClientOptions,
): DurangoLiveClient {
  const { appState, netInfo, lifecycle, authTransport, ...rest } = options;
  const resolvedLifecycle =
    lifecycle ?? (appState || netInfo ? createReactNativeLifecycle(appState, netInfo) : { subscribe: () => () => {} });

  return new DurangoLiveClient({
    ...rest,
    authTransport: authTransport ?? "header",
    lifecycle: resolvedLifecycle,
  });
}

/**
 * Create a pooled Andromedus client manager pre-configured for Expo / React Native.
 */
export function createReactNativeLiveClientPool(
  options: ReactNativeLiveClientOptions,
): DurangoLiveClientPool {
  const { appState, netInfo, lifecycle, authTransport, ...rest } = options;
  const resolvedLifecycle =
    lifecycle ?? (appState || netInfo ? createReactNativeLifecycle(appState, netInfo) : { subscribe: () => () => {} });

  return new DurangoLiveClientPool({
    ...rest,
    authTransport: authTransport ?? "header",
    lifecycle: resolvedLifecycle,
  });
}

export {
  createReactNativeLiveClient as createReactNativeAndromedusClient,
  createReactNativeLiveClientPool as createReactNativeAndromedusClientPool,
};

export {
  AndromedusClient,
  AndromedusClientPool,
  DurangoLiveClient,
  DurangoLiveClientPool,
  type AndromedusClientOptions,
  type DurangoLiveClientOptions,
} from "./client.js";
export type {
  LiveAuthState,
  LiveAuthTransport,
  LiveConnectionStatus,
  LiveEventMessage,
  LiveLifecycleAdapter,
  LiveLifecycleHandlers,
  LivePresencePeer,
  LiveRoutingOptions,
  LiveUser,
} from "./types.js";
