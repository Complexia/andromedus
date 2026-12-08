import { describe, expect, test } from "bun:test";
import {
  createReactNativeLifecycle,
  createReactNativeLiveClient,
  type ReactNativeAppStateLike,
  type ReactNativeAppStateStatus,
  type ReactNativeNetInfoLike,
  type ReactNativeNetInfoState,
} from "./react-native.js";
import type {
  WebSocketCloseEventLike,
  WebSocketConstructorOptions,
  WebSocketLike,
  WebSocketMessageEventLike,
} from "./types.js";

class MockRNWebSocket implements WebSocketLike {
  static instances: MockRNWebSocket[] = [];
  readonly url: string;
  readonly protocols?: string | string[];
  readonly options?: WebSocketConstructorOptions;
  readyState = 0;
  readonly sent: string[] = [];

  private readonly openListeners = new Set<() => void>();
  private readonly messageListeners = new Set<(e: WebSocketMessageEventLike) => void>();
  private readonly closeListeners = new Set<(e: WebSocketCloseEventLike) => void>();
  private readonly errorListeners = new Set<(e: unknown) => void>();

  constructor(
    url: string,
    protocols?: string | string[],
    options?: WebSocketConstructorOptions,
  ) {
    this.url = url;
    this.protocols = protocols;
    this.options = options;
    MockRNWebSocket.instances.push(this);
  }

  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (e: WebSocketMessageEventLike) => void): void;
  addEventListener(type: "close", listener: (e: WebSocketCloseEventLike) => void): void;
  addEventListener(type: "error", listener: (e: unknown) => void): void;
  addEventListener(type: string, listener: (...args: any[]) => void): void {
    if (type === "open") this.openListeners.add(listener);
    else if (type === "message") this.messageListeners.add(listener);
    else if (type === "close") this.closeListeners.add(listener);
    else if (type === "error") this.errorListeners.add(listener);
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(code?: number, reason?: string): void {
    if (this.readyState === 3) return;
    this.readyState = 3;
    for (const fn of this.closeListeners) fn({ code, reason, wasClean: true });
  }

  simulateOpen(): void {
    this.readyState = 1;
    for (const fn of this.openListeners) fn();
  }

  simulateDrop(): void {
    this.readyState = 3;
    for (const fn of this.closeListeners) fn({ code: 1006, wasClean: false });
  }
}

function createMockAppState() {
  const listeners = new Set<(s: ReactNativeAppStateStatus) => void>();
  let removed = 0;
  const appState: ReactNativeAppStateLike = {
    currentState: "active",
    addEventListener(_type, listener) {
      listeners.add(listener);
      return {
        remove() {
          removed += 1;
          listeners.delete(listener);
        },
      };
    },
  };
  return {
    appState,
    emit(next: ReactNativeAppStateStatus) {
      appState.currentState = next;
      for (const fn of listeners) fn(next);
    },
    listenerCount: () => listeners.size,
    removedCount: () => removed,
  };
}

function createMockNetInfo() {
  const listeners = new Set<(state: ReactNativeNetInfoState) => void>();
  const netInfo: ReactNativeNetInfoLike = {
    addEventListener(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
  };
  return {
    netInfo,
    emit(state: ReactNativeNetInfoState) {
      for (const fn of listeners) fn(state);
    },
    listenerCount: () => listeners.size,
  };
}

async function flushMicrotasks(): Promise<void> {
  for (let i = 0; i < 5; i++) await Promise.resolve();
}

describe("React Native adapter", () => {
  test("works with zero browser globals (window & document undefined) and uses Bearer header auth", async () => {
    MockRNWebSocket.instances = [];
    expect(typeof (globalThis as Record<string, unknown>).window).toBe("undefined");
    expect(typeof (globalThis as Record<string, unknown>).document).toBe("undefined");

    const mockAppState = createMockAppState();
    const mockNetInfo = createMockNetInfo();

    const client = createReactNativeLiveClient({
      url: "https://live.durango.sh",
      project: "mobile-app",
      publishableKey: "dl_pub_mobile",
      token: "rn-jwt-token",
      appState: mockAppState.appState,
      netInfo: mockNetInfo.netInfo,
      WebSocket: MockRNWebSocket,
      pingIntervalMs: 0,
    });

    expect(client.authTransport).toBe("header");

    const unsub = client.subscribe("feed", { onEvent: () => {} });
    await flushMicrotasks();

    expect(MockRNWebSocket.instances).toHaveLength(1);
    const ws = MockRNWebSocket.instances[0]!;
    expect(ws.url).toBe("wss://live.durango.sh/v1/projects/mobile-app/ws");
    expect(ws.options?.headers).toEqual({
      "X-Durango-Publishable-Key": "dl_pub_mobile",
      Authorization: "Bearer rn-jwt-token",
    });

    ws.simulateOpen();
    expect(mockAppState.listenerCount()).toBe(1);
    expect(mockNetInfo.listenerCount()).toBe(1);

    // Background -> active sends a liveness ping when socket stayed open
    mockAppState.emit("background");
    mockAppState.emit("active");
    expect(ws.sent).toContain("ping");

    unsub();
    client.disconnect();
    expect(mockAppState.listenerCount()).toBe(0);
    expect(mockAppState.removedCount()).toBe(1);
    expect(mockNetInfo.listenerCount()).toBe(0);
  });

  test("AppState background/foreground with disconnectOnBackground pauses & resumes cleanly", async () => {
    MockRNWebSocket.instances = [];
    const mockAppState = createMockAppState();

    const client = createReactNativeLiveClient({
      url: "https://live.durango.sh",
      project: "mobile-app",
      appState: mockAppState.appState,
      disconnectOnBackground: true,
      WebSocket: MockRNWebSocket,
      pingIntervalMs: 0,
    });

    const unsub = client.subscribe("chat:1", { onEvent: () => {} });
    await flushMicrotasks();

    const ws1 = MockRNWebSocket.instances[0]!;
    ws1.simulateOpen();
    expect(client.getStatus()).toBe("connected");

    // Going to background disconnects cleanly without scheduling reconnect
    mockAppState.emit("background");
    expect(ws1.readyState).toBe(3);
    expect(client.getStatus()).toBe("idle");

    // Returning to active immediately reconnects and re-subscribes
    mockAppState.emit("active");
    await flushMicrotasks();
    expect(MockRNWebSocket.instances).toHaveLength(2);
    const ws2 = MockRNWebSocket.instances[1]!;
    ws2.simulateOpen();
    expect(client.getStatus()).toBe("connected");
    expect(ws2.sent).toContain(JSON.stringify({ type: "subscribe", topic: "chat:1" }));

    unsub();
    client.disconnect();
  });

  test("NetInfo offline -> online transition triggers immediate reconnect", async () => {
    MockRNWebSocket.instances = [];
    const mockAppState = createMockAppState();
    const mockNetInfo = createMockNetInfo();

    const client = createReactNativeLiveClient({
      url: "https://live.durango.sh",
      project: "mobile-app",
      appState: mockAppState.appState,
      netInfo: mockNetInfo.netInfo,
      WebSocket: MockRNWebSocket,
      baseBackoffMs: 60_000, // very long backoff so only NetInfo online wakes it up
      pingIntervalMs: 0,
    });

    const unsub = client.subscribe("alerts", { onEvent: () => {} });
    await flushMicrotasks();

    const ws1 = MockRNWebSocket.instances[0]!;
    ws1.simulateOpen();
    mockNetInfo.emit({ isConnected: true, isInternetReachable: true });

    // Network drops
    mockNetInfo.emit({ isConnected: false, isInternetReachable: false });
    ws1.simulateDrop();
    expect(client.getStatus()).toBe("reconnecting");
    expect(MockRNWebSocket.instances).toHaveLength(1);

    // Network comes back -> reconnects immediately despite 60s backoff
    mockNetInfo.emit({ isConnected: true, isInternetReachable: true });
    await flushMicrotasks();
    expect(MockRNWebSocket.instances).toHaveLength(2);

    unsub();
    client.disconnect();
  });

  test("createReactNativeLifecycle tracks state transitions accurately", () => {
    const mockAppState = createMockAppState();
    const mockNetInfo = createMockNetInfo();
    const events: string[] = [];

    const lifecycle = createReactNativeLifecycle(mockAppState.appState, mockNetInfo.netInfo);
    const unsub = lifecycle.subscribe({
      onForeground: () => events.push("foreground"),
      onBackground: () => events.push("background"),
      onOnline: () => events.push("online"),
      onOffline: () => events.push("offline"),
    });

    mockAppState.emit("inactive");
    mockAppState.emit("background");
    mockAppState.emit("active");
    mockNetInfo.emit({ isConnected: false });
    mockNetInfo.emit({ isConnected: true, isInternetReachable: true });

    expect(events).toEqual(["background", "foreground", "offline", "online"]);
    unsub();
  });
});
