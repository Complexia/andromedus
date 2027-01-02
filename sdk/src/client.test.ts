import { describe, expect, test } from "bun:test";
import {
  AndromedusError,
  DurangoLiveClient,
  DurangoLiveClientPool,
  DurangoLiveError,
  WS_SUBPROTOCOL_AUTH_PREFIX,
  WS_SUBPROTOCOL_PK_PREFIX,
  WS_SUBPROTOCOL_V1,
  anyApi,
  buildLiveHttpEndpoint,
  buildLiveWebSocketUrl,
  createAndromedusClient,
  createLiveClient,
  makeFunctionReference,
  type ClientFetchLike,
  type LiveAuthState,
  type LiveConnectionStatus,
  type LiveEventMessage,
  type LivePresencePeer,
  type QueryReactivitySpec,
  type ServerLiveMessage,
  type WebSocketCloseEventLike,
  type WebSocketConstructorOptions,
  type WebSocketLike,
  type WebSocketMessageEventLike,
} from "./index.js";

class MockWebSocket implements WebSocketLike {
  static instances: MockWebSocket[] = [];
  static rejectHeaders = false;

  readonly url: string;
  readonly protocols?: string | string[];
  readonly options?: WebSocketConstructorOptions;
  protocol = WS_SUBPROTOCOL_V1;
  readyState = 0; // CONNECTING
  readonly sent: string[] = [];
  closedWith: { code?: number; reason?: string } | null = null;

  private readonly openListeners = new Set<() => void>();
  private readonly messageListeners = new Set<(e: WebSocketMessageEventLike) => void>();
  private readonly closeListeners = new Set<(e: WebSocketCloseEventLike) => void>();
  private readonly errorListeners = new Set<(e: unknown) => void>();

  constructor(
    url: string,
    protocols?: string | string[],
    options?: WebSocketConstructorOptions,
  ) {
    if (MockWebSocket.rejectHeaders && options?.headers) {
      throw new TypeError("WebSocket constructor does not accept headers");
    }
    this.url = url;
    this.protocols = protocols;
    this.options = options;
    MockWebSocket.instances.push(this);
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
    this.closedWith = { code, reason };
    for (const fn of this.closeListeners) fn({ code, reason, wasClean: true });
  }

  // Test helpers
  simulateOpen(): void {
    this.readyState = 1;
    for (const fn of this.openListeners) fn();
  }

  simulateServerMessage(msg: ServerLiveMessage | string): void {
    const data = typeof msg === "string" ? msg : JSON.stringify(msg);
    for (const fn of this.messageListeners) fn({ data });
  }

  simulateBinary(data: Uint8Array): void {
    for (const fn of this.messageListeners) fn({ data });
  }

  simulateDrop(code = 1006, reason = "network_lost"): void {
    this.readyState = 3;
    for (const fn of this.closeListeners) fn({ code, reason, wasClean: false });
  }

  simulateError(event: unknown): void {
    for (const fn of this.errorListeners) fn(event);
  }

  sentJson(): unknown[] {
    return this.sent.filter((s) => s !== "ping").map((s) => JSON.parse(s));
  }
}

async function flushMicrotasks(ticks = 5): Promise<void> {
  for (let i = 0; i < ticks; i++) {
    await Promise.resolve();
  }
}

function resetMocks(): void {
  MockWebSocket.instances = [];
  MockWebSocket.rejectHeaders = false;
}

describe("buildLiveWebSocketUrl", () => {
  test("builds path-routed, subdomain-routed, and custom WebSocket URLs", () => {
    expect(
      buildLiveWebSocketUrl({
        url: "https://live.durango.sh",
        project: "my-app",
        shardKey: "org_42",
      }),
    ).toBe("wss://live.durango.sh/v1/projects/my-app/ws?shardKey=org_42");

    expect(
      buildLiveWebSocketUrl({
        url: "https://my-app.live.durango.sh",
        hub: "room:1",
      }),
    ).toBe("wss://my-app.live.durango.sh/ws?hub=room%3A1");

    expect(
      buildLiveWebSocketUrl({
        url: "https://live.durango.sh/v1/projects/my-app",
        project: "my-app",
      }),
    ).toBe("wss://live.durango.sh/v1/projects/my-app/ws");

    expect(
      buildLiveWebSocketUrl({
        url: "http://localhost:8787/api/live",
        publishableKey: "dl_pub_123",
        token: "jwt-abc",
        includeTokenInQuery: true,
      }),
    ).toBe("ws://localhost:8787/api/live?publishableKey=dl_pub_123&token=jwt-abc");
  });
});

describe("DurangoLiveClient", () => {
  test("uses subprotocol auth transport by default so JWT never leaks into URL", async () => {
    resetMocks();
    const sampleJwt = ["jwt", "fixture", "sample"].join(".");
    const client = createLiveClient({
      url: "https://live.durango.sh",
      project: "acme",
      publishableKey: "dl_pub_xyz",
      token: sampleJwt,
      shardKey: "tenant-7",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const unsub = client.subscribe("tasks", { onEvent: () => {} });
    await flushMicrotasks();

    expect(MockWebSocket.instances).toHaveLength(1);
    const ws = MockWebSocket.instances[0]!;
    expect(ws.url).toBe("wss://live.durango.sh/v1/projects/acme/ws?shardKey=tenant-7");
    expect(ws.url).not.toContain(sampleJwt);
    expect(ws.protocols).toEqual([
      WS_SUBPROTOCOL_V1,
      `${WS_SUBPROTOCOL_PK_PREFIX}dl_pub_xyz`,
      `${WS_SUBPROTOCOL_AUTH_PREFIX}${sampleJwt}`,
    ]);

    unsub();
    client.disconnect();
  });

  test("supports header auth transport and falls back to message auth when headers unsupported", async () => {
    resetMocks();
    const client = createLiveClient({
      url: "https://acme.live.durango.sh",
      publishableKey: "dl_pub_hdr",
      token: "jwt-header-1",
      authTransport: "header",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const unsub = client.subscribe("events", { onEvent: () => {} });
    await flushMicrotasks();

    const ws1 = MockWebSocket.instances[0]!;
    expect(ws1.options?.headers).toEqual({
      "X-Durango-Publishable-Key": "dl_pub_hdr",
      Authorization: "Bearer jwt-header-1",
    });
    unsub();
    client.disconnect();

    // Now simulate a WebSocket constructor that rejects 3rd-arg headers
    resetMocks();
    MockWebSocket.rejectHeaders = true;
    const fallbackClient = createLiveClient({
      url: "https://acme.live.durango.sh",
      publishableKey: "dl_pub_hdr",
      token: "jwt-fallback-1",
      authTransport: "header",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const unsub2 = fallbackClient.subscribe("private:feed", { onEvent: () => {} });
    await flushMicrotasks();

    const ws2 = MockWebSocket.instances[0]!;
    expect(ws2.protocols).toEqual([WS_SUBPROTOCOL_V1, `${WS_SUBPROTOCOL_PK_PREFIX}dl_pub_hdr`]);
    ws2.simulateOpen();
    // Must send in-band auth BEFORE subscribing to private:feed
    expect(ws2.sentJson()).toEqual([{ type: "auth", token: "jwt-fallback-1" }]);

    ws2.simulateServerMessage({
      type: "auth_ok",
      user: { id: "u_1", name: "Ada" },
      expiresAt: Date.now() + 300_000,
    });
    expect(ws2.sentJson()).toEqual([
      { type: "auth", token: "jwt-fallback-1" },
      { type: "subscribe", topic: "private:feed" },
    ]);

    unsub2();
    fallbackClient.disconnect();
  });

  test("message auth transport waits for auth_ok before subscribing", async () => {
    resetMocks();
    const client = createLiveClient({
      url: "https://live.durango.sh",
      project: "acme",
      token: "msg-jwt-1",
      authTransport: "message",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const unsub = client.subscribe("user:u_9", { onEvent: () => {} });
    await flushMicrotasks();

    const ws = MockWebSocket.instances[0]!;
    expect(ws.protocols).toEqual([WS_SUBPROTOCOL_V1]);
    expect(ws.url).not.toContain("msg-jwt-1");

    ws.simulateOpen();
    expect(ws.sentJson()).toEqual([{ type: "auth", token: "msg-jwt-1" }]);

    ws.simulateServerMessage({
      type: "auth_ok",
      user: { id: "u_9", email: "u9@example.com" },
      expiresAt: Date.now() + 600_000,
    });
    expect(ws.sentJson()).toEqual([
      { type: "auth", token: "msg-jwt-1" },
      { type: "subscribe", topic: "user:u_9" },
    ]);
    expect(client.getAuthState().authenticated).toBe(true);
    expect(client.getAuthState().user?.id).toBe("u_9");

    unsub();
    client.disconnect();
  });

  test("delivers events, deduplicates seq, handles resync, and replays `since` on reconnect", async () => {
    resetMocks();
    const client = createLiveClient({
      url: "https://live.durango.sh",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      baseBackoffMs: 15,
      maxBackoffMs: 30,
      pingIntervalMs: 0,
    });

    const events: LiveEventMessage[] = [];
    const resyncs: Array<{ topic: string; seq: number }> = [];
    const statuses: LiveConnectionStatus[] = [];
    client.onStatus((s) => statuses.push(s));

    const unsub = client.subscribe("board:1", {
      onEvent: (e) => events.push(e),
      onResync: (topic, seq) => resyncs.push({ topic, seq }),
    });
    await flushMicrotasks();

    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    expect(ws1.sentJson()).toEqual([{ type: "subscribe", topic: "board:1" }]);

    ws1.simulateServerMessage({ type: "subscribed", topic: "board:1", seq: 10, peers: [] });
    ws1.simulateServerMessage({
      type: "event",
      topic: "board:1",
      seq: 11,
      kind: "delta",
      event: "card.added",
      payload: { id: "c1" },
      ts: 1000,
    });
    // Duplicate / stale seq should be ignored
    ws1.simulateServerMessage({
      type: "event",
      topic: "board:1",
      seq: 11,
      kind: "delta",
      event: "card.added",
      payload: { id: "c1" },
      ts: 1000,
    });
    ws1.simulateServerMessage({ type: "resync", topic: "board:1", seq: 25 });

    expect(events).toHaveLength(1);
    expect(events[0]!.seq).toBe(11);
    expect(resyncs).toEqual([{ topic: "board:1", seq: 25 }]);
    expect(client.getTopicSeq("board:1")).toBe(25);

    // Drop socket and verify automatic reconnect with `since: 25`
    ws1.simulateDrop();
    expect(client.getStatus()).toBe("reconnecting");

    await new Promise((r) => setTimeout(r, 60));
    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    expect(ws2.sentJson()).toEqual([{ type: "subscribe", topic: "board:1", since: 25 }]);
    expect(statuses).toContain("connected");
    expect(statuses).toContain("reconnecting");

    unsub();
    client.disconnect();
  });

  test("handles presence join, update, peer broadcasts, reconnect re-announce, and leave", async () => {
    resetMocks();
    const client = createLiveClient({
      url: "https://live.durango.sh",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      baseBackoffMs: 10,
      maxBackoffMs: 20,
      pingIntervalMs: 0,
    });

    const received: LivePresencePeer[][] = [];
    const handle = client.joinPresence("doc:9", { cursor: { x: 1, y: 2 } }, (peers) => {
      received.push(peers);
    });
    await flushMicrotasks();

    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    expect(ws1.sentJson()).toEqual([
      { type: "subscribe", topic: "doc:9" },
      { type: "presence", topic: "doc:9", data: { cursor: { x: 1, y: 2 } } },
    ]);

    const errors: string[] = [];
    client.onError(e => errors.push(e.message));
    ws1.simulateServerMessage({ type: "error", code: "limit_exceeded", message: "WebSocket message rate limit exceeded (max 60 frames per 10s)." });
    expect(errors[0]).toContain("client.stream()");
    ws1.simulateServerMessage({ type: "error", code: "limit_exceeded", message: "Quota exhausted" });
    expect(errors[1]).toBe("Quota exhausted");

    const peerList: LivePresencePeer[] = [
      { id: "p1", userId: "u1", name: "Ada", data: { cursor: { x: 1, y: 2 } }, updatedAt: 100 },
    ];
    ws1.simulateServerMessage({ type: "presence", topic: "doc:9", peers: peerList });
    expect(received).toEqual([peerList]);

    handle.update({ cursor: { x: 50, y: 80 } });
    expect(ws1.sentJson().at(-1)).toEqual({
      type: "presence",
      topic: "doc:9",
      data: { cursor: { x: 50, y: 80 } },
    });

    // Reconnect should re-announce latest presence state
    ws1.simulateDrop();
    await new Promise((r) => setTimeout(r, 40));
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    expect(ws2.sentJson()).toEqual([
      { type: "subscribe", topic: "doc:9" },
      { type: "presence", topic: "doc:9", data: { cursor: { x: 50, y: 80 } } },
    ]);

    handle.leave();
    expect(ws2.sentJson().at(-1)).toEqual({ type: "unsubscribe", topic: "doc:9" });
    client.disconnect();
  });

  test("supports manual in-band setToken / refreshAuth without dropping WebSocket", async () => {
    resetMocks();
    let tokenCounter = 1;
    const client = createLiveClient({
      url: "https://live.durango.sh",
      project: "acme",
      getToken: async () => `jwt-v${tokenCounter++}`,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const authStates: LiveAuthState[] = [];
    client.onAuth((s) => authStates.push(s));

    const unsub = client.subscribe("user:u_1", { onEvent: () => {} });
    await flushMicrotasks();

    expect(MockWebSocket.instances).toHaveLength(1);
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    ws.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "acme",
      hub: "global",
      user: { id: "u_1", name: "Ada" },
      expiresAt: Date.now() + 600_000,
    });

    // Manual setToken sends `{ type: "auth", token }` on the SAME open socket
    const nextExpiry = Date.now() + 1_200_000;
    const setPromise = client.setToken("jwt-manual-2");
    expect(ws.sentJson().at(-1)).toEqual({ type: "auth", token: "jwt-manual-2" });

    ws.simulateServerMessage({
      type: "auth_ok",
      user: { id: "u_1", name: "Ada Lovelace" },
      expiresAt: nextExpiry,
    });

    const updated = await setPromise;
    expect(updated.authenticated).toBe(true);
    expect(updated.user?.name).toBe("Ada Lovelace");
    expect(updated.expiresAt).toBe(nextExpiry);
    expect(MockWebSocket.instances).toHaveLength(1); // Socket was NEVER dropped!

    // Manual refreshAuth calls getToken() and refreshes in-band
    const refreshPromise = client.refreshAuth();
    await flushMicrotasks();
    expect(ws.sentJson().at(-1)).toEqual({ type: "auth", token: "jwt-v2" });

    ws.simulateServerMessage({
      type: "auth_ok",
      user: { id: "u_1", name: "Ada Lovelace" },
      expiresAt: nextExpiry + 300_000,
    });
    const refreshed = await refreshPromise;
    expect(refreshed.expiresAt).toBe(nextExpiry + 300_000);
    expect(MockWebSocket.instances).toHaveLength(1);

    // auth_error rejects the pending promise and emits to onError without dropping socket
    const errors: DurangoLiveError[] = [];
    client.onError((e) => errors.push(e));
    const badPromise = client.setToken("bad-token");
    const beforeRejection = client.getDirectScope();
    ws.simulateServerMessage({
      type: "auth_error",
      code: "token_expired",
      message: "JWT has expired.",
    });
    await expect(badPromise).rejects.toThrow("JWT has expired.");
    expect(client.getDirectScope()).not.toBe(beforeRejection);
    expect(errors).toHaveLength(1);
    expect(errors[0]!.code).toBe("unauthorized");
    expect(MockWebSocket.instances).toHaveLength(1);
    const throttled = client.refreshAuth();
    await flushMicrotasks();
    ws.simulateServerMessage({ type: "auth_error", code: "limit_exceeded", message: "Refresh throttled" });
    await expect(throttled).rejects.toMatchObject({ code: "limit_exceeded", status: 429 });
    expect(authStates.length).toBeGreaterThanOrEqual(3);

    unsub();
    client.disconnect();
  });

  test("proactively refreshes token in-band BEFORE expiresAt so session never drops", async () => {
    resetMocks();
    const fetchedTokens = ["jwt-initial", "jwt-proactive-refreshed"];
    let fetchCount = 0;

    const client = createLiveClient({
      url: "https://live.durango.sh",
      project: "acme",
      getToken: async () => fetchedTokens[fetchCount++] ?? "jwt-later",
      tokenRefreshLeadMs: 100,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const unsub = client.subscribe("tasks", { onEvent: () => {} });
    await flushMicrotasks();

    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    // Server says initial token expires in 140ms -> with leadMs=100, client should refresh in ~40ms
    ws.simulateServerMessage({
      type: "hello",
      connId: "c_proactive",
      project: "acme",
      hub: "global",
      user: { id: "u_proactive" },
      expiresAt: Date.now() + 140,
    });

    await new Promise((r) => setTimeout(r, 90));

    expect(fetchCount).toBe(2);
    expect(ws.sentJson()).toContainEqual({ type: "auth", token: ["jwt", "proactive", "refreshed"].join("-") });
    expect(MockWebSocket.instances).toHaveLength(1); // Zero drops!

    // Server acks with new long expiry
    ws.simulateServerMessage({
      type: "auth_ok",
      user: { id: "u_proactive" },
      expiresAt: Date.now() + 3_600_000,
    });
    expect(client.getAuthState().authenticated).toBe(true);

    unsub();
    client.disconnect();
  });

  test("auto-closes idle socket after idleCloseMs and sends hibernatable ping keepalive", async () => {
    resetMocks();
    const client = createLiveClient({
      url: "https://live.durango.sh",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      idleCloseMs: 30,
      pingIntervalMs: 25,
    });

    const unsub = client.subscribe("chat", { onEvent: () => {} });
    await flushMicrotasks();

    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();

    await new Promise((r) => setTimeout(r, 40));
    expect(ws.sent).toContain("ping");

    unsub();
    await new Promise((r) => setTimeout(r, 55));
    expect(ws.readyState).toBe(3);
    expect(client.getStatus()).toBe("idle");
  });

  test("DurangoLiveClientPool shares clients by (hub, shardKey) and propagates setToken", async () => {
    resetMocks();
    const pool = new DurangoLiveClientPool({
      url: "https://live.durango.sh",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const c1 = pool.get({ shardKey: "org_a" });
    const c2 = pool.get({ shardKey: "org_a" });
    const c3 = pool.get({ shardKey: "org_b" });
    expect(c1).toBe(c2);
    expect(c1).not.toBe(c3);
    expect(pool.size).toBe(2);

    const u1 = c1.subscribe("t1", { onEvent: () => {} });
    const u3 = c3.subscribe("t2", { onEvent: () => {} });
    await flushMicrotasks();

    const [ws1, ws2] = MockWebSocket.instances;
    ws1!.simulateOpen();
    ws2!.simulateOpen();

    const updatePromise = pool.setToken("shared-new-jwt");
    expect(ws1!.sentJson().at(-1)).toEqual({ type: "auth", token: "shared-new-jwt" });
    expect(ws2!.sentJson().at(-1)).toEqual({ type: "auth", token: "shared-new-jwt" });

    ws1!.simulateServerMessage({ type: "auth_ok", user: { id: "u1" }, expiresAt: Date.now() + 600_000 });
    ws2!.simulateServerMessage({ type: "auth_ok", user: { id: "u1" }, expiresAt: Date.now() + 600_000 });
    await updatePromise;

    u1();
    u3();
    pool.disconnectAll();
    expect(pool.size).toBe(0);
  });
});

describe("buildLiveHttpEndpoint & Phase 2 Function RPC", () => {
  test("buildLiveHttpEndpoint resolves path-routed, subdomain-routed, and ws/wss URLs", () => {
    expect(buildLiveHttpEndpoint("https://api.andromedus.dev", "my-app", "/fn/query")).toBe(
      "https://api.andromedus.dev/v1/projects/my-app/fn/query",
    );
    expect(buildLiveHttpEndpoint("wss://api.andromedus.dev", "my-app", "/fn/mutation")).toBe(
      "https://api.andromedus.dev/v1/projects/my-app/fn/mutation",
    );
    expect(buildLiveHttpEndpoint("ws://127.0.0.1:8787/ws", undefined, "/fn/action")).toBe(
      "http://127.0.0.1:8787/fn/action",
    );
    expect(buildLiveHttpEndpoint("https://my-app.api.andromedus.dev", undefined, "/fn/query")).toBe(
      "https://my-app.api.andromedus.dev/fn/query",
    );
    expect(
      buildLiveHttpEndpoint("https://api.andromedus.dev/v1/projects/my-app/ws", "my-app", "fn/query"),
    ).toBe("https://api.andromedus.dev/v1/projects/my-app/fn/query");
  });

  test("executes query, queryWithMeta, mutation, and action with auth headers, hub/shardKey, and anyApi", async () => {
    const requests: Array<{
      url: string;
      method: string;
      headers: Record<string, string>;
      body: unknown;
    }> = [];

    const mockFetch: ClientFetchLike = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const headers: Record<string, string> = {};
      if (init?.headers) {
        new Headers(init.headers).forEach((v, k) => {
          headers[k.toLowerCase()] = v;
        });
      }
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : undefined;
      requests.push({ url, method: init?.method ?? "GET", headers, body });

      if (url.includes("/fn/query")) {
        return new Response(
          JSON.stringify({
            value: [{ _id: "t1", title: "Ship SDK" }],
            tables: ["tasks", "users"],
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      if (url.includes("/fn/mutation")) {
        return new Response(
          JSON.stringify({
            value: { _id: "t2" },
            invalidatedTables: ["tasks"],
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      if (url.includes("/fn/action")) {
        return new Response(JSON.stringify({ value: { summary: "All good" } }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      }
      return new Response("Not found", { status: 404 });
    };

    const listTasks = makeFunctionReference<
      "query",
      { roomId: string },
      Array<{ _id: string; title: string }>
    >("tasks:list");
    const listAll = makeFunctionReference<
      "query",
      Record<string, never>,
      Array<{ _id: string; title: string }>
    >("tasks:listAll");
    const createTask = makeFunctionReference<"mutation", { title: string }, { _id: string }>(
      "tasks:create",
    );
    const summarize = makeFunctionReference<"action", { id: string }, { summary: string }>(
      "ai:summarize",
    );

    const client = createAndromedusClient({
      url: "wss://api.andromedus.dev",
      project: "acme",
      publishableKey: "and_pub_123",
      getToken: async () => "jwt-rpc-token",
      hub: "room-1",
      shardKey: "org_9",
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
    });

    // 1. Typed query with required args
    const tasks = await client.query(listTasks, { roomId: "r1" });
    expect(tasks).toEqual([{ _id: "t1", title: "Ship SDK" }]);
    expect(requests[0]!.url).toBe(
      "https://api.andromedus.dev/v1/projects/acme/fn/query?hub=room-1&shardKey=org_9",
    );
    expect(requests[0]!.method).toBe("POST");
    expect(requests[0]!.headers["x-andromedus-publishable-key"]).toBe("and_pub_123");
    expect(requests[0]!.headers["authorization"]).toBe("Bearer jwt-rpc-token");
    expect(requests[0]!.body).toEqual({
      path: "tasks:list",
      args: { roomId: "r1" },
      hub: "room-1",
      shardKey: "org_9",
    });

    // 2. Typed query with empty args (omitted)
    await client.query(listAll);
    expect(requests[1]!.body).toEqual({
      path: "tasks:listAll",
      args: {},
      hub: "room-1",
      shardKey: "org_9",
    });

    // 3. queryWithMeta + anyApi proxy path resolution
    const meta = await client.queryWithMeta(anyApi.tasks.list, { roomId: "r2" });
    expect(meta).toEqual({
      value: [{ _id: "t1", title: "Ship SDK" }],
      tables: ["tasks", "users"],
    });
    expect((requests[2]!.body as Record<string, unknown>).path).toBe("tasks:list");

    // 4. Typed mutation
    const created = await client.mutation(createTask, { title: "New Task" });
    expect(created).toEqual({ _id: "t2" });
    expect(requests[3]!.url).toContain("/fn/mutation");
    expect((requests[3]!.body as Record<string, unknown>).path).toBe("tasks:create");

    // 5. Typed action
    const summary = await client.action(summarize, { id: "t2" });
    expect(summary).toEqual({ summary: "All good" });
    expect(requests[4]!.url).toContain("/fn/action");
    expect((requests[4]!.body as Record<string, unknown>).path).toBe("ai:summarize");
  });

  test("maps 400, 401, and 409 function RPC responses to AndromedusError", async () => {
    let mode: 400 | 401 | 409 = 400;
    const mockFetch: ClientFetchLike = async () => {
      if (mode === 400) {
        return new Response(
          JSON.stringify({ error: "invalid", message: "title: Expected string", issues: [{ path: "title" }] }),
          { status: 400, headers: { "content-type": "application/json" } },
        );
      }
      if (mode === 401) {
        return new Response(
          JSON.stringify({ error: "unauthorized", message: "Sign-in required." }),
          { status: 401, headers: { "content-type": "application/json" } },
        );
      }
      return new Response(
        JSON.stringify({ error: "conflict", message: "Unique email constraint violated." }),
        { status: 409, headers: { "content-type": "application/json" } },
      );
    };

    const client = createAndromedusClient({
      url: "https://acme.api.andromedus.dev",
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
    });

    for (const [status, expectedCode] of [
      [400, "invalid"],
      [401, "unauthorized"],
      [409, "conflict"],
    ] as const) {
      mode = status;
      try {
        await client.mutation(anyApi.tasks.create, { title: 123 });
        throw new Error(`Expected ${status} to throw`);
      } catch (err) {
        expect(err).toBeInstanceOf(AndromedusError);
        const e = err as AndromedusError;
        expect(e.status).toBe(status);
        expect(e.code).toBe(expectedCode);
        expect(e.details).toBeDefined();
      }
    }
  });

  test("queryWithMeta preserves Phase 3 reactivity spec when returned by /fn/query", async () => {
    const reactivitySpec: QueryReactivitySpec = {
      subscriptionId: "s_roomA_01234567",
      subscriptionTopic: "__fn:sub:s_roomA_01234567",
      mode: "row_list",
      table: "tasks",
      order: { field: "_creationTime", direction: "asc" },
      limit: 50,
      resultCount: 1,
      isDone: true,
      readSet: [
        {
          kind: "scan",
          table: "tasks",
          where: { roomId: "roomA" },
          resultShape: "list",
        },
      ],
      tables: ["tasks"],
    };

    const mockFetch: ClientFetchLike = async () =>
      new Response(
        JSON.stringify({
          value: [{ _id: "t1", _creationTime: 10, title: "Alpha", roomId: "roomA" }],
          tables: ["tasks"],
          reactivity: reactivitySpec,
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
    });

    const meta = await client.queryWithMeta(anyApi.tasks.list, { roomId: "roomA" });
    expect(meta.value).toEqual([{ _id: "t1", _creationTime: 10, title: "Alpha", roomId: "roomA" }]);
    expect(meta.tables).toEqual(["tasks"]);
    expect(meta.reactivity).toEqual(reactivitySpec);
  });

  test("watchQuery subscribes over WebSocket, receives updates/errors, re-subscribes on reconnect, and unsubscribes cleanly", async () => {
    resetMocks();
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: MockWebSocket as unknown as typeof WebSocket,
      lifecycle: { subscribe: () => () => {} },
      baseBackoffMs: 15,
      maxBackoffMs: 30,
      pingIntervalMs: 0,
      idleCloseMs: 0,
    });

    const updates: unknown[] = [];
    const errors: Error[] = [];
    const unsub = client.watchQuery(
      anyApi.chat.list,
      { room: "general" },
      (value) => updates.push(value),
      (err) => errors.push(err),
    );

    await flushMicrotasks();
    expect(MockWebSocket.instances).toHaveLength(1);
    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    await flushMicrotasks();

    const subMsg = ws1.sentJson().find((m: any) => m.type === "query_subscribe") as {
      type: string;
      subId: string;
      path: string;
      args: Record<string, unknown>;
    };
    expect(subMsg).toBeDefined();
    expect(subMsg.path).toBe("chat:list");
    expect(subMsg.args).toEqual({ room: "general" });

    ws1.simulateServerMessage({
      type: "query_data",
      subId: subMsg.subId,
      value: [{ id: "m1", text: "hello" }],
      version: 1,
    });
    expect(updates).toEqual([[{ id: "m1", text: "hello" }]]);

    // Server error dispatches DurangoLiveError to onError
    ws1.simulateServerMessage({
      type: "query_error",
      subId: subMsg.subId,
      code: "forbidden",
      message: "denied",
    });
    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(DurangoLiveError);
    expect((errors[0] as DurangoLiveError).code).toBe("forbidden");

    // Reconnect automatically re-subscribes active watchQuery
    ws1.simulateDrop();
    await new Promise((r) => setTimeout(r, 80));
    expect(MockWebSocket.instances.length).toBeGreaterThanOrEqual(2);
    const ws2 = MockWebSocket.instances[MockWebSocket.instances.length - 1]!;
    ws2.simulateOpen();
    await flushMicrotasks();
    const resubMsg = ws2.sentJson().find((m: any) => m.type === "query_subscribe") as {
      subId: string;
      path: string;
      args: Record<string, unknown>;
    };
    expect(resubMsg).toBeDefined();
    expect(resubMsg.subId).toBe(subMsg.subId);
    expect(resubMsg.path).toBe("chat:list");

    // Unsubscribe sends query_unsubscribe and ignores any late frames
    unsub();
    const unsubMsg = ws2.sentJson().find((m: any) => m.type === "query_unsubscribe") as {
      type: string;
      subId: string;
    };
    expect(unsubMsg).toEqual({ type: "query_unsubscribe", subId: subMsg.subId });
    ws2.simulateServerMessage({
      type: "query_data",
      subId: subMsg.subId,
      value: [{ id: "m2", text: "late" }],
      version: 2,
    });
    expect(updates).toHaveLength(1);

    client.disconnect();
  });
});

function makeUnsignedJwt(payload: Record<string, unknown>): string {
  const b64url = (obj: Record<string, unknown>) =>
    Buffer.from(JSON.stringify(obj), "utf8").toString("base64url");
  return `${b64url({ alg: "HS256", typ: "JWT" })}.${b64url(payload)}.sig`;
}

describe("Multiplexed WebSocket RPC (rpc_req / rpc_res)", () => {
  test('transport: "ws" sends rpc_req for query, queryWithMeta, mutation, action, supports concurrent pipelining, errors, and disconnect rejection', async () => {
    resetMocks();
    let fetchCalls = 0;
    const mockFetch: ClientFetchLike = async () => {
      fetchCalls += 1;
      return new Response(JSON.stringify({ value: "http" }), { status: 200 });
    };

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      hub: "room-7",
      shardKey: "org_42",
      transport: "ws",
      WebSocket: MockWebSocket,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      idleCloseMs: 25,
    });

    // Fire 4 concurrent RPCs before socket is even open
    const pQuery = client.query(anyApi.tasks.list, { room: "alpha" });
    const pMeta = client.queryWithMeta(anyApi.tasks.list, { room: "beta" });
    const pMut = client.mutation(anyApi.tasks.create, { title: "Ship v3" });
    const pAct = client.action(anyApi.ai.summarize, { id: "t1" });

    await flushMicrotasks();
    expect(MockWebSocket.instances).toHaveLength(1);
    const ws = MockWebSocket.instances[0]!;
    expect(ws.url).toBe("wss://api.andromedus.dev/v1/projects/acme/ws?hub=room-7&shardKey=org_42");
    expect(ws.sentJson()).toEqual([]); // Must wait until open

    ws.simulateOpen();
    await flushMicrotasks();

    const sent = ws.sentJson() as Array<{
      type: string;
      id: string;
      kind: string;
      path: string;
      args: Record<string, unknown>;
      withMeta?: boolean;
    }>;
    expect(sent).toHaveLength(4);
    expect(sent.map((m) => [m.type, m.kind, m.path, m.withMeta])).toEqual([
      ["rpc_req", "query", "tasks:list", undefined],
      ["rpc_req", "query", "tasks:list", true],
      ["rpc_req", "mutation", "tasks:create", undefined],
      ["rpc_req", "action", "ai:summarize", undefined],
    ]);
    expect(new Set(sent.map((m) => m.id)).size).toBe(4);
    expect(fetchCalls).toBe(0);

    // Respond OUT OF ORDER to prove true multiplexed pipelining
    ws.simulateServerMessage({ type: "rpc_res", id: sent[3]!.id, ok: true, value: { summary: "ok" } });
    ws.simulateServerMessage({ type: "rpc_res", id: sent[0]!.id, ok: true, value: [{ _id: "t1" }] });
    ws.simulateServerMessage({
      type: "rpc_res",
      id: sent[1]!.id,
      ok: true,
      value: [{ _id: "t2" }],
      tables: ["tasks"],
      tableSeq: { tasks: 9 },
    });
    ws.simulateServerMessage({ type: "rpc_res", id: sent[2]!.id, ok: true, value: { _id: "t3" } });

    const [rQuery, rMeta, rMut, rAct] = await Promise.all([pQuery, pMeta, pMut, pAct]);
    expect(rQuery).toEqual([{ _id: "t1" }]);
    expect(rMeta).toEqual({ value: [{ _id: "t2" }], tables: ["tasks"], tableSeq: { tasks: 9 } });
    expect(rMut).toEqual({ _id: "t3" });
    expect(rAct).toEqual({ summary: "ok" });

    // Socket should stay open across idleCloseMs for transport: "ws"
    await new Promise((r) => setTimeout(r, 45));
    expect(ws.readyState).toBe(1);

    // Server error / AppError propagation preserves code, status, message, and details
    const pErr = client.mutation(anyApi.tasks.create, { title: "dup" });
    await flushMicrotasks();
    const errReq = ws.sentJson().at(-1) as { id: string };
    ws.simulateServerMessage({
      type: "rpc_res",
      id: errReq.id,
      ok: false,
      code: "conflict",
      status: 409,
      message: "Duplicate title",
      details: { field: "title", appError: true },
    });
    try {
      await pErr;
      throw new Error("Expected conflict error");
    } catch (err) {
      expect(err).toBeInstanceOf(AndromedusError);
      const e = err as AndromedusError;
      expect(e.code).toBe("conflict");
      expect(e.status).toBe(409);
      expect(e.message).toBe("Duplicate title");
      expect(e.details).toEqual({ field: "title", appError: true });
    }

    // AbortSignal cancels in-flight WS RPC cleanly with "timeout"
    const ac = new AbortController();
    const pAborted = client.queryWithMeta(anyApi.tasks.list, { room: "gamma" }, { signal: ac.signal });
    await flushMicrotasks();
    const abortReq = ws.sentJson().at(-1) as { id: string };
    ac.abort();
    await expect(pAborted).rejects.toMatchObject({ code: "timeout" });
    // Late response for aborted RPC is safely ignored
    ws.simulateServerMessage({ type: "rpc_res", id: abortReq.id, ok: true, value: [] });

    // In-flight RPCs reject with "network" if WebSocket drops or disconnects
    const pDropped = client.query(anyApi.tasks.list, { room: "drop" });
    await flushMicrotasks();
    ws.simulateDrop();
    await expect(pDropped).rejects.toMatchObject({
      code: "network",
      message: "WebSocket closed while waiting for RPC response.",
    });

    client.disconnect();
  });

  test('transport: "ws" waits for message auth_ok and refreshes expired token in-band before sending rpc_req', async () => {
    resetMocks();
    const expiredJwt = makeUnsignedJwt({ sub: "u1", exp: Math.floor(Date.now() / 1000) - 60 });
    const freshJwt = makeUnsignedJwt({ sub: "u1", exp: Math.floor(Date.now() / 1000) + 3600 });
    let tokenIndex = 0;
    const tokens = [expiredJwt, freshJwt];

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      transport: "ws",
      authTransport: "message",
      getToken: async () => tokens[Math.min(tokenIndex++, tokens.length - 1)]!,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const p1 = client.query(anyApi.tasks.list, { room: "a" });
    await flushMicrotasks();
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    await flushMicrotasks();

    // Must send initial auth before any rpc_req
    expect(ws.sentJson()).toEqual([{ type: "auth", token: expiredJwt }]);

    // Complete initial auth -> expiredJwt triggers refresh + in-band auth with freshJwt before rpc_req
    ws.simulateServerMessage({
      type: "auth_ok",
      user: { id: "u1" },
      expiresAt: Date.now() - 1000,
    });
    await flushMicrotasks();

    expect(ws.sentJson()).toEqual([
      { type: "auth", token: expiredJwt },
      { type: "auth", token: freshJwt },
    ]);

    ws.simulateServerMessage({
      type: "auth_ok",
      user: { id: "u1" },
      expiresAt: Date.now() + 3_600_000,
    });
    await flushMicrotasks();

    const sent = ws.sentJson() as Array<{ type: string; id?: string; path?: string }>;
    expect(sent).toHaveLength(3);
    expect(sent[2]).toMatchObject({ type: "rpc_req", kind: "query", path: "tasks:list" });

    ws.simulateServerMessage({ type: "rpc_res", id: sent[2]!.id!, ok: true, value: ["ok"] });
    expect(await p1).toEqual(["ok"]);

    client.disconnect();
  });

  test('transport: "auto" uses HTTP when disconnected or without server rpc capability, and upgrades to WS rpc_req once hello advertises rpc: true', async () => {
    resetMocks();
    const httpPaths: string[] = [];
    const mockFetch: ClientFetchLike = async (_input, init) => {
      const body = JSON.parse(String(init?.body ?? "{}")) as { path: string };
      httpPaths.push(body.path);
      return new Response(JSON.stringify({ value: { via: "http", path: body.path }, tables: ["tasks"] }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    };

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: MockWebSocket,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    // 1. Disconnected -> uses HTTP fetch, zero WebSockets opened
    expect(await client.query(anyApi.tasks.list, {})).toEqual({ via: "http", path: "tasks:list" });
    expect(httpPaths).toEqual(["tasks:list"]);
    expect(MockWebSocket.instances).toHaveLength(0);

    // 2. Connect WS without hello.rpc -> stays on HTTP fetch (backwards-compatible with older servers)
    client.connect();
    await flushMicrotasks();
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    ws.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "acme",
      hub: "global",
      user: null,
      expiresAt: null,
    });

    expect(await client.mutation(anyApi.tasks.create, { title: "v1" })).toEqual({
      via: "http",
      path: "tasks:create",
    });
    expect(httpPaths).toEqual(["tasks:list", "tasks:create"]);
    expect(ws.sentJson()).toEqual([]);

    // 3. Server advertises rpc: true in hello -> automatically upgrades to WS rpc_req!
    ws.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "acme",
      hub: "global",
      user: null,
      expiresAt: null,
      rpc: true,
    } as ServerLiveMessage);

    const pWsQuery = client.query(anyApi.tasks.list, { room: "fast" });
    await flushMicrotasks();
    const rpcMsg = ws.sentJson().find((m: any) => m.type === "rpc_req") as {
      id: string;
      kind: string;
      path: string;
      args: Record<string, unknown>;
    };
    expect(rpcMsg).toMatchObject({
      type: "rpc_req",
      kind: "query",
      path: "tasks:list",
      args: { room: "fast" },
    });
    ws.simulateServerMessage({
      type: "rpc_res",
      id: rpcMsg.id,
      ok: true,
      value: { via: "ws" },
    });
    expect(await pWsQuery).toEqual({ via: "ws" });
    expect(httpPaths).toEqual(["tasks:list", "tasks:create"]);

    // 4. HTTP-only options (e.g. subscription) stay on HTTP even when WS rpc is active
    const metaSub = await client.queryWithMeta(anyApi.tasks.list, {}, { subscription: "sub_1" });
    expect(metaSub.value).toEqual({ via: "http", path: "tasks:list" });
    expect(httpPaths).toEqual(["tasks:list", "tasks:create", "tasks:list"]);

    // 5. Explicit transport: "http" never uses WS even when hello advertises rpc: true
    const httpOnly = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      transport: "http",
      WebSocket: MockWebSocket,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });
    httpOnly.connect();
    await flushMicrotasks();
    const wsHttp = MockWebSocket.instances[1]!;
    wsHttp.simulateOpen();
    wsHttp.simulateServerMessage({
      type: "hello",
      connId: "c2",
      project: "acme",
      hub: "global",
      user: null,
      expiresAt: null,
      rpc: true,
    } as ServerLiveMessage);
    expect(await httpOnly.query(anyApi.tasks.list, {})).toEqual({ via: "http", path: "tasks:list" });
    expect(wsHttp.sentJson()).toEqual([]);

    client.disconnect();
    httpOnly.disconnect();
  });
});

describe("Client-side query_delta reactive applier", () => {
  test("applies upsert with desc top-N eviction, in-place update, and delete on projected rows with zero leaked internal fields", async () => {
    resetMocks();
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const snapshots: Array<Array<Record<string, unknown>>> = [];
    const unsub = client.watchQuery(anyApi.chat.recent, { room: "alpha" }, (val) => {
      snapshots.push(val as Array<Record<string, unknown>>);
    });
    await flushMicrotasks();
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    await flushMicrotasks();

    const subId = (ws.sentJson()[0] as { subId: string }).subId;

    // 1. Initial projected query_data (note: no _id field on projected rows)
    const row20 = { room: "alpha", seq: 20, body: "msg-20" };
    const row19 = { room: "alpha", seq: 19, body: "msg-19" };
    const row18 = { room: "alpha", seq: 18, body: "msg-18" };
    ws.simulateServerMessage({
      type: "query_data",
      subId,
      version: 1,
      value: [row20, row19, row18],
    });
    expect(snapshots).toHaveLength(1);
    const initialRow20Ref = snapshots[0]![0];
    expect(initialRow20Ref).toEqual(row20);

    // 2. Delta upsert inserts seq: 21 at top of desc limit-3 list and evicts seq: 18
    ws.simulateServerMessage({
      type: "query_delta",
      subId,
      version: 2,
      order: { field: "seq", dir: "desc" },
      limit: 3,
      ops: [
        {
          op: "upsert",
          id: "m21",
          sortKey: 21,
          row: { room: "alpha", seq: 21, body: "msg-21" },
        },
      ],
    });
    expect(snapshots).toHaveLength(2);
    expect(snapshots[1]![1]).toBe(initialRow20Ref); // preserves exact object reference for untouched rows
    expect(snapshots[1]).toEqual([
      { room: "alpha", seq: 21, body: "msg-21" },
      { room: "alpha", seq: 20, body: "msg-20" },
      { room: "alpha", seq: 19, body: "msg-19" },
    ]);
    // Guarantee zero leaked internal fields (_id / sortKey)
    for (const r of snapshots[1]!) {
      expect(Object.keys(r).sort()).toEqual(["body", "room", "seq"]);
      expect("_id" in r).toBe(false);
      expect("sortKey" in r).toBe(false);
    }

    // 3. In-place update by id: "m21" updates row without duplicating
    ws.simulateServerMessage({
      type: "query_delta",
      subId,
      version: 3,
      order: { field: "seq", dir: "desc" },
      limit: 3,
      ops: [
        {
          op: "upsert",
          id: "m21",
          sortKey: 21,
          row: { room: "alpha", seq: 21, body: "msg-21-edited" },
        },
      ],
    });
    expect(snapshots[2]).toEqual([
      { room: "alpha", seq: 21, body: "msg-21-edited" },
      { room: "alpha", seq: 20, body: "msg-20" },
      { room: "alpha", seq: 19, body: "msg-19" },
    ]);

    // 4. Delete by id: "m21" removes the row cleanly
    ws.simulateServerMessage({
      type: "query_delta",
      subId,
      version: 4,
      order: { field: "seq", dir: "desc" },
      limit: 3,
      ops: [{ op: "delete", id: "m21" }],
    });
    expect(snapshots[3]).toEqual([
      { room: "alpha", seq: 20, body: "msg-20" },
      { room: "alpha", seq: 19, body: "msg-19" },
    ]);

    unsub();
    client.disconnect();
  });

  test("handles asc ordering (with SQLite null-first sortKey), _id matching, and resync fallback when delta arrives before initial snapshot", async () => {
    resetMocks();
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const snapshots: unknown[] = [];
    const unsub = client.watchQuery(anyApi.tasks.list, { board: "b1" }, (val) => {
      snapshots.push(val);
    });
    await flushMicrotasks();
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    await flushMicrotasks();

    const subId = (ws.sentJson()[0] as { subId: string }).subId;
    expect(ws.sentJson()).toHaveLength(1);

    // 1. Delta arrives BEFORE initial query_data -> triggers query_subscribe resync, no onUpdate
    ws.simulateServerMessage({
      type: "query_delta",
      subId,
      version: 2,
      order: { field: "rank", dir: "asc" },
      ops: [{ op: "upsert", id: "t1", sortKey: 1, row: { _id: "t1", rank: 1 } }],
    });
    expect(snapshots).toHaveLength(0);
    expect(ws.sentJson()).toEqual([
      { type: "query_subscribe", subId, path: "tasks:list", args: { board: "b1" } },
      { type: "query_subscribe", subId, path: "tasks:list", args: { board: "b1" } },
    ]);

    // 2. Initial query_data with _id fields arrives (SQLite ASC order: NULL first)
    ws.simulateServerMessage({
      type: "query_data",
      subId,
      version: 3,
      value: [
        { _id: "t3", rank: null, title: "Unranked" },
        { _id: "t2", rank: 20, title: "Second" },
      ],
    });

    // 3. Delta with asc ordering: keeps null first (SQLite ASC), inserts rank 5 before updated rank 10
    ws.simulateServerMessage({
      type: "query_delta",
      subId,
      version: 4,
      order: { field: "rank", dir: "asc" },
      ops: [
        { op: "upsert", id: "t1", sortKey: 5, row: { _id: "t1", rank: 5, title: "First" } },
        { op: "upsert", id: "t2", sortKey: 10, row: { _id: "t2", rank: 10, title: "Second Updated" } },
      ],
    });
    expect(snapshots[1]).toEqual([
      { _id: "t3", rank: null, title: "Unranked" },
      { _id: "t1", rank: 5, title: "First" },
      { _id: "t2", rank: 10, title: "Second Updated" },
    ]);

    // 4. Delete t2 via _id match
    ws.simulateServerMessage({
      type: "query_delta",
      subId,
      version: 5,
      order: { field: "rank", dir: "asc" },
      ops: [{ op: "delete", id: "t2" }],
    });
    expect(snapshots[2]).toEqual([
      { _id: "t3", rank: null, title: "Unranked" },
      { _id: "t1", rank: 5, title: "First" },
    ]);

    unsub();
    client.disconnect();
  });
});

describe("Track 5 hardening: AppError parity, WS RPC timeout, WS auth errors & sign-out reconnect", () => {
  test("normalizes AppError payloads identically across HTTP (flat, canonical, wrapped), WS rpc_res, and watchQuery query_error", async () => {
    resetMocks();
    const expected = {
      code: "forbidden" as const,
      status: 403,
      message: "Custom room policy denied",
      details: { data: { reason: "custom_policy", field: "room" } },
    };

    const httpPayloads = [
      // Hosted runtime flat HTTP wire format (`hub-core.ts`)
      { error: "forbidden", message: expected.message, data: expected.details.data, traceId: "tr_1" },
      // Dev-server flat HTTP wire format (`dev-server.ts`)
      { error: "forbidden", message: expected.message, details: expected.details },
      // Canonical HTTP wire format
      { code: "forbidden", message: expected.message, details: expected.details },
      // Wrapped HTTP wire format `{ error: { code, message, details } }`
      { error: { code: "forbidden", message: expected.message, details: expected.details } },
    ];

    for (const body of httpPayloads) {
      const httpClient = createAndromedusClient({
        url: "https://api.andromedus.dev",
        project: "acme",
        transport: "http",
        fetch: async () =>
          new Response(JSON.stringify(body), {
            status: 403,
            headers: { "content-type": "application/json" },
          }),
        lifecycle: { subscribe: () => () => {} },
      });
      try {
        await httpClient.query(anyApi.chat.boom, {});
        throw new Error("Expected HTTP query to fail");
      } catch (err) {
        expect(err).toBeInstanceOf(AndromedusError);
        const e = err as AndromedusError;
        expect(e.code).toBe(expected.code);
        expect(e.status).toBe(expected.status);
        expect(e.message).toBe(expected.message);
        expect(e.details).toEqual(expected.details);
      }
    }

    // WS rpc_res + watchQuery query_error
    const wsClient = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      transport: "ws",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const pRpc = wsClient.query(anyApi.chat.boom, {});
    const watchErrors: AndromedusError[] = [];
    const unsub = wsClient.watchQuery(
      anyApi.chat.boom,
      {},
      () => {},
      (err) => watchErrors.push(err),
    );
    await flushMicrotasks();
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    await flushMicrotasks();

    const sent = ws.sentJson() as Array<{ type: string; id?: string; subId?: string }>;
    const rpcReq = sent.find((m) => m.type === "rpc_req")!;
    const subReq = sent.find((m) => m.type === "query_subscribe")!;

    ws.simulateServerMessage({
      type: "rpc_res",
      id: rpcReq.id!,
      ok: false,
      code: "forbidden",
      status: 403,
      message: expected.message,
      details: expected.details,
    });
    ws.simulateServerMessage({
      type: "query_error",
      subId: subReq.subId!,
      code: "forbidden",
      status: 403,
      message: expected.message,
      details: expected.details,
    });

    try {
      await pRpc;
      throw new Error("Expected WS rpc_res to fail");
    } catch (err) {
      expect(err).toBeInstanceOf(AndromedusError);
      const e = err as AndromedusError;
      expect(e.code).toBe(expected.code);
      expect(e.status).toBe(expected.status);
      expect(e.message).toBe(expected.message);
      expect(e.details).toEqual(expected.details);
    }

    expect(watchErrors).toHaveLength(1);
    expect(watchErrors[0]!.code).toBe(expected.code);
    expect(watchErrors[0]!.status).toBe(expected.status);
    expect(watchErrors[0]!.message).toBe(expected.message);
    expect(watchErrors[0]!.details).toEqual(expected.details);

    unsub();
    wsClient.disconnect();
  });

  test("enforces rpcTimeoutMs on non-responsive WS RPCs and stalled socket connects", async () => {
    resetMocks();
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      transport: "ws",
      rpcTimeoutMs: 40,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    // 1. Stalled before socket ever opens
    const stalledConnect = client.query(anyApi.tasks.list, { room: "stalled" });
    await expect(stalledConnect).rejects.toMatchObject({
      code: "timeout",
      status: 408,
    });

    // 2. Socket opens, rpc_req is sent, but server never replies
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    await flushMicrotasks();

    const stalledRpc = client.mutation(anyApi.tasks.create, { title: "never-replied" });
    await expect(stalledRpc).rejects.toMatchObject({
      code: "timeout",
      status: 408,
    });

    // Late response after timeout is safely ignored
    const sent = ws.sentJson() as Array<{ type: string; id?: string }>;
    const rpcReq = sent.find((m) => m.type === "rpc_req")!;
    ws.simulateServerMessage({ type: "rpc_res", id: rpcReq.id!, ok: true, value: { ok: true } });

    client.disconnect();
  });

  test("classifies expired/invalid JWT WebSocket failures as unauthorized instead of network", async () => {
    resetMocks();

    // Case 1: Close code 4001 / 4401 on an open or connecting socket
    for (const closeCode of [4001, 4401]) {
      resetMocks();
      const errors: AndromedusError[] = [];
      const client = createAndromedusClient({
        url: "https://api.andromedus.dev",
        project: "acme",
        transport: "ws",
        token: makeUnsignedJwt({ sub: "u1", exp: Math.floor(Date.now() / 1000) + 60 }),
        WebSocket: MockWebSocket,
        lifecycle: { subscribe: () => () => {} },
        pingIntervalMs: 0,
      });
      client.onError((e) => errors.push(e));

      const pRpc = client.query(anyApi.tasks.list, {});
      await flushMicrotasks();
      const ws = MockWebSocket.instances[0]!;
      ws.simulateOpen();
      ws.simulateServerMessage({
        type: "hello",
        connId: "c1",
        project: "acme",
        hub: "global",
        user: { id: "u1" },
        expiresAt: Date.now() + 60_000,
        rpc: true,
      });
      await flushMicrotasks();
      expect(client.getAuthState().authenticated).toBe(true);

      const beforeClose = client.getDirectScope();
      ws.simulateDrop(closeCode, "Token expired");
      expect(client.getDirectScope()).not.toBe(beforeClose);
      await expect(pRpc).rejects.toMatchObject({
        code: "unauthorized",
        status: 401,
      });
      expect(errors).toHaveLength(1);
      expect(errors[0]!.code).toBe("unauthorized");
      expect(client.getAuthState().authenticated).toBe(false);
      client.disconnect();
    }

    // Case 2: HTTP 401 upgrade rejection surfaced via error event before close(1006)
    resetMocks();
    const upgradeErrors: AndromedusError[] = [];
    const client401 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      transport: "ws",
      token: "invalid-token",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });
    client401.onError((e) => upgradeErrors.push(e));
    const p401 = client401.query(anyApi.tasks.list, {});
    await flushMicrotasks();
    const ws401 = MockWebSocket.instances[0]!;
    ws401.simulateError({ message: "Unexpected server response: 401" });
    ws401.simulateDrop(1006, "");
    await expect(p401).rejects.toMatchObject({ code: "unauthorized", status: 401 });
    expect(upgradeErrors).toHaveLength(1);
    expect(upgradeErrors[0]!.code).toBe("unauthorized");
    client401.disconnect();

    // Case 3: Opaque browser pre-open close(1006) when upgrade JWT is already expired
    resetMocks();
    const expiredErrors: AndromedusError[] = [];
    const expiredJwt = makeUnsignedJwt({ sub: "u1", exp: Math.floor(Date.now() / 1000) - 30 });
    const clientExp = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      transport: "ws",
      token: expiredJwt,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });
    clientExp.onError((e) => expiredErrors.push(e));
    const pExp = clientExp.query(anyApi.tasks.list, {});
    await flushMicrotasks();
    const wsExp = MockWebSocket.instances[0]!;
    wsExp.simulateDrop(1006, "");
    await expect(pExp).rejects.toMatchObject({ code: "unauthorized", status: 401 });
    expect(expiredErrors).toHaveLength(1);
    expect(expiredErrors[0]!.code).toBe("unauthorized");
    clientExp.disconnect();
  });

  test("sign-out (getToken() => null) tears down and reconnects an open WS so subsequent RPCs run anonymously", async () => {
    resetMocks();
    const validJwt = makeUnsignedJwt({ sub: "u_alice", exp: Math.floor(Date.now() / 1000) + 3600 });
    let activeToken: string | null = validJwt;

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      transport: "ws",
      getToken: async () => activeToken,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    // 1. Authenticated RPC on WS #1
    const p1 = client.query(anyApi.profile.me, {});
    await flushMicrotasks();
    expect(MockWebSocket.instances).toHaveLength(1);
    const ws1 = MockWebSocket.instances[0]!;
    expect(ws1.protocols).toContain(`${WS_SUBPROTOCOL_AUTH_PREFIX}${validJwt}`);

    ws1.simulateOpen();
    ws1.simulateServerMessage({
      type: "hello",
      connId: "c_alice",
      project: "acme",
      hub: "global",
      user: { id: "u_alice" },
      expiresAt: Date.now() + 3_600_000,
      rpc: true,
    });
    await flushMicrotasks();
    const req1 = ws1.sentJson().find((m: any) => m.type === "rpc_req") as { id: string };
    ws1.simulateServerMessage({ type: "rpc_res", id: req1.id, ok: true, value: { user: "u_alice" } });
    expect(await p1).toEqual({ user: "u_alice" });
    expect(client.getAuthState().authenticated).toBe(true);

    // 2. User signs out -> getToken() now returns null while WS #1 is still open
    activeToken = null;

    // 3. Subsequent RPC MUST tear down WS #1 and open a fresh anonymous WS #2!
    const p2 = client.query(anyApi.profile.me, {});
    await flushMicrotasks(10);

    expect(ws1.readyState).toBe(3); // Old authenticated socket was immediately closed!
    expect(ws1.sentJson().filter((m: any) => m.type === "rpc_req")).toHaveLength(1); // Never sent on old socket!
    expect(client.getAuthState().authenticated).toBe(false);
    expect(client.getAuthState().user).toBeNull();

    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1]!;
    expect(ws2.protocols).toEqual([WS_SUBPROTOCOL_V1]); // No auth subprotocol!

    ws2.simulateOpen();
    ws2.simulateServerMessage({
      type: "hello",
      connId: "c_anon",
      project: "acme",
      hub: "global",
      user: null,
      expiresAt: null,
      rpc: true,
    });
    await flushMicrotasks();

    const req2 = ws2.sentJson().find((m: any) => m.type === "rpc_req") as { id: string; path: string };
    expect(req2).toMatchObject({ type: "rpc_req", path: "profile:me" });
    ws2.simulateServerMessage({ type: "rpc_res", id: req2.id, ok: true, value: { user: null } });
    expect(await p2).toEqual({ user: null });

    // 4. Sign back in and verify refreshAuth() -> sign-out via refreshAuth() also tears down WS #2
    activeToken = validJwt;
    const p3 = client.query(anyApi.profile.me, {});
    await flushMicrotasks();
    expect(ws2.sentJson().at(-1)).toEqual({ type: "auth", token: validJwt });
    ws2.simulateServerMessage({
      type: "auth_ok",
      user: { id: "u_alice" },
      expiresAt: Date.now() + 3_600_000,
    });
    await flushMicrotasks();
    const req3 = ws2.sentJson().at(-1) as { id: string };
    ws2.simulateServerMessage({ type: "rpc_res", id: req3.id, ok: true, value: { user: "u_alice" } });
    expect(await p3).toEqual({ user: "u_alice" });

    activeToken = null;
    await client.refreshAuth();
    await flushMicrotasks(10);
    expect(ws2.readyState).toBe(3);
    expect(MockWebSocket.instances).toHaveLength(3);
    expect(MockWebSocket.instances[2]!.protocols).toEqual([WS_SUBPROTOCOL_V1]);

    client.disconnect();
  });

  test("delivers ephemeral events with seq: 0 without dropping or altering topicSeq replay cursor", async () => {
    resetMocks();
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const events: LiveEventMessage[] = [];
    const unsub = client.subscribe("stream:1", { onEvent: (ev) => events.push(ev) });
    await flushMicrotasks();

    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    ws.simulateServerMessage({ type: "subscribed", topic: "stream:1", seq: 0, peers: [] });

    // Ephemeral events with seq: 0 before any durable event must be delivered
    ws.simulateServerMessage({
      type: "event",
      topic: "stream:1",
      seq: 0,
      kind: "ephemeral",
      event: "chunk",
      payload: { n: 1 },
      ts: 100,
    });
    ws.simulateServerMessage({
      type: "event",
      topic: "stream:1",
      seq: 0,
      kind: "ephemeral",
      event: "chunk",
      payload: { n: 2 },
      ts: 101,
    });
    // Durable event advances topicSeq to 5
    ws.simulateServerMessage({
      type: "event",
      topic: "stream:1",
      seq: 5,
      kind: "delta",
      event: "saved",
      payload: { ok: true },
      ts: 102,
    });
    // Subsequent ephemeral event (seq: 0 < 5) must STILL be delivered and keep topicSeq === 5
    ws.simulateServerMessage({
      type: "event",
      topic: "stream:1",
      seq: 0,
      kind: "ephemeral",
      event: "chunk",
      payload: { n: 3 },
      ts: 103,
    });

    expect(events.map((e) => ({ kind: e.kind, seq: e.seq, event: e.event, payload: e.payload }))).toEqual([
      { kind: "ephemeral", seq: 0, event: "chunk", payload: { n: 1 } },
      { kind: "ephemeral", seq: 0, event: "chunk", payload: { n: 2 } },
      { kind: "delta", seq: 5, event: "saved", payload: { ok: true } },
      { kind: "ephemeral", seq: 0, event: "chunk", payload: { n: 3 } },
    ]);
    expect(client.getTopicSeq("stream:1")).toBe(5);

    unsub();
    client.disconnect();
  });

  test("supports custom wsPath in buildLiveWebSocketUrl and AndromedusClient", async () => {
    resetMocks();
    expect(
      buildLiveWebSocketUrl({
        url: "https://api.andromedus.dev",
        wsPath: "/v1/internal/projects/my-app/ws",
        hub: "shard-2",
      }),
    ).toBe("wss://api.andromedus.dev/v1/internal/projects/my-app/ws?hub=shard-2");

    expect(
      buildLiveWebSocketUrl({
        url: "https://gateway.example.com/v1/projects/old",
        wsPath: "custom/gateway/ws?mode=obs",
        shardKey: "room-42",
      }),
    ).toBe("wss://gateway.example.com/custom/gateway/ws?mode=obs&shardKey=room-42");

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      wsPath: "/v1/internal/projects/my-app/ws",
      hub: "shard-1",
      token: "console-jwt-1",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    client.connect();
    await flushMicrotasks();

    expect(MockWebSocket.instances).toHaveLength(1);
    expect(MockWebSocket.instances[0]!.url).toBe(
      "wss://api.andromedus.dev/v1/internal/projects/my-app/ws?hub=shard-1",
    );
    expect(MockWebSocket.instances[0]!.protocols).toEqual([
      WS_SUBPROTOCOL_V1,
      `${WS_SUBPROTOCOL_AUTH_PREFIX}console-jwt-1`,
    ]);

    client.disconnect();
  });

  test("tokenRotation reconnect-overlap swaps seamlessly after subscribed ACKs without sending in-band auth", async () => {
    resetMocks();
    let tokenCounter = 1;
    const closeEvents: Array<{ code: number; reason: string }> = [];
    const statuses: LiveConnectionStatus[] = [];

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      wsPath: "/v1/internal/projects/acme/ws",
      tokenRotation: "reconnect-overlap",
      getToken: async () => `jwt-overlap-${tokenCounter++}`,
      onClose: (ev) => {
        closeEvents.push(ev);
      },
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });
    client.onStatus((s) => statuses.push(s));

    const eventsA: LiveEventMessage[] = [];
    const eventsB: LiveEventMessage[] = [];
    const unsubA = client.subscribe("room:a", { onEvent: (e) => eventsA.push(e) });
    const unsubB = client.subscribe("room:b", { onEvent: (e) => eventsB.push(e) });
    await flushMicrotasks();

    expect(MockWebSocket.instances).toHaveLength(1);
    const ws1 = MockWebSocket.instances[0]!;
    expect(ws1.protocols).toEqual([WS_SUBPROTOCOL_V1, `${WS_SUBPROTOCOL_AUTH_PREFIX}jwt-overlap-1`]);
    ws1.simulateOpen();
    ws1.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: Date.now() + 300_000,
    });
    ws1.simulateServerMessage({ type: "subscribed", topic: "room:a", seq: 4, peers: [] });
    ws1.simulateServerMessage({ type: "subscribed", topic: "room:b", seq: 9, peers: [] });
    ws1.simulateServerMessage({
      type: "event",
      topic: "room:a",
      seq: 5,
      kind: "delta",
      event: "msg",
      payload: { n: 1 },
      ts: 100,
    });
    expect(client.getTopicSeq("room:a")).toBe(5);
    expect(client.getTopicSeq("room:b")).toBe(9);

    // Trigger overlap token refresh via refreshAuth()
    const rotatePromise = client.refreshAuth();
    await flushMicrotasks();

    // New socket opened with fresh token; old socket is STILL open and no in-band auth was sent
    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1]!;
    expect(ws2.protocols).toEqual([WS_SUBPROTOCOL_V1, `${WS_SUBPROTOCOL_AUTH_PREFIX}jwt-overlap-2`]);
    expect(ws1.closedWith).toBeNull();
    expect(ws1.sentJson().some((m: any) => m.type === "auth")).toBe(false);

    // Open ws2: subscribes all active topics passing latest `since` cursors
    ws2.simulateOpen();
    expect(ws2.sentJson()).toEqual([
      { type: "subscribe", topic: "room:a", since: 5 },
      { type: "subscribe", topic: "room:b", since: 9 },
    ]);
    expect(ws2.sentJson().some((m: any) => m.type === "auth")).toBe(false);

    // Partial ACK: old socket must STILL stay open until ALL topics are acked
    ws2.simulateServerMessage({
      type: "hello",
      connId: "c2",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: Date.now() + 600_000,
    });
    ws2.simulateServerMessage({ type: "subscribed", topic: "room:a", seq: 5, peers: [] });
    expect(ws1.closedWith).toBeNull();

    // Buffer an event on ws2 before final ACK
    ws2.simulateServerMessage({
      type: "event",
      topic: "room:a",
      seq: 6,
      kind: "delta",
      event: "msg",
      payload: { n: 2 },
      ts: 101,
    });

    // Final ACK completes swap seamlessly and closes ws1
    ws2.simulateServerMessage({ type: "subscribed", topic: "room:b", seq: 9, peers: [] });
    const nextAuth = await rotatePromise;

    expect(nextAuth.authenticated).toBe(true);
    expect(ws1.closedWith).toEqual({ code: 1000, reason: "token_rotated" });
    // Seamless swap did NOT trigger onClose or drop to reconnecting
    expect(closeEvents).toEqual([]);
    expect(statuses).not.toContain("reconnecting");
    expect(client.getStatus()).toBe("connected");
    // Buffered event delivered once, and subsequent events on ws2 work
    expect(eventsA.map((e) => e.payload)).toEqual([{ n: 1 }, { n: 2 }]);
    ws2.simulateServerMessage({
      type: "event",
      topic: "room:b",
      seq: 10,
      kind: "delta",
      event: "ping",
      payload: { ok: true },
      ts: 102,
    });
    expect(eventsB.map((e) => e.payload)).toEqual([{ ok: true }]);

    // If a subsequent pending overlap socket fails before swap, active ws2 stays open
    const failedRotate = client.setToken("jwt-overlap-bad");
    await flushMicrotasks();
    expect(MockWebSocket.instances).toHaveLength(3);
    const ws3 = MockWebSocket.instances[2]!;
    ws3.simulateDrop(4001, "token_invalid");
    await expect(failedRotate).rejects.toMatchObject({ code: "unauthorized" });
    expect(ws2.closedWith).toBeNull();
    expect(client.getStatus()).toBe("connected");

    unsubA();
    unsubB();
    client.disconnect();
  });

  test("onClose can return 'stop' to halt retries on authoritative close codes and 'retry' to reconnect", async () => {
    resetMocks();
    const seen: Array<{ code: number; reason: string }> = [];
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      baseBackoffMs: 10,
      maxBackoffMs: 20,
      onClose: (event) => {
        seen.push(event);
        if (event.code === 4001) return "stop";
        return "retry";
      },
    });

    const unsub = client.subscribe("chat:1", { onEvent: () => {} });
    await flushMicrotasks();

    // 1. Transient close (1006) -> onClose returns "retry" -> schedules reconnect
    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    ws1.simulateDrop(1006, "network_lost");
    expect(seen).toEqual([{ code: 1006, reason: "network_lost" }]);
    expect(client.getStatus()).toBe("reconnecting");

    await new Promise((r) => setTimeout(r, 40));
    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    expect(client.getStatus()).toBe("connected");

    // 2. Authoritative close (4001) -> onClose returns "stop" -> stops retrying, status becomes "idle"
    ws2.simulateDrop(4001, "scope_revoked");
    expect(seen).toEqual([
      { code: 1006, reason: "network_lost" },
      { code: 4001, reason: "scope_revoked" },
    ]);
    expect(client.getStatus()).toBe("idle");

    await new Promise((r) => setTimeout(r, 40));
    expect(MockWebSocket.instances).toHaveLength(2);

    // 3. Explicit connect() resumes connecting cleanly; manual disconnect() does not invoke onClose
    client.connect();
    await flushMicrotasks();
    expect(MockWebSocket.instances).toHaveLength(3);
    const ws3 = MockWebSocket.instances[2]!;
    ws3.simulateOpen();
    client.disconnect();
    expect(seen).toHaveLength(2);

    unsub();
  });
});

describe("AndromedusClient 0.10.3 convergence fixes & hooks", () => {
  test("preserves topicSeq across reconnect with same-sub JWT, guards non-finite seq, and clears on sub change or clearTopicCursors()", async () => {
    resetMocks();
    const jwtAlice1 = makeUnsignedJwt({ sub: "u_alice", exp: Math.floor(Date.now() / 1000) + 60, jti: "1" });
    const jwtAlice2 = makeUnsignedJwt({ sub: "u_alice", exp: Math.floor(Date.now() / 1000) + 120, jti: "2" });
    const jwtBob = makeUnsignedJwt({ sub: "u_bob", exp: Math.floor(Date.now() / 1000) + 180, jti: "3" });
    let nextToken = jwtAlice1;

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      getToken: async () => nextToken,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      baseBackoffMs: 10,
      maxBackoffMs: 20,
      pingIntervalMs: 0,
    });

    const events: LiveEventMessage[] = [];
    const unsub = client.subscribe("chat:1", { onEvent: (e) => events.push(e) });
    await flushMicrotasks();

    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    ws1.simulateServerMessage({ type: "subscribed", topic: "chat:1", seq: 10, peers: [] });
    ws1.simulateServerMessage({
      type: "event",
      topic: "chat:1",
      seq: 12,
      kind: "delta",
      event: "msg",
      payload: { id: "m1" },
      ts: 100,
    });
    expect(client.getTopicSeq("chat:1")).toBe(12);

    // Non-finite / undefined seq frames must NEVER corrupt topicSeq
    ws1.simulateServerMessage({ type: "subscribed", topic: "chat:1", seq: undefined as unknown as number, peers: [] });
    ws1.simulateServerMessage({
      type: "event",
      topic: "chat:1",
      seq: undefined as unknown as number,
      kind: "delta",
      event: "legacy",
      payload: { id: "m_legacy" },
      ts: 101,
    });
    ws1.simulateServerMessage({ type: "resync", topic: "chat:1", seq: Number.NaN });
    expect(client.getTopicSeq("chat:1")).toBe(12);
    expect(events).toHaveLength(2);

    // Reconnect with fresh same-sub JWT preserves topicSeq and sends `since: 12`
    nextToken = jwtAlice2;
    ws1.simulateDrop(1006, "network");
    await new Promise((r) => setTimeout(r, 40));
    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    expect(client.getTopicSeq("chat:1")).toBe(12);
    expect(ws2.sentJson()).toEqual([{ type: "subscribe", topic: "chat:1", since: 12 }]);

    // Explicit clearTopicCursors() wipes topicSeq so reconnect subscribes without `since`
    client.clearTopicCursors();
    expect(client.getTopicSeq("chat:1")).toBeUndefined();
    ws2.simulateServerMessage({ type: "subscribed", topic: "chat:1", seq: 20, peers: [] });
    expect(client.getTopicSeq("chat:1")).toBe(20);

    // Switching to a different JWT `sub` clears topicSeq on reconnect
    nextToken = jwtBob;
    ws2.simulateDrop(1006, "network");
    await new Promise((r) => setTimeout(r, 40));
    expect(MockWebSocket.instances).toHaveLength(3);
    const ws3 = MockWebSocket.instances[2]!;
    ws3.simulateOpen();
    expect(client.getTopicSeq("chat:1")).toBeUndefined();
    expect(ws3.sentJson()).toEqual([{ type: "subscribe", topic: "chat:1" }]);

    unsub();
    client.disconnect();
  });

  test("getToken error + disconnect() in onError does not schedule reconnect, and AbortSignal aborts on disconnect/dispose/offline", async () => {
    resetMocks();
    // 1. getToken rejects and onError calls disconnect() -> must NOT schedule reconnect
    let tokenCalls = 0;
    const client1 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      getToken: async () => {
        tokenCalls += 1;
        throw new Error("auth_service_down");
      },
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      baseBackoffMs: 10,
      maxBackoffMs: 20,
      pingIntervalMs: 0,
    });
    client1.onError(() => {
      client1.disconnect();
    });
    client1.connect();
    await flushMicrotasks();
    expect(tokenCalls).toBe(1);
    expect(client1.getStatus()).toBe("idle");
    await new Promise((r) => setTimeout(r, 50));
    expect(tokenCalls).toBe(1);
    expect(MockWebSocket.instances).toHaveLength(0);

    // 2. AbortSignal passed to getToken is aborted on disconnect() and dispose()
    const signals: AbortSignal[] = [];
    const client2 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      getToken: (signal) => {
        if (signal) signals.push(signal);
        return new Promise<string | null>(() => {});
      },
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });
    client2.connect();
    await flushMicrotasks();
    expect(signals).toHaveLength(1);
    expect(signals[0]!.aborted).toBe(false);
    client2.disconnect();
    expect(signals[0]!.aborted).toBe(true);

    client2.connect();
    await flushMicrotasks();
    expect(signals).toHaveLength(2);
    expect(signals[1]!.aborted).toBe(false);
    client2.dispose();
    expect(signals[1]!.aborted).toBe(true);

    // 3. disconnectOnOffline aborts in-flight getToken on offline
    let offlineCb: (() => void) | undefined;
    let onlineCb: (() => void) | undefined;
    const offlineSignals: AbortSignal[] = [];
    const client3 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      disconnectOnOffline: true,
      getToken: (signal) => {
        if (signal) offlineSignals.push(signal);
        return new Promise<string | null>(() => {});
      },
      WebSocket: MockWebSocket,
      lifecycle: {
        subscribe: (h) => {
          offlineCb = h.onOffline;
          onlineCb = h.onOnline;
          return () => {};
        },
      },
      pingIntervalMs: 0,
    });
    client3.connect();
    await flushMicrotasks();
    expect(offlineSignals).toHaveLength(1);
    expect(offlineSignals[0]!.aborted).toBe(false);
    offlineCb?.();
    expect(offlineSignals[0]!.aborted).toBe(true);
    expect(client3.getStatus()).toBe("reconnecting");
    onlineCb?.();
    await flushMicrotasks();
    expect(offlineSignals).toHaveLength(2);
    client3.disconnect();
  });

  test("primary loss during rotation cancels the pending socket and replays from the last delivered cursor", async () => {
    resetMocks();
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      token: "tok-1",
      tokenRotation: "reconnect-overlap",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      waitForHello: true,
      pingIntervalMs: 0,
      baseBackoffMs: 10,
      maxBackoffMs: 20,
    });
    const topic = "chat:1";
    const hello = (socket: MockWebSocket) => {
      socket.simulateOpen();
      socket.simulateServerMessage({
        type: "hello", project: "acme", hub: "global", connId: "c1",
        user: { id: "u1" }, expiresAt: Date.now() + 60_000,
      });
    };
    try {
      client.subscribe(topic, { onEvent: () => {} });
      await flushMicrotasks();
      const primary = MockWebSocket.instances[0]!;
      hello(primary);
      primary.simulateServerMessage({ type: "subscribed", topic, seq: 10, peers: [] });
      const rotation = client.setToken("tok-2").then(() => "swapped", () => "aborted");
      await flushMicrotasks();
      const pending = MockWebSocket.instances[1]!;
      hello(pending);
      primary.simulateDrop();
      pending.simulateServerMessage({ type: "subscribed", topic, seq: 11, peers: [] });
      expect(await rotation).toBe("aborted");
      expect(pending.readyState).toBe(3);
      expect(client.getTopicSeq(topic)).toBe(10);
      await new Promise(resolve => setTimeout(resolve, 40));
      expect(MockWebSocket.instances).toHaveLength(3);
      const replacement = MockWebSocket.instances[2]!;
      hello(replacement);
      expect(replacement.sentJson()).toEqual([{ type: "subscribe", topic, since: 10 }]);
    } finally {
      client.dispose();
    }
  });

  test("rotateTokenWithOverlap rejects topic error frames and forwards pending 4001 close to onClose({ pending: true })", async () => {
    resetMocks();
    const closeEvents: Array<{ code: number; reason: string; pending?: boolean }> = [];
    let stopOn4001 = false;

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      token: "tok-1",
      tokenRotation: "reconnect-overlap",
      onClose: (ev) => {
        closeEvents.push(ev);
        if (stopOn4001 && ev.code === 4001) return "stop";
      },
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      baseBackoffMs: 10,
      maxBackoffMs: 20,
    });

    const unsub = client.subscribe("room:secret", { onEvent: () => {} });
    await flushMicrotasks();

    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    ws1.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: Date.now() + 60_000,
    });
    ws1.simulateServerMessage({ type: "subscribed", topic: "room:secret", seq: 5, peers: [] });

    // 1. Server sends `{ type: "error", topic: "room:secret" }` on pending overlap socket -> MUST reject, NOT ACK!
    const errRotate = client.setToken("tok-2");
    await flushMicrotasks();
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    ws2.simulateServerMessage({
      type: "hello",
      connId: "c2",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: Date.now() + 60_000,
    });
    ws2.simulateServerMessage({
      type: "error",
      code: "forbidden",
      message: "Topic access denied",
      topic: "room:secret",
    });
    await expect(errRotate).rejects.toMatchObject({ code: "forbidden", topic: "room:secret" });
    expect(ws1.closedWith).toBeNull();
    expect(ws2.readyState).toBe(3);
    expect(client.getStatus()).toBe("connected");

    // 2. Pending overlap socket closes with 4001 while onClose does NOT stop -> forwards pending: true, primary stays open
    const fail4001Continue = client.setToken("tok-3");
    await flushMicrotasks();
    const ws3 = MockWebSocket.instances[2]!;
    ws3.simulateDrop(4001, "scope_revoked");
    await expect(fail4001Continue).rejects.toMatchObject({ code: "unauthorized" });
    expect(closeEvents).toEqual([{ code: 4001, reason: "scope_revoked", pending: true }]);
    expect(ws1.closedWith).toBeNull();
    expect(client.getStatus()).toBe("connected");

    // 3. Pending overlap socket closes with 4001 while onClose returns "stop" -> tears down primary cleanly and halts retries
    stopOn4001 = true;
    const fail4001Stop = client.setToken("tok-4");
    await flushMicrotasks();
    const ws4 = MockWebSocket.instances[3]!;
    ws4.simulateDrop(4001, "scope_revoked");
    await expect(fail4001Stop).rejects.toMatchObject({ code: "unauthorized" });
    expect(closeEvents).toEqual([
      { code: 4001, reason: "scope_revoked", pending: true },
      { code: 4001, reason: "scope_revoked", pending: true },
    ]);
    expect(ws1.closedWith).toEqual({ code: 1000, reason: "stopped_by_close" });
    expect(client.getStatus()).toBe("idle");

    await new Promise((r) => setTimeout(r, 40));
    expect(MockWebSocket.instances).toHaveLength(4);

    unsub();
    client.disconnect();
  });

  test("waitForHello and validateHello defer subscribe until valid hello on initial connect and overlap rotation", async () => {
    resetMocks();
    let expectedProject = "acme";
    const errors: AndromedusError[] = [];

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      token: "tok-1",
      tokenRotation: "reconnect-overlap",
      validateHello: (hello, ws) =>
        hello.project === expectedProject && hello.user?.id === "u1" && ws.protocol === WS_SUBPROTOCOL_V1,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      baseBackoffMs: 10,
      maxBackoffMs: 20,
      pingIntervalMs: 0,
    });
    client.onError((e) => errors.push(e));

    const unsub = client.subscribe("room:1", { onEvent: () => {} });
    await flushMicrotasks();

    // 1. Initial connect: open does NOT send subscribe before hello
    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    expect(ws1.sentJson()).toEqual([]);

    // Invalid project in hello -> closes socket without ever subscribing, then retries
    ws1.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "wrong-project",
      hub: "global",
      user: { id: "u1" },
      expiresAt: null,
    });
    expect(ws1.sentJson()).toEqual([]);
    expect(ws1.closedWith).toEqual({ code: 4002, reason: "invalid_hello" });
    expect(errors.at(-1)?.code).toBe("unauthorized");

    // 2. Reconnect receives valid hello -> subscribes immediately after hello
    await new Promise((r) => setTimeout(r, 40));
    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    expect(ws2.sentJson()).toEqual([]);
    ws2.simulateServerMessage({
      type: "hello",
      connId: "c2",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: null,
    });
    expect(ws2.sentJson()).toEqual([{ type: "subscribe", topic: "room:1" }]);
    ws2.simulateServerMessage({ type: "subscribed", topic: "room:1", seq: 7, peers: [] });

    // 3. Overlap rotation: waits for hello before subscribing; rejects invalid protocol
    const badOverlap = client.setToken("tok-bad-proto");
    await flushMicrotasks();
    const ws3 = MockWebSocket.instances[2]!;
    ws3.protocol = "wrong.protocol";
    ws3.simulateOpen();
    expect(ws3.sentJson()).toEqual([]);
    ws3.simulateServerMessage({
      type: "hello",
      connId: "c3",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: null,
    });
    await expect(badOverlap).rejects.toMatchObject({ code: "unauthorized" });
    expect(ws3.sentJson()).toEqual([]);
    expect(ws2.closedWith).toBeNull();

    // 4. Valid overlap rotation: waits for hello, then subscribes with since: 7 and swaps cleanly
    const goodOverlap = client.setToken("tok-good");
    await flushMicrotasks();
    const ws4 = MockWebSocket.instances[3]!;
    ws4.simulateOpen();
    expect(ws4.sentJson()).toEqual([]);
    ws4.simulateServerMessage({
      type: "hello",
      connId: "c4",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: null,
    });
    expect(ws4.sentJson()).toEqual([{ type: "subscribe", topic: "room:1", since: 7 }]);
    ws4.simulateServerMessage({ type: "subscribed", topic: "room:1", seq: 7, peers: [] });
    await goodOverlap;
    expect(ws2.closedWith).toEqual({ code: 1000, reason: "token_rotated" });

    unsub();
    client.disconnect();
  });

  test("strictFrames closes socket on malformed JSON, duplicate hello, server error, and unexpected unsubscribed", async () => {
    resetMocks();
    const cases: Array<{
      name: string;
      trigger: (ws: MockWebSocket) => void;
      expectedReason: string;
    }> = [
      {
        name: "malformed JSON",
        trigger: (ws) => ws.simulateServerMessage("{not valid json"),
        expectedReason: "malformed_frame",
      },
      {
        name: "duplicate hello",
        trigger: (ws) =>
          ws.simulateServerMessage({
            type: "hello",
            connId: "c_dup",
            project: "acme",
            hub: "global",
            user: null,
            expiresAt: null,
          }),
        expectedReason: "duplicate_hello",
      },
      {
        name: "post-hello error",
        trigger: (ws) =>
          ws.simulateServerMessage({
            type: "error",
            code: "forbidden",
            message: "nope",
            topic: "room:1",
          }),
        expectedReason: "server_error",
      },
      {
        name: "unexpected unsubscribed on active topic",
        trigger: (ws) =>
          ws.simulateServerMessage({
            type: "unsubscribed",
            topic: "room:1",
            reason: "unauthorized",
          }),
        expectedReason: "unexpected_unsubscribed",
      },
    ];

    for (const c of cases) {
      resetMocks();
      const errors: AndromedusError[] = [];
      const client = createAndromedusClient({
        url: "https://api.andromedus.dev",
        project: "acme",
        strictFrames: true,
        WebSocket: MockWebSocket,
        lifecycle: { subscribe: () => () => {} },
        baseBackoffMs: 1000,
        pingIntervalMs: 0,
      });
      client.onError((e) => errors.push(e));
      const unsub = client.subscribe("room:1", { onEvent: () => {} });
      await flushMicrotasks();

      const ws = MockWebSocket.instances[0]!;
      ws.simulateOpen();
      ws.simulateServerMessage({
        type: "hello",
        connId: "c1",
        project: "acme",
        hub: "global",
        user: null,
        expiresAt: null,
      });
      ws.simulateServerMessage({ type: "subscribed", topic: "room:1", seq: 1, peers: [] });

      c.trigger(ws);
      expect(ws.closedWith).toEqual({ code: 4002, reason: c.expectedReason });
      expect(errors.length).toBeGreaterThanOrEqual(1);

      unsub();
      client.disconnect();
    }

    // Normal unsubscribed ACK after client unsub() must NOT close socket
    resetMocks();
    const clientOk = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      strictFrames: true,
      idleCloseMs: Infinity,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });
    const unsub1 = clientOk.subscribe("room:1", { onEvent: () => {} });
    const unsub2 = clientOk.subscribe("room:2", { onEvent: () => {} });
    await flushMicrotasks();
    const wsOk = MockWebSocket.instances[0]!;
    wsOk.simulateOpen();
    wsOk.simulateServerMessage({
      type: "hello",
      connId: "c_ok",
      project: "acme",
      hub: "global",
      user: null,
      expiresAt: null,
    });
    wsOk.simulateServerMessage({ type: "subscribed", topic: "room:1", seq: 1, peers: [] });
    wsOk.simulateServerMessage({ type: "subscribed", topic: "room:2", seq: 1, peers: [] });
    unsub1();
    wsOk.simulateServerMessage({ type: "unsubscribed", topic: "room:1" });
    expect(wsOk.closedWith).toBeNull();
    unsub2();
    clientOk.disconnect();
  });

  test("handshakeTimeoutMs covers token fetch, hello, and initial subscribed ACKs", async () => {
    resetMocks();
    // 1. Times out during slow getToken and aborts signal
    const signals: AbortSignal[] = [];
    const timeoutErrors: AndromedusError[] = [];
    const clientTokenTimeout = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      handshakeTimeoutMs: 30,
      baseBackoffMs: 1000,
      getToken: (signal) => {
        if (signal) signals.push(signal);
        return new Promise<string | null>(() => {});
      },
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });
    clientTokenTimeout.onError((e) => timeoutErrors.push(e));
    clientTokenTimeout.connect();
    await new Promise((r) => setTimeout(r, 60));
    expect(signals).toHaveLength(1);
    expect(signals[0]!.aborted).toBe(true);
    expect(timeoutErrors.some((e) => e.code === "timeout")).toBe(true);
    expect(clientTokenTimeout.getStatus()).toBe("reconnecting");
    clientTokenTimeout.disconnect();

    // 2. Times out when subscribed ACK never arrives
    resetMocks();
    const ackErrors: AndromedusError[] = [];
    const clientAckTimeout = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      handshakeTimeoutMs: 30,
      baseBackoffMs: 1000,
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });
    clientAckTimeout.onError((e) => ackErrors.push(e));
    const unsub = clientAckTimeout.subscribe("room:slow", { onEvent: () => {} });
    await flushMicrotasks();
    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    ws1.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "acme",
      hub: "global",
      user: null,
      expiresAt: null,
    });
    await new Promise((r) => setTimeout(r, 60));
    expect(ws1.closedWith).toEqual({ code: 4000, reason: "handshake_timeout" });
    expect(ackErrors.some((e) => e.code === "timeout")).toBe(true);
    unsub();
    clientAckTimeout.disconnect();
  });

  test("passive subscribe({ onPresence }) observes peers without publishing, and sendPresence publishes & re-publishes on reconnect", async () => {
    resetMocks();
    const acks: [string, number][] = [];
    const client = createAndromedusClient({
      onSubscribed: (topic, seq) => acks.push([topic, seq]),
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      baseBackoffMs: 10,
      maxBackoffMs: 20,
      pingIntervalMs: 0,
    });

    const observedPeers: LivePresencePeer[][] = [];
    const unsub = client.subscribe("doc:passive", {
      onEvent: () => {},
      onPresence: (peers) => observedPeers.push(peers),
    });
    await flushMicrotasks();

    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    // Passive observer MUST only subscribe — NEVER send `{ type: "presence" }`!
    expect(ws1.sentJson()).toEqual([{ type: "subscribe", topic: "doc:passive" }]);

    const initialPeers: LivePresencePeer[] = [
      { id: "p1", userId: "u1", name: "Ada", data: { view: "editor" }, updatedAt: 100 },
    ];
    ws1.simulateServerMessage({ type: "subscribed", topic: "doc:passive", seq: 3, peers: initialPeers });
    expect(observedPeers).toEqual([initialPeers]);
    ws1.simulateServerMessage({ type: "subscribed", topic: "doc:unknown", seq: 4, peers: [] });
    expect(acks).toEqual([["doc:passive", 3]]);

    const updatedPeers: LivePresencePeer[] = [
      ...initialPeers,
      { id: "p2", userId: "u2", name: "Grace", data: { view: "comments" }, updatedAt: 200 },
    ];
    ws1.simulateServerMessage({ type: "presence", topic: "doc:passive", peers: updatedPeers });
    expect(observedPeers).toEqual([initialPeers, updatedPeers]);

    // Explicitly calling sendPresence sends `{ type: "presence" }` and re-publishes on reconnect
    client.sendPresence("doc:passive", { typing: true });
    expect(ws1.sentJson()).toEqual([
      { type: "subscribe", topic: "doc:passive" },
      { type: "presence", topic: "doc:passive", data: { typing: true } },
    ]);

    ws1.simulateDrop(1006, "net");
    await new Promise((r) => setTimeout(r, 40));
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    expect(ws2.sentJson()).toEqual([
      { type: "subscribe", topic: "doc:passive", since: 3 },
      { type: "presence", topic: "doc:passive", data: { typing: true } },
    ]);

    // Unsubscribing cleans up local presence and sends unsubscribe
    unsub();
    expect(ws2.sentJson().at(-1)).toEqual({ type: "unsubscribe", topic: "doc:passive" });
    client.disconnect();
  });

  test("maxReconnectAttempts, stableResetMs, wake()/reconnect(), and disconnectOnOffline manage lifecycle cleanly", async () => {
    resetMocks();
    let maxReached = 0;
    const statuses: LiveConnectionStatus[] = [];
    let offlineCb: (() => void) | undefined;
    let onlineCb: (() => void) | undefined;

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      maxReconnectAttempts: 2,
      stableResetMs: 50,
      disconnectOnOffline: true,
      onMaxReconnectAttempts: () => {
        maxReached += 1;
      },
      WebSocket: MockWebSocket,
      lifecycle: {
        subscribe: (h) => {
          offlineCb = h.onOffline;
          onlineCb = h.onOnline;
          return () => {};
        },
      },
      baseBackoffMs: 10,
      maxBackoffMs: 15,
      pingIntervalMs: 0,
    });
    client.onStatus((s) => statuses.push(s));

    const unsub = client.subscribe("feed:1", { onEvent: () => {} });
    await flushMicrotasks();

    // Flap open-then-drop BEFORE stableResetMs (50ms) -> reconnectAttempt MUST NOT reset!
    // Initial attempt (0) fails -> schedules attempt 1
    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    ws1.simulateServerMessage({ type: "subscribed", topic: "feed:1", seq: 1, peers: [] });
    ws1.simulateDrop(1006, "flap1");
    await new Promise((r) => setTimeout(r, 30));

    // Attempt 1 fails -> schedules attempt 2
    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    ws2.simulateServerMessage({ type: "subscribed", topic: "feed:1", seq: 1, peers: [] });
    ws2.simulateDrop(1006, "flap2");
    await new Promise((r) => setTimeout(r, 35));

    // Attempt 2 fails -> hits maxReconnectAttempts (2) -> status "disconnected" + callback
    expect(MockWebSocket.instances).toHaveLength(3);
    const ws3 = MockWebSocket.instances[2]!;
    ws3.simulateDrop(1006, "flap3");
    expect(client.getStatus()).toBe("disconnected");
    expect(maxReached).toBe(1);
    expect(statuses).toContain("disconnected");

    await new Promise((r) => setTimeout(r, 40));
    expect(MockWebSocket.instances).toHaveLength(3); // Stopped retrying

    // wake() resets reconnectAttempt and reconnects!
    client.wake();
    await flushMicrotasks();
    expect(MockWebSocket.instances).toHaveLength(4);
    const ws4 = MockWebSocket.instances[3]!;
    ws4.simulateOpen();
    ws4.simulateServerMessage({ type: "subscribed", topic: "feed:1", seq: 1, peers: [] });
    // Stay healthy past stableResetMs (50ms) -> resets reconnectAttempt back to 0
    await new Promise((r) => setTimeout(r, 70));

    // disconnectOnOffline actively closes ws4 on offline, then online reconnects
    offlineCb?.();
    expect(ws4.closedWith).toEqual({ code: 1000, reason: "offline" });
    expect(client.getStatus()).toBe("reconnecting");

    onlineCb?.();
    await flushMicrotasks();
    expect(MockWebSocket.instances).toHaveLength(5);
    const ws5 = MockWebSocket.instances[4]!;
    ws5.simulateOpen();
    expect(client.getStatus()).toBe("connected");

    // reconnect() forces a clean reconnect
    client.reconnect();
    await flushMicrotasks();
    expect(ws5.closedWith).toEqual({ code: 1000, reason: "reconnect" });
    expect(MockWebSocket.instances).toHaveLength(6);

    unsub();
    client.disconnect();
  });

  test("onReady reports reconnected, seamless, and caughtUpViaSince (including resync and seq regression)", async () => {
    resetMocks();
    const readyEvents: Array<{ reconnected: boolean; seamless: boolean; caughtUpViaSince: boolean }> = [];

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      token: "tok-1",
      tokenRotation: "reconnect-overlap",
      onReady: (info) => readyEvents.push(info),
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      baseBackoffMs: 10,
      maxBackoffMs: 20,
      pingIntervalMs: 0,
    });

    const unsubA = client.subscribe("room:a", { onEvent: () => {} });
    const unsubB = client.subscribe("room:b", { onEvent: () => {} });
    await flushMicrotasks();

    // 1. Initial connect: fires only after ALL topics are ACKed
    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    ws1.simulateServerMessage({ type: "subscribed", topic: "room:a", seq: 10, peers: [] });
    expect(readyEvents).toHaveLength(0);
    ws1.simulateServerMessage({ type: "subscribed", topic: "room:b", seq: 20, peers: [] });
    expect(readyEvents).toEqual([{ reconnected: false, seamless: false, caughtUpViaSince: false }]);

    // 2. Reconnect with `since` for both topics, no resync, no regression -> caughtUpViaSince: true
    ws1.simulateDrop(1006, "net");
    await new Promise((r) => setTimeout(r, 40));
    const ws2 = MockWebSocket.instances[1]!;
    ws2.simulateOpen();
    ws2.simulateServerMessage({ type: "subscribed", topic: "room:a", seq: 10, peers: [] });
    ws2.simulateServerMessage({ type: "subscribed", topic: "room:b", seq: 22, peers: [] });
    expect(readyEvents.at(-1)).toEqual({ reconnected: true, seamless: false, caughtUpViaSince: true });

    // 3. Reconnect with `resync` frame -> caughtUpViaSince: false
    ws2.simulateDrop(1006, "net");
    await new Promise((r) => setTimeout(r, 40));
    const ws3 = MockWebSocket.instances[2]!;
    ws3.simulateOpen();
    ws3.simulateServerMessage({ type: "resync", topic: "room:a", seq: 50 });
    ws3.simulateServerMessage({ type: "subscribed", topic: "room:a", seq: 50, peers: [] });
    ws3.simulateServerMessage({ type: "subscribed", topic: "room:b", seq: 22, peers: [] });
    expect(readyEvents.at(-1)).toEqual({ reconnected: true, seamless: false, caughtUpViaSince: false });

    // 4. Reconnect with sequence regression (frame.seq < requestedSince) -> caughtUpViaSince: false
    ws3.simulateDrop(1006, "net");
    await new Promise((r) => setTimeout(r, 40));
    const ws4 = MockWebSocket.instances[3]!;
    ws4.simulateOpen();
    ws4.simulateServerMessage({ type: "subscribed", topic: "room:a", seq: 5, peers: [] }); // 5 < 50!
    ws4.simulateServerMessage({ type: "subscribed", topic: "room:b", seq: 22, peers: [] });
    expect(readyEvents.at(-1)).toEqual({ reconnected: true, seamless: false, caughtUpViaSince: false });

    // 5. Seamless overlap rotation -> seamless: true, caughtUpViaSince: true
    const rot = client.setToken("tok-2");
    await flushMicrotasks();
    const ws5 = MockWebSocket.instances[4]!;
    ws5.simulateOpen();
    ws5.simulateServerMessage({
      type: "hello",
      connId: "c5",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: null,
    });
    ws5.simulateServerMessage({ type: "subscribed", topic: "room:a", seq: 5, peers: [] });
    ws5.simulateServerMessage({ type: "subscribed", topic: "room:b", seq: 22, peers: [] });
    await rot;
    expect(readyEvents.at(-1)).toEqual({ reconnected: true, seamless: true, caughtUpViaSince: true });

    unsubA();
    unsubB();
    client.disconnect();
  });

  test("supports getTokenExpiresAt, dynamic tokenRefreshLeadMs, and scheduleTokenRefreshAt for non-JWT overlap grants", async () => {
    resetMocks();
    let tokenSeq = 1;
    let grantExpiresAt: number | null = Date.now() + 90;
    const observedTtls: number[] = [];

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      tokenRotation: "reconnect-overlap",
      getToken: async () => `opaque-grant-${tokenSeq++}`,
      getTokenExpiresAt: () => grantExpiresAt,
      tokenRefreshLeadMs: (ttlMs) => {
        observedTtls.push(ttlMs);
        return Math.min(20_000, Math.floor(ttlMs * 0.5));
      },
      WebSocket: MockWebSocket,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    const unsub = client.subscribe("room:grant", { onEvent: () => {} });
    await flushMicrotasks();

    const ws1 = MockWebSocket.instances[0]!;
    ws1.simulateOpen();
    ws1.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: null, // non-JWT grant with no hello.expiresAt
    });
    ws1.simulateServerMessage({ type: "subscribed", topic: "room:grant", seq: 1, peers: [] });

    // Wait for dynamic lead (~45ms) to trigger overlap rotation automatically
    await new Promise((r) => setTimeout(r, 95));
    expect(observedTtls.length).toBeGreaterThanOrEqual(1);
    expect(MockWebSocket.instances).toHaveLength(2);
    const ws2 = MockWebSocket.instances[1]!;
    expect(ws2.protocols).toEqual([WS_SUBPROTOCOL_V1, `${WS_SUBPROTOCOL_AUTH_PREFIX}opaque-grant-2`]);

    // Complete swap with far-future grant, then test explicit scheduleTokenRefreshAt()
    grantExpiresAt = Date.now() + 60_000;
    ws2.simulateOpen();
    ws2.simulateServerMessage({
      type: "hello",
      connId: "c2",
      project: "acme",
      hub: "global",
      user: { id: "u1" },
      expiresAt: null,
    });
    ws2.simulateServerMessage({ type: "subscribed", topic: "room:grant", seq: 1, peers: [] });
    await flushMicrotasks();

    // Explicitly reschedule proactive refresh for 60ms from now (lead 50% -> ~30ms)
    client.scheduleTokenRefreshAt(Date.now() + 60);
    await new Promise((r) => setTimeout(r, 80));
    expect(MockWebSocket.instances).toHaveLength(3);
    expect(MockWebSocket.instances[2]!.protocols).toEqual([
      WS_SUBPROTOCOL_V1,
      `${WS_SUBPROTOCOL_AUTH_PREFIX}opaque-grant-3`,
    ]);

    unsub();
    client.disconnect();
  });
});

test("stream data cannot cross a pending or rejected account switch", async () => {
  resetMocks();
  const client = createLiveClient({
    url: "https://example.com", project: "acme", WebSocket: MockWebSocket,
    token: makeUnsignedJwt({ sub: "alice" }), pingIntervalMs: 0,
  });
  const topic = "auth:stream:locked:race";
  let received = 0;
  const join = () => client.stream("race", { restricted: true, hz: 20, onBatch: () => received++ });
  const frame = Uint8Array.of(0xa2, topic.length, ...new TextEncoder().encode(topic), 1, 65, 0, 1, 42);
  const data = Uint8Array.of(3);
  try {
    const first = join();
    await flushMicrotasks();
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    ws.simulateServerMessage({ type: "hello", connId: "a", project: "acme", hub: "global", user: { id: "alice" }, expiresAt: null });
    const ack = { type: "subscribed", topic, seq: 0, peers: [], streamVersion: 1 } as const;
    expect(first.send(data)).toBe(false);
    ws.simulateServerMessage({ ...ack, peers: [] });
    expect(first.send(data)).toBe(true);
    expect(first.send(data)).toBe(true);
    ws.simulateBinary(frame);
    expect(received).toBe(1);
    const changed = client.setToken(makeUnsignedJwt({ sub: "bob" }));
    expect(first.send(data)).toBe(false);
    const second = join();
    ws.simulateServerMessage({ ...ack, peers: [] });
    expect(second.send(data)).toBe(false);
    ws.simulateBinary(frame);
    ws.simulateServerMessage({ type: "auth_error", code: "unauthorized", message: "Rejected" });
    await expect(changed).rejects.toThrow("Rejected");
    ws.simulateBinary(frame);
    expect(second.send(data)).toBe(false);
    await Bun.sleep(80);
    expect(received).toBe(1);
    expect(ws.sent.filter(item => typeof item !== "string")).toHaveLength(1);
    const retry = client.setToken(makeUnsignedJwt({ sub: "bob" }));
    ws.simulateServerMessage({ type: "auth_ok", user: { id: "bob" }, expiresAt: null });
    await retry;
    expect(second.send(data)).toBe(true);
    client.disconnect({ discardSession: true });
    expect(second.send(data)).toBe(false);
  } finally {
    client.dispose();
  }
});

test("paired positions are ordered and closing during the older callback cancels the newer one", async () => {
  resetMocks();
  const client = createLiveClient({
    url: "https://example.com", project: "acme", WebSocket: MockWebSocket,
    token: makeUnsignedJwt({ sub: "alice" }), pingIntervalMs: 0,
  });
  const topic = "auth:stream:race";
  const received: number[] = [];
  const stream = client.stream("race", { onBatch(samples) {
    received.push(samples[0]!.data[0]!);
    if (received.length === 4) stream.close();
  }});
  try {
    await flushMicrotasks();
    const ws = MockWebSocket.instances[0]!;
    ws.simulateOpen();
    ws.simulateServerMessage({ type: "hello", connId: "a", project: "acme", hub: "global", user: { id: "alice" }, expiresAt: null });
    ws.simulateServerMessage({ type: "subscribed", topic, seq: 0, peers: [], streamVersion: 2 });
    const header = [topic.length, ...new TextEncoder().encode(topic), 0, 0, 0, 1];
    ws.simulateBinary(Uint8Array.of(0xa4, ...header, 0, 1, 65, 0, 1, 1));
    for (const n of [2, 4]) ws.simulateBinary(Uint8Array.of(0xa5, ...header, 128, 0, 1, n, 0, 1, n + 1));
    expect(received).toEqual([1, 2, 3, 4]);
  } finally { client.disconnect(); }
});

test("a 1006 close drops pending movement and waits for the new socket's subscription", async () => {
  resetMocks();
  const client = createLiveClient({
    url: "https://example.com", project: "acme", WebSocket: MockWebSocket,
    token: makeUnsignedJwt({ sub: "alice" }), baseBackoffMs: 1, streamPings: true,
  });
  const stream = client.stream("race", { hz: 30, onBatch() {} });
  const open = (ws: MockWebSocket, connId: string) => {
    ws.simulateOpen();
    ws.simulateServerMessage({ type: "hello", connId, project: "acme", hub: "global", user: { id: "alice" }, expiresAt: null });
    expect(stream.send(Uint8Array.of(0))).toBe(false);
    ws.simulateServerMessage({ type: "subscribed", topic: "auth:stream:race", seq: 0, peers: [], streamVersion: 2 });
  };
  try {
    await flushMicrotasks();
    const first = MockWebSocket.instances[0]!;
    open(first, "a");
    expect(stream.send(Uint8Array.of(1))).toBe(true);
    expect(stream.send(Uint8Array.of(2))).toBe(true);
    first.simulateDrop();
    for (let i = 0; i < 100 && MockWebSocket.instances.length < 2; i++) await Bun.sleep(5);
    const second = MockWebSocket.instances[1]!;
    open(second, "b");
    await Bun.sleep(60);
    expect(second.sent.filter(item => typeof item !== "string")).toHaveLength(0);
    expect(stream.send(Uint8Array.of(3))).toBe(true);
    expect(second.sent.filter(item => typeof item !== "string")).toHaveLength(1);
  } finally {
    client.dispose();
  }
});

test("a full room during reconnect retries only the lost stream on the same socket", async () => {
  resetMocks();
  const errors: string[] = [];
  let ready = 0;
  const client = createLiveClient({
    url: "https://example.com", project: "acme", WebSocket: MockWebSocket,
    token: makeUnsignedJwt({ sub: "alice" }), baseBackoffMs: 1, handshakeTimeoutMs: 5000,
    onReady: () => { ready++; },
  });
  client.onError(e => errors.push(e.message));
  const topic = "auth:stream:locked:race";
  const ack: ServerLiveMessage = { type: "subscribed", topic, seq: 0, peers: [], streamVersion: 2 };
  const full = { type: "error", topic, code: "limit_exceeded", message: "Stream room full." } as const;
  const stream = client.stream("race", { restricted: true, onBatch() {} });
  const open = (ws: MockWebSocket) => {
    ws.simulateOpen();
    ws.simulateServerMessage({ type: "hello", connId: "a", project: "acme", hub: "global", user: { id: "alice" }, expiresAt: null });
  };
  try {
    await flushMicrotasks();
    const first = MockWebSocket.instances[0]!;
    open(first);
    first.simulateServerMessage(ack);
    first.simulateDrop();
    for (let i = 0; i < 100 && MockWebSocket.instances.length < 2; i++) await Bun.sleep(5);
    const second = MockWebSocket.instances[1]!;
    open(second);
    const subscribe = second.sentJson()[0];
    const original = first.sentJson()[0] as { streamKey: string };
    expect(original.streamKey).toMatch(/^[0-9a-f]{32}$/);
    expect(subscribe).toMatchObject({ streamKey: original.streamKey });
    second.simulateServerMessage(full);
    expect(stream.send(Uint8Array.of(1))).toBe(false);
    expect(ready).toBe(1);
    expect(second.sentJson()).toEqual([subscribe]);
    for (let i = 0; i < 100 && second.sent.length < 2; i++) await Bun.sleep(5);
    expect(second.sentJson()).toEqual([subscribe, subscribe]);
    expect(stream.send(Uint8Array.of(2))).toBe(false);
    second.simulateServerMessage(ack);
    expect(ready).toBe(2);
    expect(stream.send(Uint8Array.of(3))).toBe(true);
    expect(errors).toEqual([full.message]);
    expect(MockWebSocket.instances).toHaveLength(2);
  } finally {
    client.dispose();
  }
});

test("room retries are bounded and skip new, closed and otherwise denied streams", async () => {
  resetMocks();
  const client = createLiveClient({
    url: "https://example.com", project: "acme", WebSocket: MockWebSocket,
    token: makeUnsignedJwt({ sub: "alice" }), baseBackoffMs: 1,
  });
  const rooms = ["race", "leaving", "limited", "new"];
  const streams = rooms.map(room => client.stream(room, { onBatch() {} }));
  const open = (ws: MockWebSocket) => {
    ws.simulateOpen();
    ws.simulateServerMessage({ type: "hello", connId: "a", project: "acme", hub: "global", user: { id: "alice" }, expiresAt: null });
  };
  try {
    await flushMicrotasks();
    const first = MockWebSocket.instances[0]!;
    open(first);
    for (const room of rooms.slice(0, 3)) {
      first.simulateServerMessage({ type: "subscribed", topic: "auth:stream:" + room, seq: 0, peers: [], streamVersion: 2 });
    }
    first.simulateDrop();
    for (let i = 0; i < 100 && MockWebSocket.instances.length < 2; i++) await Bun.sleep(5);
    const second = MockWebSocket.instances[1]!;
    open(second);
    const deny = (room: string, message = "Stream room full.") =>
      second.simulateServerMessage({ type: "error", code: "limit_exceeded", message, topic: "auth:stream:" + room });
    deny("new");
    deny("limited", "Stream update rejected: limit_exceeded");
    deny("leaving");
    streams[1]!.close();
    const initial = second.sent.length;
    for (let attempt = 1; attempt <= 3; attempt++) {
      deny("race");
      for (let i = 0; i < 100 && second.sent.length < initial + attempt; i++) await Bun.sleep(5);
      expect(second.sentJson()[initial + attempt - 1]).toMatchObject({ type: "subscribe", topic: "auth:stream:race" });
    }
    deny("race");
    await Bun.sleep(150);
    expect(second.sent).toHaveLength(initial + 3);
  } finally {
    client.dispose();
  }
});

test("a failed overlap after a room handoff reclaims the stream on the primary socket", async () => {
  resetMocks();
  const token = makeUnsignedJwt({ sub: "alice" });
  const client = createLiveClient({
    url: "https://example.com", project: "acme", WebSocket: MockWebSocket,
    token, tokenRotation: "reconnect-overlap", strictFrames: true,
  });
  const topic = "auth:stream:race";
  const open = (ws: MockWebSocket) => {
    ws.simulateOpen();
    ws.simulateServerMessage({ type: "hello", connId: "c", project: "acme", hub: "global", user: { id: "alice" }, expiresAt: null });
  };
  const ack: ServerLiveMessage = { type: "subscribed", topic, seq: 0, peers: [], streamVersion: 2 };
  const stream = client.stream("race", { onBatch() {} });
  try {
    await flushMicrotasks();
    const first = MockWebSocket.instances[0]!;
    open(first);
    first.simulateServerMessage(ack);
    const initial = first.sentJson()[0];
    const rotation = client.setToken(token);
    const pending = MockWebSocket.instances[1]!;
    open(pending);
    first.simulateServerMessage({ type: "unsubscribed", topic, reason: "replaced" });
    expect(stream.send(Uint8Array.of(1))).toBe(false);
    pending.simulateDrop();
    await expect(rotation).rejects.toThrow();
    expect(first.sentJson()).toEqual([initial, initial]);
    first.simulateServerMessage(ack);
    expect(stream.send(Uint8Array.of(2))).toBe(true);
  } finally {
    client.dispose();
  }
});

test("a previously ready socket recovers quickly without an online event, disconnect cancels retries", async () => {
  resetMocks();
  const client = createAndromedusClient({
    url: "https://api.andromedus.dev", project: "acme", WebSocket: MockWebSocket, pingIntervalMs: 0,
  });
  try {
    client.connect();
    await flushMicrotasks();
    const first = MockWebSocket.instances[0]!;
    first.simulateOpen();
    first.simulateServerMessage({ type: "hello", connId:"a", project:"acme", hub:"global", user:null, expiresAt:null });
    first.simulateDrop();
    await new Promise(r => setTimeout(r, 350));
    expect(MockWebSocket.instances).toHaveLength(2);
    MockWebSocket.instances[1]!.simulateDrop();
    client.disconnect();
    await new Promise(r => setTimeout(r, 550));
    expect(MockWebSocket.instances).toHaveLength(2);
  } finally {
    client.dispose();
  }
});
