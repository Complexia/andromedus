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
    ws.simulateServerMessage({
      type: "auth_error",
      code: "token_expired",
      message: "JWT has expired.",
    });
    await expect(badPromise).rejects.toThrow("JWT has expired.");
    expect(errors).toHaveLength(1);
    expect(errors[0]!.code).toBe("unauthorized");
    expect(MockWebSocket.instances).toHaveLength(1);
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

      ws.simulateDrop(closeCode, "Token expired");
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
});
