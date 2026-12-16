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
