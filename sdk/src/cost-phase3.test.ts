import { describe, expect, setSystemTime, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCli } from "./cli";
import { createAndromedusClient, type ClientFetchLike } from "./client";
import { anyApi, internalQuery, mutation, query } from "./functions";
import { parseLocationHint, provisionCloudSandbox } from "./sandbox";

class FakeWs {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;
  static instances: FakeWs[] = [];

  readyState = FakeWs.CONNECTING;
  readonly sent: string[] = [];
  private readonly listeners = new Map<string, Set<(ev: any) => void>>();

  constructor(public readonly url: string, public readonly protocols?: string | string[]) {
    FakeWs.instances.push(this);
  }
  addEventListener(type: string, fn: (ev: any) => void) {
    let set = this.listeners.get(type);
    if (!set) this.listeners.set(type, (set = new Set()));
    set.add(fn);
  }
  removeEventListener(type: string, fn: (ev: any) => void) {
    this.listeners.get(type)?.delete(fn);
  }
  private emit(type: string, ev: any) {
    for (const fn of this.listeners.get(type) ?? []) fn(ev);
  }
  send(data: string) { this.sent.push(data); }
  close() {
    this.readyState = FakeWs.CLOSED;
    this.emit("close", { code: 1000, reason: "" });
  }
  simulateOpen() {
    this.readyState = FakeWs.OPEN;
    this.emit("open", {});
  }
  simulateServerMessage(msg: Record<string, unknown>) {
    this.emit("message", { data: JSON.stringify(msg) });
  }
}

describe("Phase 3 SDK features", () => {
  test("query() parses opt-in edge cache durations and rejects invalid configs or non-public-query usage", () => {
    const simple = query({ cache: "5s", handler: () => 1 });
    expect(simple.edgeCache).toEqual({ ttlSec: 5 });

    const withSwr = query({ cache: { ttl: "2m", swr: "10m" }, handler: () => 2 });
    expect(withSwr.edgeCache).toEqual({ ttlSec: 120, swrSec: 600 });

    expect(() => query({ cache: "0s" as any, handler: () => 0 })).toThrow(/between 1s and 3600s/);
    expect(() => query({ cache: "120m" as any, handler: () => 0 })).toThrow(/between 1s and 3600s/);
    expect(() => internalQuery({ cache: "5s" as any, handler: () => 0 })).toThrow(/only supported on public query/);
    expect(() => mutation({ cache: "5s" as any, handler: () => 0 })).toThrow(/only supported on public query/);
  });

  test('transport: "auto" stays HTTP for a one-shot call and warms WebSocket RPC on repeat session calls', async () => {
    FakeWs.instances = [];
    const httpCalls: string[] = [];
    const timings: unknown[] = [];
    const mockFetch: ClientFetchLike = async (_input, init) => {
      const body = JSON.parse(String(init?.body ?? "{}")) as { path: string };
      httpCalls.push(body.path);
      return new Response(JSON.stringify({ value: { via: "http", path: body.path } }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    };

    const client = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: FakeWs as any,
      onRpcTiming: timing => { timings.push(timing); throw Error("listener"); },
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
    });

    // 1st call: one-shot HTTP, zero WebSockets opened
    expect(await client.query(anyApi.tasks.list, {})).toEqual({ via: "http", path: "tasks:list" });
    expect(FakeWs.instances).toHaveLength(0);

    // 2nd call within 30s: serves via HTTP while warming WebSocket in background
    expect(await client.query(anyApi.tasks.count, {})).toEqual({ via: "http", path: "tasks:count" });
    expect(FakeWs.instances).toHaveLength(1);

    // Once the warmed socket completes hello with rpc: true, 3rd call uses WS rpc_req (0 HTTP)
    const ws = FakeWs.instances[0]!;
    ws.simulateOpen();
    ws.simulateServerMessage({
      type: "hello",
      connId: "c1",
      project: "acme",
      hub: "global",
      user: null,
      expiresAt: null,
      rpc: true,
    });

    const p3 = client.mutation(anyApi.tasks.add, { title: "ws-fast" });
    await Promise.resolve();
    await Promise.resolve();
    const req = JSON.parse(ws.sent[ws.sent.length - 1]!) as { id: string; type: string; kind: string; path: string };
    expect(req).toMatchObject({ type: "rpc_req", kind: "mutation", path: "tasks:add" });
    expect(req).toMatchObject({ timing: true });
    ws.simulateServerMessage({ type: "rpc_res", id: req.id, ok: true, value: { via: "ws" },
      timing: { hub: "shard-0", locationHint: "apac", admissionMs: 4, executionMs: 9 } });
    expect(await p3).toEqual({ via: "ws" });
    expect(timings[0]).toMatchObject({ path: "tasks:add", kind: "mutation", hub: "shard-0",
      locationHint: "apac", admissionMs: 4, executionMs: 9 });
    expect(httpCalls).toEqual(["tasks:list", "tasks:count"]);

    client.disconnect();
  });

  test("same-turn automatic queries use one fetch, isolated results and no socket", async () => {
    FakeWs.instances = [];
    let calls = 0;
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev", project: "acme", WebSocket: FakeWs as any,
      fetch: async () => Response.json({ value: { n: ++calls } }),
      lifecycle: { subscribe: () => () => {} },
    });
    try {
      const read = () => client.query(anyApi.tasks.list, { room: "a" });
      const rows = await Promise.all(Array.from({ length: 6 }, read));
      expect(calls).toBe(1);
      expect(FakeWs.instances).toHaveLength(0);
      expect(rows[0]).not.toBe(rows[1]);
      expect(await read()).toEqual({ n: 2 });
      await Promise.all([read(), client.mutation(anyApi.tasks.add, {}), read()]);
      expect(calls).toBe(5);
      await Promise.all([read(), client.queryWithMeta(anyApi.tasks.list, { room: "a" })]);
      expect(calls).toBe(7);
    } finally { client.dispose(); }
  });

  test("never combines distinct requests or reads across credentials, failures or forced HTTP", async () => {
    let calls = 0;
    const make = (transport: "auto" | "http") => createAndromedusClient({
      url: "https://api.andromedus.dev", project: "acme", transport, idleCloseMs: 0,
      fetch: async (_url, init) => {
        if (++calls === 1) throw new Error("offline");
        return Response.json({ value: new Headers(init?.headers).get("Authorization") });
      },
      lifecycle: { subscribe: () => () => {} },
    });
    const auto = make("auto");
    const http = make("http");
    try {
      const read = (room = "a") => auto.query(anyApi.tasks.list, { room });
      const failed = await Promise.allSettled([read(), read()]);
      expect(failed.map(r => r.status)).toEqual(["rejected", "rejected"]);
      expect(calls).toBe(1);
      await Promise.all([read(), read("b")]);
      expect(calls).toBe(3);
      const guest = read();
      const changed = auto.setToken("replacement");
      const signed = read();
      expect(await guest).toBeNull();
      expect(await signed).toBe("Bearer replacement");
      await changed;
      expect(calls).toBe(5);
      await Promise.all([http.query(anyApi.tasks.list, {}), http.query(anyApi.tasks.list, {})]);
      expect(calls).toBe(7);
    } finally { auto.dispose(); http.dispose(); }
  });

  test("auto repeats HTTP reads without opening a socket or reusing results", async () => {
    FakeWs.instances = [];
    let calls = 0;
    const client = createAndromedusClient({
      url: "https://api.andromedus.dev", project: "acme", WebSocket: FakeWs as any,
      fetch: async () => Response.json({ value: ++calls }),
      lifecycle: { subscribe: () => () => {} },
    });
    expect(await client.query(anyApi.tasks.list, { room: "blue" })).toBe(1);
    expect(await client.query(anyApi.tasks.list, { room: "blue" })).toBe(2);
    expect(FakeWs.instances).toHaveLength(0);
    expect(await client.query(anyApi.tasks.list, { room: "red" })).toBe(3);
    expect(FakeWs.instances).toHaveLength(1);
    client.dispose();
  });

  test("browser auto RPC survives a quiet gap without pings and respects the deadline even in a suspended tab", async () => {
    FakeWs.instances = [];
    const descriptors = ["window", "document"].map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)] as const);
    const start = Date.now();
    setSystemTime(start);
    let http = 0;
    const client = (() => {
      try {
        for (const [key, original] of descriptors) {
          if (!original) Object.defineProperty(globalThis, key, { value: {}, configurable: true });
        }
        return createAndromedusClient({
          url: "https://api.andromedus.dev", project: "acme", WebSocket: FakeWs as any,
          fetch: async () => Response.json({ value: ++http }),
          lifecycle: { subscribe: () => () => {} }, pingIntervalMs: 10,
        });
      } finally {
        for (const [key, original] of descriptors) if (!original) Reflect.deleteProperty(globalThis, key);
      }
    })();
    try {
      await client.query(anyApi.tasks.list, {});
      await client.query(anyApi.tasks.count, {});
      const ws = FakeWs.instances[0]!;
      ws.simulateOpen();
      ws.simulateServerMessage({ type: "hello", connId: "c", project: "acme", hub: "global", user: null, expiresAt: null, rpc: true });
      const write = async () => {
        const response = client.mutation(anyApi.tasks.add, {});
        await Promise.resolve();
        await Promise.resolve();
        const frame = JSON.parse(ws.sent.at(-1)!);
        expect(frame.type).toBe("rpc_req");
        ws.simulateServerMessage({ type: "rpc_res", id: frame.id, ok: true, value: "saved" });
        expect(await response).toBe("saved");
      };
      await write();
      const count = ws.sent.length;
      await Bun.sleep(35);
      expect(ws.sent).toHaveLength(count);
      setSystemTime(start + 31_500);
      await write();
      expect(http).toBe(2);
      expect(FakeWs.instances).toHaveLength(1);
      setSystemTime(start + 77_000);
      expect(await client.mutation(anyApi.tasks.add, {})).toBe(3);
      expect(ws.readyState).toBe(FakeWs.CLOSED);
      expect(FakeWs.instances).toHaveLength(1);
    } finally {
      client.disconnect();
      setSystemTime();
    }
  });

  test('auto-warmed WebSocket closes on idle (with or without WS RPCs), closes when hello omits rpc, and skips warming when idleCloseMs <= 0', async () => {
    const mockFetch: ClientFetchLike = async () =>
      new Response(JSON.stringify({ value: "ok" }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });

    // 1. Closes after idleCloseMs when no 3rd call arrives
    FakeWs.instances = [];
    const c1 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: FakeWs as any,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      idleCloseMs: 25,
    });
    await c1.query(anyApi.tasks.count, {});
    await c1.query(anyApi.tasks.list, {});
    expect(FakeWs.instances).toHaveLength(1);
    const ws1 = FakeWs.instances[0]!;
    ws1.simulateOpen();
    ws1.simulateServerMessage({ type: "hello", connId: "c1", project: "acme", hub: "global", user: null, expiresAt: null, rpc: true });
    await new Promise((r) => setTimeout(r, 60));
    expect(ws1.readyState).toBe(FakeWs.CLOSED);

    // 2. Also closes after idleCloseMs following a 3rd WS RPC call
    FakeWs.instances = [];
    const c2 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: FakeWs as any,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      idleCloseMs: 25,
    });
    await c2.query(anyApi.tasks.count, {});
    await c2.query(anyApi.tasks.list, {});
    const ws2 = FakeWs.instances[0]!;
    ws2.simulateOpen();
    ws2.simulateServerMessage({ type: "hello", connId: "c2", project: "acme", hub: "global", user: null, expiresAt: null, rpc: true });
    const p = c2.query(anyApi.tasks.count, {});
    await Promise.resolve();
    await Promise.resolve();
    const req = JSON.parse(ws2.sent[ws2.sent.length - 1]!) as { id: string };
    ws2.simulateServerMessage({ type: "rpc_res", id: req.id, ok: true, value: "ws-ok" });
    expect(await p).toBe("ws-ok");
    await new Promise((r) => setTimeout(r, 60));
    expect(ws2.readyState).toBe(FakeWs.CLOSED);

    // 3. Closes immediately when server hello reports rpc !== true
    FakeWs.instances = [];
    const c3 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: FakeWs as any,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      idleCloseMs: 500,
    });
    await c3.query(anyApi.tasks.count, {});
    await c3.query(anyApi.tasks.list, {});
    const ws3 = FakeWs.instances[0]!;
    ws3.simulateOpen();
    ws3.simulateServerMessage({ type: "hello", connId: "c3", project: "acme", hub: "global", user: null, expiresAt: null });
    expect(ws3.readyState).toBe(FakeWs.CLOSED);

    // 4. idleCloseMs <= 0 disables auto-warming
    FakeWs.instances = [];
    const c4 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: FakeWs as any,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      idleCloseMs: 0,
    });
    await c4.query(anyApi.tasks.count, {});
    await c4.query(anyApi.tasks.list, {});
    expect(FakeWs.instances).toHaveLength(0);

    // 5. Early rejection (pre-aborted signal) on an auto-warmed WS re-arms idleCloseMs instead of leaking the socket
    FakeWs.instances = [];
    const c5 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: FakeWs as any,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      idleCloseMs: 25,
    });
    await c5.query(anyApi.tasks.count, {});
    await c5.query(anyApi.tasks.list, {});
    const ws5 = FakeWs.instances[0]!;
    ws5.simulateOpen();
    ws5.simulateServerMessage({ type: "hello", connId: "c5", project: "acme", hub: "global", user: null, expiresAt: null, rpc: true });
    const ac = new AbortController();
    ac.abort();
    await expect(c5.queryWithMeta(anyApi.tasks.count, {}, { signal: ac.signal })).rejects.toThrow(/aborted/i);
    await new Promise((r) => setTimeout(r, 60));
    expect(ws5.readyState).toBe(FakeWs.CLOSED);

    // 6. Pre-socket getToken failure during background auto-warm does NOT trigger a reconnect retry loop
    FakeWs.instances = [];
    let tokenCalls = 0;
    const c6 = createAndromedusClient({
      url: "https://api.andromedus.dev",
      project: "acme",
      WebSocket: FakeWs as any,
      fetch: mockFetch,
      lifecycle: { subscribe: () => () => {} },
      pingIntervalMs: 0,
      idleCloseMs: 100,
      baseBackoffMs: 10,
      maxBackoffMs: 15,
      getToken: async () => {
        tokenCalls += 1;
        // Call 1: 1st HTTP call. Call 2: background auto-warm openConnection (fail it). Call 3: 2nd HTTP call.
        if (tokenCalls === 2) throw new Error("transient token failure");
        return null;
      },
    });
    await c6.query(anyApi.tasks.count, {});
    await expect(c6.query(anyApi.tasks.list, {})).rejects.toThrow(/transient token failure/);
    await new Promise((r) => setTimeout(r, 60));
    expect(tokenCalls).toBe(2);
    expect(FakeWs.instances).toHaveLength(0);
    expect(c6.getStatus()).toBe("idle");
  });

  test("CLI --region validates location hints and forwards them to sandbox provisioning and launch plans", async () => {
    expect(parseLocationHint(undefined)).toBeUndefined();
    expect(parseLocationHint("APAC-NE")).toBe("apac-ne");
    expect(parseLocationHint("apac-se")).toBe("apac-se");
    expect(parseLocationHint("WEUR")).toBe("weur");
    expect(() => parseLocationHint("mars")).toThrow(/Invalid --region/);
    expect(() => parseLocationHint(true)).toThrow(/Invalid --region/);

    const bodies: Array<Record<string, unknown>> = [];
    const fakeFetch = async (_input: unknown, init?: RequestInit) => {
      bodies.push(JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>);
      return new Response(
        JSON.stringify({
          project: { id: "p1", slug: "dev-test", edgeUrl: "https://api.andromedus.dev" },
          credentials: { publishableKey: "and_pk_1", secretKey: "and_sk_1", signingSecret: "and_jwt_1" },
          claim: { token: "and_claim_1", url: "https://andromedus.dev/claim/1" },
        }),
        { status: 201, headers: { "content-type": "application/json" } },
      );
    };

    await provisionCloudSandbox("https://andromedus.dev", "eu-app", fakeFetch as any, "guest", undefined, undefined, undefined, "weur");
    await provisionCloudSandbox("https://andromedus.dev", "auto-app", fakeFetch as any, "guest");
    expect(bodies[0]?.locationHint).toBe("weur");
    expect("locationHint" in (bodies[1] ?? {})).toBe(false);

    const cwd = mkdtempSync(join(tmpdir(), "andromedus-region-plan-"));
    try {
      writeFileSync(
        join(cwd, "andromedus.json"),
        JSON.stringify({ access: "private", auth: "managed", hosting: { enabled: true } }),
      );
      const out: string[] = [];
      const codeOk = await runCli(["launch", "--plan", "--region", "apac", "--json"], {
        cwd,
        env: {},
        stdout: (line) => out.push(line),
      });
      expect(codeOk).toBe(0);
      expect(JSON.parse(out.at(-1)!)).toMatchObject({ ok: true, region: "apac", approvalRequired: true });

      const errOut: string[] = [];
      const codeBad = await runCli(["launch", "--plan", "--region", "invalid-region", "--json"], {
        cwd,
        env: {},
        stdout: (line) => errOut.push(line),
      });
      expect(codeBad).toBe(1);
      expect(JSON.parse(errOut.at(-1)!)).toMatchObject({ ok: false, code: "INVALID_REGION" });
    } finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  });
});
