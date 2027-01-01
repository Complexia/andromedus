import { expect, test } from "bun:test";
import { selectStreamRoute } from "./stream-placement";
import { measureStreamRoutes } from "./stream-probe";
import type { WebSocketLike } from "./types";

const routes = [
  { hub: "shard-0", locationHint: "oc" },
  { hub: "shard-1", locationHint: "wnam" },
] as const;
const report = (...times: number[]) =>
  times.map((rttMs, i) => ({ hub: routes[i]!.hub, rttMs }));

test("balances worst and median against the first participant's preferred authority", () => {
  const { selected, firstPlayer } = selectStreamRoute(routes, [
    report(10, 88),
    report(20, 84),
    report(240, 70),
  ]);
  expect(selected).toMatchObject({
    hub: "shard-1",
    locationHint: "wnam",
    medianMs: 84,
    worstMs: 88,
  });
  expect(firstPlayer).toMatchObject({
    hub: "shard-0",
    medianMs: 20,
    worstMs: 240,
  });
  expect(
    selectStreamRoute([...routes].reverse(), [report(40, 60), report(60, 40)])
      .selected.hub,
  ).toBe("shard-0");
  expect(
    selectStreamRoute(routes, [report(50, 1), report(23)]).selected.hub,
  ).toBe("shard-0");
});
test("rejects invalid, duplicate, excessive and disjoint reports", () => {
  for (const reports of [
    [],
    [[]],
    [report(NaN)],
    [report(-1)],
    [report(Infinity)],
    [report(1), report(2, 3).slice(1)],
    [report(1).concat(report(2))],
    [[{ hub: "shard-5", rttMs: 2 }]],
    Array(33).fill(report(3)),
  ])
    expect(() => selectStreamRoute(routes, reports)).toThrow();
  expect(() =>
    selectStreamRoute([...routes, ...routes], [report(1, 2)]),
  ).toThrow();
});
test("times out a stalled shard, sends credentials only in subprotocols and closes both probes", async () => {
  const sockets: Socket[] = [];
  class Socket implements WebSocketLike {
    readyState = 1;
    message?: (e: { data: string }) => void;
    constructor(
      public url: string,
      public protocols?: string | string[],
    ) {
      sockets.push(this);
      if (sockets.length === 1)
        queueMicrotask(() =>
          this.message?.({ data: '{"type":"hello","hub":"shard-0"}' }),
        );
    }
    send() {
      queueMicrotask(() => this.message?.({ data: "pong" }));
    }
    close() {
      this.readyState = 3;
    }
    addEventListener(type: string, listener: (e: any) => void) {
      if (type === "message") this.message = listener;
    }
  }
  const results = await measureStreamRoutes(
    {
      url: "https://example.org",
      project: "game",
      publishableKey: "publishable",
      WebSocket: Socket,
      timeoutMs: 30,
    },
    routes.map((r) => ({
      ...r,
      probe: true,
      token: "secret",
      expiresAt: Date.now() + 5000,
    })),
  );
  expect(results.map((r) => r.hub)).toEqual(["shard-0"]);
  expect(sockets.map((s) => s.readyState)).toEqual([3, 3]);
  expect(sockets[0]!.url).toBe(
    "wss://example.org/v1/projects/game/ws?hub=shard-0",
  );
  expect(sockets[0]!.protocols).toContain("durango-live.auth.secret");
});

test("probe retries only a failed transport, keeps route order and closes each attempt", async () => {
  const opens: string[] = [],
    closed: string[] = [];
  class Socket implements WebSocketLike {
    readyState = 1;
    hub: string;
    listeners = new Map<string, (e: any) => void>();
    constructor(url: string) {
      this.hub = new URL(url).searchParams.get("hub")!;
      const first = !opens.includes(this.hub);
      opens.push(this.hub);
      queueMicrotask(() => {
        if (this.hub === "shard-0" && first) this.listeners.get("error")!({});
        else this.message(JSON.stringify({ type: "hello", hub: this.hub }));
      });
    }
    message(data: string) {
      this.listeners.get("message")!({ data });
    }
    send() {
      queueMicrotask(() => this.message("pong"));
    }
    close() {
      closed.push(this.hub);
    }
    addEventListener(type: string, listener: (e: any) => void) {
      this.listeners.set(type, listener);
    }
  }
  const opts = {
    url: "https://example.org",
    project: "game",
    publishableKey: "pk",
    WebSocket: Socket,
    timeoutMs: 1200,
  };
  const tickets = routes.map((r) => ({
    ...r,
    probe: true as const,
    token: "ticket",
    expiresAt: Date.now() + 5000,
  }));
  expect((await measureStreamRoutes(opts, tickets)).map((r) => r.hub)).toEqual([
    "shard-0",
    "shard-1",
  ]);
  expect(opens).toEqual(["shard-0", "shard-1", "shard-0"]);
  expect(closed.sort()).toEqual(opens.sort());
  opens.length = 0;
  expect(
    (await measureStreamRoutes({ ...opts, retry: false }, tickets)).map(
      (r) => r.hub,
    ),
  ).toEqual(["shard-1"]);
  expect(opens.length).toBe(2);
  expect(
    await measureStreamRoutes(
      opts,
      tickets.map((t) => ({ ...t, expiresAt: 0 })),
    ),
  ).toEqual([]);
  expect(opens.length).toBe(2);
});

test("ordered pings can overlap without receiving the first pong", async () => {
  class Socket implements WebSocketLike {
    readyState = 1;
    sent = 0;
    message?: (e: { data: string }) => void;
    constructor() {
      queueMicrotask(() =>
        this.message?.({ data: '{"type":"hello","hub":"shard-0"}' }),
      );
    }
    send() {
      if (++this.sent === 3)
        queueMicrotask(() => {
          for (let i = 0; i < 3; i++) this.message?.({ data: "pong" });
        });
    }
    close() {
      this.readyState = 3;
    }
    addEventListener(type: string, listener: (e: any) => void) {
      if (type === "message") this.message = listener;
    }
  }
  const results = await measureStreamRoutes(
    {
      url: "https://example.org",
      project: "game",
      publishableKey: "pk",
      WebSocket: Socket,
      timeoutMs: 400,
    },
    [
      {
        ...routes[0],
        probe: true,
        token: "ticket",
        expiresAt: Date.now() + 5000,
      },
    ],
  );
  expect(results[0]?.hub).toBe("shard-0");
});

test("simultaneous probes share identical live work only and return independent results", async () => {
  let opens = 0, closes = 0;
  class Socket implements WebSocketLike {
    readyState = 1;
    message?: (e: { data: string }) => void;
    constructor() {
      opens++;
      queueMicrotask(() => this.message?.({ data: '{"type":"hello","hub":"shard-0"}' }));
    }
    send() { queueMicrotask(() => this.message?.({ data: "pong" })); }
    close() { closes++; }
    addEventListener(type: string, listener: (e: any) => void) {
      if (type === "message") this.message = listener;
    }
  }
  const options = { url: "https://example.org", project: "game", publishableKey: "pk", WebSocket: Socket };
  const ticket = { ...routes[0]!, probe: true as const, token: "shared", expiresAt: Date.now() + 60000 };
  const group = await Promise.all(Array.from({ length: 8 }, () => measureStreamRoutes(options, [{ ...ticket }])));
  expect(opens).toBe(1);
  expect(closes).toBe(1);
  expect(group[0]![0]).toEqual(group[1]![0]);
  expect(group[0]![0]).not.toBe(group[1]![0]);
  await Promise.all([
    measureStreamRoutes(options, [ticket]),
    measureStreamRoutes(options, [{ ...ticket, token: "another" }]),
    measureStreamRoutes({ ...options, publishableKey: "another" }, [ticket]),
    measureStreamRoutes({ ...options, project: "other" }, [ticket]),
    measureStreamRoutes({ ...options, retry: false }, [ticket]),
    measureStreamRoutes({ ...options, timeoutMs: 2000 }, [ticket]),
    measureStreamRoutes({ ...options, WebSocket: class extends Socket {} }, [ticket]),
    measureStreamRoutes(options, [{ ...ticket, expiresAt: ticket.expiresAt - 1000 }]),
  ]);
  expect(opens).toBe(9);
  expect(closes).toBe(9);
});
