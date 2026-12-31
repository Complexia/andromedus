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
