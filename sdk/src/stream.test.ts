import { test, expect } from "bun:test";
import { AndromedusClient } from "./client.js";
import { startLocalDevServer } from "./dev-server.js";
import { createLiveServer } from "./server.js";
import { nextStreamDeadline, streamSender } from "./stream-sender.js";
import { streamHeader } from "./stream.js";

test("authenticated stream sends only current binary state over the existing socket", async () => {
  const dev = await startLocalDevServer({ port: 0, dbPath: ":memory:", functionsDir: false, project: "race" });
  const clients: AndromedusClient[] = [];
  try {
    const server = createLiveServer({ url: dev.url, project: "race", secretKey: dev.credentials.secretKey });
    const received: string[] = [];
    let ready = 0;
    const join = async (id: string, room = "race") => {
      const { token } = await server.tokens.create({ user: { id }, topics: ["auth:stream:locked:" + room] });
      const client = new AndromedusClient({
        url: dev.url, project: "race", publishableKey: dev.credentials.publishableKey, token,
        onSubscribed: () => { ready++; },
      });
      clients.push(client);
      return client.stream(room, { hz: 20, restricted: true, onBatch: samples => {
        for (const s of samples) received.push(id + ":" + s.userId + ":" + s.data.join("-"));
      } });
    };
    const player = await join("ada");
    await join("bob");
    await join("other", "elsewhere");
    for (let i = 0; ready < 3 && i < 100; i++) await Bun.sleep(10);
    expect(ready).toBe(3);
    expect(() => player.send(new Uint8Array(513))).toThrow();
    const data = Uint8Array.of(255, 0);
    for (let i = 0; i <= 99; i++) {
      data[1] = i;
      expect(player.send(data)).toBe(true);
    }
    data.fill(0);
    await Bun.sleep(180);
    expect(received).toEqual(["bob:ada:255-0", "bob:ada:255-99"]);
    player.close();
    expect(player.send(data)).toBe(false);
  } finally {
    for (const c of clients) c.dispose();
    await dev.close();
  }
});

test("30 Hz pacing retains fractional deadlines without catch-up bursts", () => {
  const interval = 1000 / 30;
  let due = nextStreamDeadline(0, 100, interval);
  for (let i = 1; i < 900; i++) {
    // Simulate rounding to a whole millisecond and occasional timer jitter.
    const sent = Math.ceil(due) + (i % 5 === 0 ? 2 : 0);
    due = nextStreamDeadline(due, sent, interval);
    expect(due - sent).toBeGreaterThanOrEqual(interval - 4 - 0.001);
  }
  expect(due).toBeCloseTo(30100, 4);
  expect(nextStreamDeadline(due, 90000, interval)).toBe(90000 + interval);
});

test("a queued frame cannot cross a socket, credential or backpressure boundary", async () => {
  const frames: Uint8Array[] = [];
  const socket = () => ({
    send(frame: string | Uint8Array) {
      if (typeof frame === "string") throw new Error("Expected a binary frame");
      frames.push(frame);
    },
  });
  let active: ReturnType<typeof socket> | null = socket();
  let credential = "initial";
  const sender = streamSender(streamHeader("auth:stream:x"), 20, () => active, () => credential);
  const bytes = Uint8Array.of(1);
  for (const change of [() => { active = socket(); }, () => { credential = "next"; }, () => { active = null; }]) {
    const before = frames.length;
    expect(sender.send(bytes)).toBe(true);
    bytes[0] = bytes[0]! + 1;
    expect(sender.send(bytes)).toBe(true);
    change();
    await Bun.sleep(80);
    expect(frames).toHaveLength(before + 1);
  }
  expect(frames.map(f => f.at(-1))).toEqual([1, 2, 3]);
  expect(sender.send(bytes)).toBe(false);
  sender.clear();
});
