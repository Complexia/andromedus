import { sampleStreamValue, decayStreamCorrection } from "./stream-motion.js";
import { test, expect } from "bun:test";
import { AndromedusClient } from "./client.js";
import { startLocalDevServer } from "./dev-server.js";
import { createLiveServer } from "./server.js";
import { nextStreamDeadline, StreamPacing, streamSender } from "./stream-sender.js";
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

test("visual interpolation, bounded prediction and frame-independent reconciliation", () => {
  const a = { timeMs: 100, value: 8 },
    b = { timeMs: 140, value: 4 };
  expect(sampleStreamValue(a, b, 20)).toBe(8);
  expect(sampleStreamValue(a, b, 120)).toBe(6);
  expect(sampleStreamValue(a, b, 200)).toBe(4);
  expect(sampleStreamValue(a, b, 200, 20)).toBe(2);
  expect(sampleStreamValue(a, b, 10000, 20)).toBe(2);
  expect(sampleStreamValue(a, a, 120, 20)).toBe(8);
  expect(decayStreamCorrection(-8, 50, 50)).toBe(-4);
  expect(
    decayStreamCorrection(decayStreamCorrection(8, 20, 50), 30, 50),
  ).toBeCloseTo(4);
  expect(decayStreamCorrection(8, 20, 0)).toBe(0);
});

test("mixed stream clients receive full sender identities across a subscription reset", async () => {
  const dev = await startLocalDevServer({
    port: 0,
    dbPath: ":memory:",
    functionsDir: false,
    project: "mixed",
  });
  const clients: AndromedusClient[] = [];
  try {
    const server = createLiveServer({
      url: dev.url,
      project: "mixed",
      secretKey: dev.credentials.secretKey,
    });
    const seen: string[] = [];
    let ready = 0;
    const wait = async (test: () => boolean) => {
      for (let i = 0; i < 150 && !test(); i++) await Bun.sleep(10);
      expect(test()).toBe(true);
    };
    const subscribe = (client: AndromedusClient, id: string) =>
      client.stream("race", {
        hz: 30,
        onBatch(batch) {
          for (const s of batch)
            seen.push(id + "/" + s.userId + "/" + s.data[0]);
        },
      });
    for (const id of ["driver", "modern", "legacy"]) {
      const { token } = await server.tokens.create({ user: { id } });
      clients.push(
        new AndromedusClient({
          url: dev.url,
          project: "mixed",
          publishableKey: dev.credentials.publishableKey,
          token,
          compactStreams: id !== "legacy",
          onSubscribed: () => {
            ready++;
          },
        }),
      );
    }
    const driver = subscribe(clients[0]!, "driver");
    const modern = subscribe(clients[1]!, "modern");
    subscribe(clients[2]!, "legacy");
    await wait(() => ready === 3);
    for (let i = 0; i < 4; i++) {
      if (i === 2) {
        modern.close();
        subscribe(clients[1]!, "modern");
        await wait(() => ready === 4);
      }
      expect(driver.send(Uint8Array.of(i))).toBe(true);
      await wait(() => seen.length === 2 * (i + 1));
      expect(seen.slice(-2).sort()).toEqual([
        "legacy/driver/" + i,
        "modern/driver/" + i,
      ]);
    }
  } finally {
    for (const c of clients) c.dispose();
    await dev.close();
  }
});

test("backlog keeps one replaceable sample, with no replay after a credential change or expiration", async () => {
  const sent: number[] = [];
  const socket = {
    bufferedAmount: 39,
    send(frame: string | Uint8Array) {
      if (typeof frame !== "string") sent.push(frame[frame.length - 1]!);
    },
  };
  let token = "one";
  const sender = streamSender(streamHeader("auth:stream:race"), 30, () => socket, () => token);
  try {
    const point = Uint8Array.of(0);
    for (let i = 1; i <= 8; i++) {
      point[0] = i;
      expect(sender.send(point)).toBe(true);
    }
    point.fill(0);
    await Bun.sleep(55);
    expect(sent).toEqual([]);
    socket.bufferedAmount = 0;
    await Bun.sleep(60);
    expect(sent).toEqual([8]);
    socket.bufferedAmount = 40;
    sender.send(Uint8Array.of(9));
    token = "two";
    socket.bufferedAmount = 0;
    await Bun.sleep(60);
    expect(sent).toEqual([8]);
    socket.bufferedAmount = 1;
    sender.send(Uint8Array.of(10));
    await Bun.sleep(330);
    socket.bufferedAmount = 0;
    await Bun.sleep(60);
    expect(sent).toEqual([8]);
    sender.send(Uint8Array.of(11));
    expect(sent).toEqual([8, 11]);
  } finally {
    sender.clear();
  }
});

test("hidden congestion coalesces across rooms and releases only the latest position", async () => {
  const calls: (string | number)[] = [];
  const socket = { send(data: string | Uint8Array) {
    calls.push(typeof data === "string" ? data : data.at(-1)!);
  }};
  const pacing = new StreamPacing();
  const senders = Array.from({ length: 15 }, (_, i) =>
    streamSender(streamHeader("auth:stream:r" + i), 30, () => socket, () => "one", pacing));
  try {
    senders.forEach((sender, i) => sender.send(Uint8Array.of(i)));
    expect(calls).toEqual([0, 1, 2, 3, 4, 5, 6, "ping", 7, 8, 9, 10, 11, 12, 13]);
    const replacement = { send: socket.send };
    expect(pacing.blocked(replacement, performance.now())).toBe(false);
    pacing.pong(replacement);
    expect(pacing.blocked(socket, performance.now())).toBe(true);
    senders[14]!.send(Uint8Array.of(15));
    pacing.pong(socket);
    await Bun.sleep(100);
    expect(calls.slice(15)).toEqual([15, "ping"]);
  } finally {
    for (const sender of senders) sender.clear();
  }
});

test("a missing transport pong cannot block a socket indefinitely", () => {
  const socket = { send() {} };
  const pacing = new StreamPacing();
  for (let i = 0; i < 14; i++) pacing.wrote(socket, 50);
  expect(pacing.blocked(socket, 1049)).toBe(true);
  expect(pacing.blocked(socket, 1050)).toBe(false);
});

test("a full room moves just the rotating stream while a second tab stays independent", async () => {
  const dev = await startLocalDevServer({ port: 0, dbPath: ":memory:", functionsDir: false, project: "full" });
  const clients: AndromedusClient[] = [];
  try {
    const server = createLiveServer({ url: dev.url, project: "full", secretKey: dev.credentials.secretKey });
    const { token } = await server.tokens.create({ user: { id: "driver" } });
    const seen = new Set<number>();
    const errors: string[] = [];
    let ready = 0;
    const join = (i: number) => {
      const client = new AndromedusClient({
        url: dev.url, project: "full", publishableKey: dev.credentials.publishableKey, token,
        tokenRotation: "reconnect-overlap", strictFrames: true, onReady: () => ready++,
      });
      clients.push(client);
      client.onError(e => errors.push(e.message));
      return client.stream("race", { onBatch: () => { seen.add(i); } });
    };
    const player = join(0);
    for (let i = 1; i < 32; i++) join(i);
    for (let i = 0; i < 200 && ready < 32; i++) await Bun.sleep(10);
    expect(ready).toBe(32);
    await clients[0]!.refreshAuth();
    expect(ready).toBe(33);
    expect(player.send(Uint8Array.of(1))).toBe(true);
    for (let i = 0; i < 100 && seen.size < 31; i++) await Bun.sleep(10);
    expect(errors).toEqual([]);
    expect(seen.size).toBe(31);
    expect(seen.has(0)).toBe(false);
  } finally {
    for (const client of clients) client.dispose();
    await dev.close();
  }
});
