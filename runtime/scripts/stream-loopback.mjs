import { setTimeout as sleep } from "node:timers/promises";
import assert from "node:assert/strict";
import { pathToFileURL, fileURLToPath } from "node:url";
import { resolve } from "node:path";

// Exercise a trusted SDK build against its own loopback server. For
// comparison, pass a path to an unpacked SDK's dist directory.
const stress = process.argv.includes("--stress");
const path =
  pathToFileURL(
    resolve(
      process.argv.slice(2).find(arg => arg !== "--stress") ??
        fileURLToPath(new URL("../../sdk/dist", import.meta.url)),
    ),
  ).href + "/";
const { startLocalDevServer } = await import(path + "dev-server.js");
const { createLiveServer } = await import(path + "server.js");
const { AndromedusClient } = await import(path + "client.js");
async function run(hz, n, condition, seconds) {
  const [jitter, probability] = condition === "stress" ? [38, 0.09] : [24, 0.06];
  const dev = await startLocalDevServer({
    port: 0,
    host: "127.0.0.1",
    project: "trial",
    dbPath: ":memory:",
    persistCredentials: false,
    functionsDir: false,
  });
  const clients = [],
    transit = [],
    waits = [],
    gaps = [],
    errors = [];
  const server = createLiveServer({
    url: dev.url,
    project: "trial",
    secretKey: dev.credentials.secretKey,
  });
  let ready = 0,
    attempts = 0,
    writes = 0,
    bytes = 0,
    frames = 0,
    seq = 0;
  const stamps = new Map();
  class Measured extends WebSocket {
    constructor(...args) {
      super(...args);
      this.addEventListener("message", (e) => {
        if (typeof e.data !== "string") {
          bytes += e.data.byteLength;
          frames++;
        }
      });
    }
    backlog = [];
    seed = ++seq * 31;
    random() {
      return (this.seed = (this.seed * 16807) % 2147483647) / 2147483647;
    }
    send(f) {
      if (typeof f === "string") return super.send(f);
      const copy = f.slice();
      const view = new DataView(copy.buffer, copy.byteOffset + 2 + copy[1], 16);
      // Synthetic upstream jitter plus an occasional 0–55 ms
      // stall. Drain in order like a single WebSocket under congestion.
      const delay =
        condition === "loopback"
          ? 0
          : this.random() * jitter +
            (this.random() < probability ? this.random() * 55 : 0);
      const dispatch = () => {
        writes++;
        stamps.set(view.getUint32(8), performance.now());
        super.send(copy);
      };
      if (!delay) return dispatch();
      const queued = { dispatch, ready: false };
      this.backlog.push(queued);
      setTimeout(() => {
        queued.ready = true;
        while (this.backlog[0]?.ready) this.backlog.shift().dispatch();
      }, Math.ceil(delay));
    }
  }
  try {
    const peers = await Promise.all(
      Array.from({ length: n }, async (_, i) => {
        const id = "driver" + i;
        const { token } = await server.tokens.create({
          user: { id },
          topics: ["auth:stream:locked:r0"],
        });
        const client = new AndromedusClient({
          url: dev.url,
          project: "trial",
          publishableKey: dev.credentials.publishableKey,
          token,
          WebSocket: Measured,
          onSubscribed: () => ready++,
        });
        client.onError((e) => errors.push(e.code));
        clients.push(client);
        const last = new Map();
        const stream = client.stream("r0", {
          restricted: true,
          hz,
          onBatch: (batch) => {
            const now = performance.now();
            // Each test client has a distinct identity. Count only
            // separately delivered positions, never extra records in a frame.
            const seen = new Set();
            for (const { userId, data } of batch) {
              assert(!seen.has(userId));
              seen.add(userId);
              if (userId === id) continue;
              const view = new DataView(
                  data.buffer,
                  data.byteOffset,
                  data.byteLength,
                ),
                key = view.getUint32(8);
              assert(key % n !== i && userId === "driver" + (key % n));
              assert(key > (last.get(userId)?.key ?? -1));
              transit.push(now - view.getFloat64(0));
              waits.push(now - stamps.get(key));
              if (last.has(userId)) gaps.push(now - last.get(userId).now);
              last.set(userId, { now, key, tick: Math.floor(key / n) });
            }
          },
        });
        return { stream, last };
      }),
    );
    for (let i = 0; ready < n && i < 500; i++) await sleep(10);
    assert.equal(ready, n);
    const ticks = seconds * hz;
    const start = performance.now() + 30;
    await Promise.all(
      peers.map(async ({ stream }, i) => {
        const data = new Uint8Array(16),
          view = new DataView(data.buffer);
        for (let t = 0; t < ticks; t++) {
          await sleep(
            Math.max(
              0,
              Math.round(start + ((t + i / n) * 1000) / hz - performance.now()),
            ),
          );
          view.setFloat64(0, performance.now());
          view.setUint32(8, t * n + i);
          if (stream.send(data)) attempts++;
        }
      }),
    );
    await sleep(300);
    let final = 0;
    for (const { last } of peers)
      for (const { tick } of last.values()) if (tick === ticks - 1) final++;
    for (const values of [transit, waits, gaps]) values.sort((a, b) => a - b);
    const q = (series, p) => +series[Math.floor(series.length * p)].toFixed(2);
    console.log(
      JSON.stringify({
        hz,
        n,
        condition,
        seconds,
        attempts,
        writes,
        delivered: transit.length,
        pct: +((transit.length * 100) / (ticks * n * (n - 1))).toFixed(2),
        median: q(transit, 0.5),
        p95: q(transit, 0.95),
        relayP95: q(waits, 0.95),
        gapP95: q(gaps, 0.95),
        gapP99: q(gaps, 0.99),
        bytesSec: Math.round(bytes / n / seconds),
        framesSec: Math.round(frames / n / seconds),
        final,
        errors: errors.length,
      }),
    );
    assert.equal(final, n * (n - 1));
    assert(!errors.length);
  } finally {
    for (const c of clients) c.dispose();
    await dev.close();
  }
}
if (stress) {
  await run(30, 32, "stress", 45);
} else {
  for (const [hz, n, condition] of [
    [30, 8, "loopback"],
    [30, 8, "jitter"],
    [20, 8, "jitter"],
    [30, 32, "jitter"],
    [10, 8, "jitter"],
  ])
    await run(hz, n, condition, 15);
}
