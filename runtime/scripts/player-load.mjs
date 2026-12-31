// Node 22.13+, after building ../sdk. No provider credentials or network egress.
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { startLocalDevServer } from "../../sdk/dist/dev-server.js";
import { createLiveServer } from "../../sdk/dist/server.js";
import { AndromedusClient } from "../../sdk/dist/client.js";

const roomSize = 10, hz = 10, seconds = 10;
async function play(n) {
  const project = "race";
  const dev = await startLocalDevServer({ project, host: "127.0.0.1", port: 0,
    dbPath: ":memory:", persistCredentials: false, functionsDir: false });
  const server = createLiveServer({ project, url: dev.url, secretKey: dev.credentials.secretKey });
  const clients = [], peers = [], delays = [], errors = new Set();
  let ready = 0, sends = 0, frames = 0, bytes = 0, final = 0;
  class Counted extends WebSocket {
    constructor(...args) {
      super(...args);
      this.addEventListener("message", ({ data }) => {
        if (typeof data !== "string") bytes += data.byteLength;
      });
    }
    send(frame) {
      if (typeof frame !== "string") frames++;
      super.send(frame);
    }
  }
  const join = async i => {
    const room = "room" + Math.floor(i / roomSize);
    const id = "p" + i;
    const { token } = await server.tokens.create({ user: { id }, topics: ["auth:stream:locked:" + room] });
    const client = new AndromedusClient({ project, url: dev.url, token,
      publishableKey: dev.credentials.publishableKey, WebSocket: Counted,
      onSubscribed: () => ready++ });
    clients.push(client);
    client.onError(e => errors.add(e.code + ": " + e.message));
    const last = new Map();
    peers[i] = client.stream(room, { restricted: true, hz, onBatch(batch) {
      const now = performance.now();
      for (const { userId, data } of batch) {
        if (userId === id) continue;
        const v = new DataView(data.buffer, data.byteOffset, data.byteLength);
        const from = v.getUint32(8), tick = v.getUint32(12);
        if ("p" + from !== userId || Math.floor(from / roomSize) !== Math.floor(i / roomSize)
          || tick <= (last.get(from) ?? -1)) errors.add("invalid delivery");
        last.set(from, tick);
        delays.push(now - v.getFloat64(0));
        if (tick === hz * seconds - 1) final++;
      }
    }});
  };
  try {
    for (let i = 0; i < n; i += 20) {
      await Promise.all(Array.from({ length: 20 }, (_, j) => join(i + j)));
      for (let tries = 0; ready < i + 20 && tries < 500; tries++) await sleep(10);
      assert.equal(ready, i + 20, [...errors].join(","));
    }
    const start = performance.now() + 100;
    await Promise.all(peers.map(async (stream, i) => {
      const data = new Uint8Array(16), v = new DataView(data.buffer);
      v.setUint32(8, i);
      for (let t = 0; t < seconds * hz; t++) {
        await sleep(Math.max(0, start + (t + i / n) * 1000 / hz - performance.now()));
        v.setFloat64(0, performance.now());
        v.setUint32(12, t);
        if (stream.send(data)) sends++;
      }
    }));
    const elapsedMs = Math.round(performance.now() - start);
    await sleep(700);
    delays.sort((a,b) => a-b);
    const percentile = p => +delays[Math.floor(delays.length * p)]?.toFixed(2);
    console.log(JSON.stringify({ n, roomSize, hz, seconds, elapsedMs, ready, sends, frames,
      delivered: delays.length, expected: n * seconds * hz * (roomSize - 1), bytes, final,
      p50: percentile(.5), p95: percentile(.95), p99: percentile(.99), errors: [...errors] }));
    assert.equal(final, n * (roomSize - 1));
    assert.equal(errors.size, 0);
  } finally {
    for (const client of clients) client.dispose();
    await dev.close();
  }
}
for (const n of [100, 500, 1000]) await play(n);
