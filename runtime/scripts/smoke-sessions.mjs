// Build ../sdk first. Real worker, authenticated clients, persisted SQLite,
// and a hard restart between commands. No provider credentials are used.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { appendFileSync, cpSync, mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { createClientToken } from "../../sdk/dist/server.js";
import { createAndromedusClient } from "../../sdk/dist/client.js";
import { anyApi } from "../../sdk/dist/functions.js";
import { openOptimisticSession, openSession } from "../../sdk/dist/sessions.js";
import { runCli } from "../../sdk/dist/cli.js";

const root = fileURLToPath(new URL("../", import.meta.url));
const api = "https://api.andromedus.dev";
const slug = "sessions";
const key = randomUUID(),
  pk = randomUUID();
const hash = (token) => createHash("sha256").update(token).digest("hex");
const modes = ["--rematches", "--rounds", "--settlement", "--slow", "--coarse", "--steady", "--batches"].filter((flag) =>
  process.argv.includes(flag),
);
assert.ok(modes.length <= 1, "choose one Sessions measurement mode");
const cwd = mkdtempSync(join(root, ".smoke-sessions-"));
const [mode] = modes;
const adaptive = process.argv.includes("--adaptive");
assert.ok(!adaptive || mode === "--rematches", "--adaptive requires --rematches");
const settlement = mode === "--settlement";
const steady = mode && mode !== "--batches";
const countUsage = Boolean(mode);
const config = {
  ...(countUsage && { ownerId: "bench", usageMode: "enforce", updatedAt: new Date().toISOString() }),
  id: "one",
  slug,
  limits: { maxShards: 4 },
  shardConfig: { strategy: "manual", shardCount: 2 },
  allowedOrigins: ["https://example.org"],
  authConfig: { mode: "mixed", allowAnonymous: false },
  signingSecret: randomUUID(),
  apiKeys: [
    { id: "owner", role: "server", keyHash: hash(key) },
    { id: "pub", role: "publishable", keyHash: hash(pk) },
  ],
};
const source = await build({
  // Instrument only the local comparison. Include hub bookkeeping writes
  // visible to SQL cursors. Billed GB-s still need hosted metrics.
  ...(countUsage
    ? {
        stdin: {
          resolveDir: join(root, "src"),
          contents: `
    import worker from "./index";
    export * from "./index";
    import { DurangoLiveHub } from "./hub-do";
    import { LiveUsage } from "./index";
    export class AccountProbe extends LiveUsage {
      constructor(ctx, env) {
        super(ctx, env);
        // The ledger can hibernate between rematches. Keep the test-only
        // count in its transaction and exclude the probe's own writes.
        const kv = ctx.storage.kv;
        this.save = kv.put.bind(kv, "probe:writes");
        this.read = () => kv.get("probe:writes") ?? 0;
        for (const name of ["put", "delete"]) {
          const fn = ctx.storage.kv[name].bind(ctx.storage.kv);
          Object.defineProperty(ctx.storage.kv, name, {value: (...args) => {
            const result = fn(...args);
            if (name === "put" || result) this.save(this.read() + 1);
            return result;
          }});
        }
      }
      counts() {
        const writes = this.read();
        this.save(0);
        return { accountWrites: writes, settled: this.ctx.storage.kv.get("live")?.units?.messages ?? 0 };
      }
    }
    export class SessionProbe extends DurangoLiveHub {
      constructor(ctx, env) {
        // Count storage calls invisible to SQL cursors. Native methods
        // require their original receiver, including the context itself.
        const counters = { upgrades: 0, alarmSets: 0, kvWrites: 0, kvReads: 0 };
        const count = (obj, name, key) => {
          const fn = obj[name].bind(obj);
          Object.defineProperty(obj, name, {value(...args) {
            counters[key]++;
            return fn(...args);
          }});
        };
        count(ctx.storage, "setAlarm", "alarmSets");
        count(ctx.storage.kv, "put", "kvWrites");
        count(ctx.storage.kv, "delete", "kvWrites");
        count(ctx.storage.kv, "get", "kvReads");
        super(ctx, env);
        this.counters = counters;
      }
      measure(query, cursor) {
        this.readCount = (this.readCount ?? 0) + cursor.rowsRead;
        this.writeCount = (this.writeCount ?? 0) + cursor.rowsWritten;
        super.measure(query, cursor);
      }
      async fetch(request) {
        if (request.headers.get("upgrade")?.toLowerCase() === "websocket") this.counters.upgrades++;
        return super.fetch(request);
      }
      async webSocketMessage(ws, message) {
        this.messages = (this.messages ?? 0) + 1;
        return super.webSocketMessage(ws, message);
      }
      async alarm() {
        this.alarms = (this.alarms ?? 0) + 1;
        return super.alarm();
      }
      async counts(settle) {
        if (settle) await this.recordEdgeHitsRpc(this.core.getRuntimeContext(), 0, true);
        else this.core.flushDeferredObservability();
        const result = { ...this.counters, messages: this.messages, alarms: this.alarms,
          reads: this.readCount, writes: this.writeCount };
        for (const key of Object.keys(this.counters)) this.counters[key] = 0;
        this.messages = this.alarms = this.readCount = this.writeCount = 0;
        return result;
      }
    }
    export default { async fetch(request, env, ctx) {
      if (new URL(request.url).pathname === "/counts") {
        const hub = env.LIVE_HUB.get(env.LIVE_HUB.idFromName("proj:one:hub:global"));
        const ledger = env.LIVE_USAGE.get(env.LIVE_USAGE.idFromName("account:bench"));
        return Response.json({ ...await hub.counts(new URL(request.url).searchParams.has("settle")), ...await ledger.counts() });
      }
      return worker.fetch(request, env, ctx);
    }};
  `,
        },
      }
    : { entryPoints: [join(root, "src/index.ts")] }),
  write: false,
  bundle: true,
  format: "esm",
  external: ["cloudflare:workers"],
});
function boot() {
  return new Miniflare(
    convertV4MiniflareOptions({
      modules: true,
      script: source.outputFiles[0].text,
      compatibilityDate: "2026-08-01",
      bindings: { DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]) },
      workerLoaders: { FUNCTION_LOADER: {} },
      resourcePersistencePath: join(cwd, ".sqlite"),
      durableObjects: {
        LIVE_HUB: { className: countUsage ? "SessionProbe" : "DurangoLiveHub", useSQLite: true },
        LIVE_USAGE: { className: countUsage ? "AccountProbe" : "LiveUsage", useSQLite: true },
      },
    }),
  );
}
let mf = boot();
let room = "trial";
const user = async (id, nowSeconds) => {
  const token = await createClientToken({
    secret: config.signingSecret,
    user: { id },
    nowSeconds,
    expiresInSeconds: 300,
  });
  return async (path, command, expected = 200, hub = "global") => {
    const args = { room };
    if (command) Object.assign(args, { version: path + "-1", command });
    const res = await mf.dispatchFetch(
      api + "/v1/projects/" + slug + "/fn/" + (command ? "mutation" : "query"),
      {
        method: "POST",
        body: JSON.stringify({ path: "play:" + path, args, hub }),
        headers: {
          "Content-Type": "application/json",
          "X-Andromedus-Publishable-Key": pk,
          Authorization: "Bearer " + token,
        },
      },
    );
    const body = await res.json();
    assert.equal(res.status, expected, JSON.stringify(body));
    return body.value;
  };
};
const open = { type: "open" };
const input = (seq, input, epoch = 1) => ({ type: "input", epoch, seq, input });
const red = { cell: 1, ink: "#ff0000" };
const blue = { cell: 1, ink: "#0000ff" };
try {
  cpSync(join(root, "../sdk/examples/sessions/andromedus"), join(cwd, "andromedus"), { recursive: true });
  if (adaptive) {
    appendFileSync(join(cwd, "andromedus/play.mjs"), `
      export const adaptive = defineSession({
        ...boardRules, version: "sketch-1", maxBatch: 32,
        checkpointEvery: 1024, checkpointMs: 30_000,
        adaptiveCheckpoint: { maxEdits: 2048, maxMs: 90_000 },
      });
    `);
  }
  const io = {
    cwd,
    stdout: () => {},
    env: { ANDROMEDUS_URL: api, ANDROMEDUS_PROJECT: slug, ANDROMEDUS_SECRET_KEY: key },
    fetch: (url, init) =>
      mf.dispatchFetch(String(url), {
        ...init,
        headers: Object.fromEntries(new Headers(init.headers)),
        signal: undefined,
      }),
  };
  assert.equal(await runCli(["deploy", "--json"], io), 0);
  const a = await user("alice"),
    b = await user("bob"),
    outsider = await user("mallory");
  const expired = await user("alice", Date.now() / 1000 - 3600);
  for (const path of ["sprint", "board"]) {
    await outsider(path, open, 403);
    await expired(path, open, 401);
    await a(path, open, 403, "shard-1");
  }
  await a("board", open);
  const both = await Promise.all([a("board", input(1, red)), b("board", input(1, blue))]);
  assert.deepEqual(both.map((r) => r.revision).sort(), [1, 2]);
  assert.deepEqual((await b("board", open)).state, both.find((r) => r.revision === 2).state);
  for (let i = 2; i <= 7; i++) await a("board", input(i, red));
  const last = await a("board", input(8, blue));
  assert.equal(last.checkpoint, 8);
  assert.equal(last.revision, 9);
  await a("sprint", open);
  await a("sprint", input(1, true));
  await mf.dispose();
  mf = boot();
  for (const name of ["board", "sprint"]) {
    const recovered = await a(name, open);
    assert.equal(recovered.epoch, 2);
    assert.equal(recovered.revision, name === "board" ? 8 : 0);
    await a(name, { type: "sync", epoch: 1 }, 409);
  }
  await a("board", input(8, blue), 409);
  assert.equal((await a("board", open)).state.cells[1], red.ink);
  await a("board", input(8, "sign", 2));
  assert.equal((await b("board", input(2, "sign", 2))).status, "finished");
  const throttle = await a("sprint", input(1, true, 2));
  await new Promise((resolve) => setTimeout(resolve, 1100));
  const finish = { type: "sync", epoch: 2 };
  const times = await Promise.all([a("sprint", finish), b("sprint", finish)]);
  for (const t of times) {
    assert.equal(t.status, "finished");
    assert.equal(t.tick - throttle.tick, 30);
  }
  assert.equal((await b("result")).winner, "alice");
  await mf.dispose();
  mf = boot();
  assert.deepEqual(await a("sprint", finish), times[0]);
  assert.equal((await a("board", open)).status, "finished");
  const token = await createClientToken({ secret: config.signingSecret, user: { id: "alice" } });
  const client = createAndromedusClient({
    url: api,
    project: slug,
    fetch: io.fetch,
    publishableKey: pk,
    getToken: async () => token,
  });
  const handle = await openSession(client, anyApi.play.board, { room: "sdk", version: "board-1" });
  assert.equal((await handle.send(red)).revision, 1);
  assert.equal((await handle.sync()).state.cells[1], red.ink);
  assert.equal((await handle.resume()).lastSeq, 1);
  client.disconnect();
  // Use real socket clients even in environments without window/document.
  const connectPeers = () => Promise.all(
    ["alice", "bob"].map(async (id) => {
      const token = await createClientToken({ secret: config.signingSecret, user: { id } });
      return createAndromedusClient({
        url: (await mf.ready).origin,
        project: slug,
        transport: "ws",
        publishableKey: pk,
        token,
      });
    }),
  );
  const peers = await connectPeers();
  try {
    const options = {
      room: "sketch_trial",
      version: "sketch-1",
      predict(state, input) {
        if (input !== "sign") state.cells[input.cell] = input.ink;
        return state;
      },
    };
    const [first, second] = await Promise.all(
      peers.map((p) => openOptimisticSession(p, anyApi.play.sketch, options)),
    );
    assert.equal(first.push(red).cells[1], red.ink);
    first.push(blue);
    second.push(red);
    const both = await Promise.all([first.flush(), second.flush()]);
    assert.equal(Math.max(...both.map((r) => r.revision)), 3);
    assert.equal((await first.sync()).checkpoint, 0);
    first.push("sign");
    await first.flush();
    second.push("sign");
    const end = await second.flush();
    assert.equal(end.status, "finished");
    assert.equal(end.checkpoint, 5);
    const stats = async () => (await mf.dispatchFetch(api + "/counts" + (mode === "--rematches" ? "?settle" : ""))).json();
    if (mode === "--rounds" || mode === "--rematches") {
      const long = mode === "--rematches";
      for (const peer of peers) peer.disconnect();
      const play = adaptive ? anyApi.play.adaptive : anyApi.play.sketch;
      const rounds = long ? 3 : 4, edits = long ? 700 : 80;
      for (const reuse of long ? [true] : [false, true]) {
        if (long) await new Promise(r => setTimeout(r, 10_000));
        let sockets, writers;
        const before = await stats();
        const start = performance.now();
        for (let round = 0; round < rounds; round++) {
          const room = (reuse ? "reuse_" : "fresh_") + round;
          if (round && reuse) {
            for (const w of writers) w.nextRound(room, { cells: Array(64).fill(""), signed: [] });
          } else {
            sockets = await connectPeers();
            writers = await Promise.all(sockets.map(p =>
              openOptimisticSession(p, play, { ...options, room }),
            ));
          }
          const at = performance.now();
          await Promise.all(writers.map(async (w, player) => {
            for (let n = 1; n <= edits; n++) {
              const delay = at + 100 * n - performance.now();
              if (delay > 0) await new Promise(r => setTimeout(r, delay));
              w.push({ cell: player * 32 + (n % 32), ink: player ? red.ink : blue.ink });
              if (!(n % 5)) assert.equal((await w.flush()).lastSeq, n);
            }
          }));
          for (const w of writers) {
            w.push("sign");
            await w.flush();
          }
          await writers[0].sync();
          for (const w of writers) {
            assert.equal(w.snapshot.status, "finished");
            assert.equal(w.snapshot.checkpoint, edits * 2 + 2);
            assert.deepEqual(w.snapshot.state.cells, [...Array(32).fill(blue.ink), ...Array(32).fill(red.ink)]);
          }
          if (!reuse || round === rounds - 1) {
            for (const socket of sockets) socket.disconnect();
            await new Promise(r => setTimeout(r, 50));
          }
        }
        const measured = await stats();
        if (long) {
          measured.settled -= before.settled;
          assert.equal(measured.settled, measured.messages);
        } else delete measured.settled;
        assert.equal(measured.upgrades, reuse ? 2 : 2 * rounds);
        assert.equal(measured.messages, rounds * (2 * edits / 5 + 3) + measured.upgrades);
        console.log({ reuse, rounds, edits: edits * 2 * rounds, ...measured, ms: Math.round(performance.now() - start) });
      }
    } else if (countUsage) {
      const seconds = settlement ? 210 : steady ? 120 : 35,
        hz = mode === "--slow" ? 2 : 10;
      const trials = steady
        ? [["sketch", mode === "--slow" ? 1 : mode === "--coarse" ? 10 : 5]]
        : [
            ["board", 1],
            ["sketch", 5],
          ];
      for (const [name, group] of trials) {
        const writers = await Promise.all(
          peers.map((p) =>
            name === "board"
              ? openSession(p, anyApi.play.board, { room: "control", version: "board-1" })
              : openOptimisticSession(p, anyApi.play.sketch, { ...options, room: "batched" }),
          ),
        );
        await stats();
        const started = performance.now();
        const lag = [];
        let requests = 0;
        const saves = new Set();
        await Promise.all(
          writers.map(async (writer, id) => {
            for (let i = 1; i <= seconds * hz; i++) {
              const delay = started + (i * 1000) / hz - performance.now();
              if (delay > 0) await new Promise((resolve) => setTimeout(resolve, delay));
              const edit = { cell: (i % 32) + id * 32, ink: i % 2 ? red.ink : blue.ink };
              if (name === "sketch") writer.push(edit);
              if (i % group) continue;
              const frame = name === "sketch" ? await writer.flush() : await writer.send(edit);
              const ack = performance.now() - started;
              for (let j = 0; j < group; j++) lag.push(ack - ((i - j) * 1000) / hz);
              requests++;
              assert.equal(frame.lastSeq, i);
              if (frame.checkpoint) saves.add(frame.checkpoint);
            }
          }),
        );
        const measured = await stats();
        assert.equal(measured.messages, requests);
        assert.ok(measured.alarmSets > 0 && measured.writes > 0);
        if (settlement) assert.ok(measured.kvWrites > 0, "expected a usage grant to settle");
        lag.sort((a, b) => a - b);
        const final = await writers[0].sync();
        assert.equal(final.revision, seconds * hz * 2);
        assert.equal(final.state.cells.filter(Boolean).length, 64);
        // Marginal USD per 1,000 player-hours, excluding duration, setup,
        // storage rent, other objects and Workers. See the example README.
        const millionScale = (3600 * 1000) / (seconds * writers.length * 1e6);
        const subtotal = millionScale * (
          (measured.messages / 20 + measured.alarms) * 0.15 +
          (measured.reads + measured.kvReads) * 0.001 +
          measured.writes + measured.alarmSets + measured.kvWrites
        );
        console.log(name, {
          requestAndRowUsdPer1000PlayerHours: Number(subtotal.toFixed(4)),
          hz,
          group,
          edits: final.revision,
          ...measured,
          requests,
          p95ScheduledToAckMs: Math.round(lag[Math.ceil(lag.length * 0.95) - 1]),
          checkpoints: saves.size,
          ms: Math.round(performance.now() - started),
        });
      }
    }
  } finally {
    for (const peer of peers) peer.disconnect();
  }
  if (process.argv.includes("--bench")) {
    const stats = [];
    const call = async (path, command, id) => {
      const started = performance.now();
      const value = await (id ? b : a)(path, command);
      stats.push(performance.now() - started);
      return value;
    };
    // Separate key from the finished trials. Both writers race at 30 Hz.
    room = "load";
    await a("board", open);
    const start = performance.now();
    await Promise.all(
      [0, 1].map(async (id) => {
        for (let seq = 1; seq <= 90; seq++) {
          await new Promise((resolve) =>
            setTimeout(resolve, Math.max(0, start + (seq * 1000) / 30 - performance.now())),
          );
          const value = await call("board", input(seq, id ? red : blue), id);
          assert.equal(value.lastSeq, seq);
        }
      }),
    );
    const total = performance.now() - start;
    const final = await a("board", open);
    assert.equal(final.revision, 180);
    assert.equal(final.checkpoint, 176);
    stats.sort((x, y) => x - y);
    console.log("Two writers at 30 Hz each", {
      commands: final.revision,
      ms: Math.round(total),
      p50: stats[89].toFixed(2),
      p95: stats[170].toFixed(2),
      max: stats.at(-1).toFixed(2),
    });
  }
  console.log(
    "Workerd sessions passed: two players, ordering, recovery, fencing, finish retry and 30 fixed steps.",
  );
} finally {
  await mf.dispose();
  rmSync(cwd, { recursive: true, force: true });
}
