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
import { paint, unpackBoard } from "../../sdk/examples/sessions/andromedus/direct-rules.mjs";
import { createDirectSession, directBatchRoom, replayDirectSession, openOptimisticSession, openSession } from "../../sdk/dist/sessions.js";
import { runCli } from "../../sdk/dist/cli.js";

const root = fileURLToPath(new URL("../", import.meta.url));
const api = "https://api.andromedus.dev";
const slug = "sessions";
const key = randomUUID(),
  pk = randomUUID();
const hash = (token) => createHash("sha256").update(token).digest("hex");
const modes = ["--direct-batches", "--direct", "--rematches", "--rounds", "--settlement", "--slow", "--coarse", "--steady", "--batches"].filter((flag) =>
  process.argv.includes(flag),
);
assert.ok(modes.length <= 1, "choose one Sessions measurement mode");
const [mode] = modes;
const batched = mode === "--direct-batches";
const batchArgs = batched ? process.argv.slice(process.argv.indexOf(mode) + 1) : [];
const batchSize = Number(batchArgs[0] ?? 32);
const batchWait = Number(batchArgs[1] ?? 50); // Zero selects the ordinary per-room control.
if (batched) {
  assert.ok(Number.isInteger(batchSize) && batchSize > 0 && batchSize <= 256);
  assert.ok(Number.isInteger(batchWait) && batchWait >= 0 && batchWait <= 2000);
}
const adaptive = process.argv.includes("--adaptive");
assert.ok(!adaptive || mode === "--rematches", "--adaptive requires --rematches");
const cwd = mkdtempSync(join(root, ".smoke-sessions-"));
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
      usage() {
        const saved = this.ctx.storage.kv.get("live");
        return {
          calls: saved?.units?.calls ?? 0,
          written: saved?.units?.rowsWritten ?? 0,
          reservations: Object.keys(saved?.holds ?? {}).filter(key => key.includes(":db:")).length,
        };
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
        const counters = { receipts: 0, upgrades: 0, alarmSets: 0, kvWrites: 0, kvReads: 0 };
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
        if (cursor.rowsWritten && (query.startsWith('INSERT INTO "sessions"') ||
            query.startsWith('INSERT INTO "sessionReceipts"') || query.startsWith('UPDATE "sessionReceipts"'))) this.counters.receipts++;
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
      unfinished() {
        for (const [, item] of this.ctx.storage.kv.list({prefix:"readWindow:"})) {
          if (item.op.snapshot?.database !== undefined) return item.op.units;
        }
        return null;
      }
      analytics() {
        return this.core.getObsAnalytics().functions[0].rows.find(row => row.target === "${batched ? 'play:bulk' : 'play:saveArt'}")?.calls;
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
        if (new URL(request.url).searchParams.has("analytics")) return Response.json((await hub.analytics()) ?? null);
        const ledger = env.LIVE_USAGE.get(env.LIVE_USAGE.idFromName("account:bench"));
        if (new URL(request.url).searchParams.has("usage"))
          return Response.json({ pending: await hub.unfinished(), ...await ledger.usage() });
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

// Submit independent board series with distinct rosters. Use the same
// workload per room but vary eight cells to catch swapped or leaked results.
async function testBatches(dispatch, proposal, board) {
  const players = room => ["red_" + room, "blue_" + room];
  const counts = async () => (await mf.dispatchFetch(api + "/counts?settle")).json();
  const usage = async () => (await mf.dispatchFetch(api + "/counts?usage")).json();
  let requests = 0;
  const clients = [];
  const make = async (id) => {
    const client = createAndromedusClient({
      url: api, project: slug, publishableKey: pk, transport: "http",
      fetch: (...args) => { requests++; return dispatch(...args); },
      token: await createClientToken({ secret: config.signingSecret, user: { id } }),
    });
    clients.push(client);
    return client;
  };
  async function series(i) {
    const room = batchWait ? directBatchRoom("cup", i) : "cup_" + i;
    const ids = players(room);
    const [first, second] = await Promise.all(ids.map(make));
    const tape = JSON.parse(proposal.transcript);
    const expected = board.split("");
    for (let bit = 0; bit < 8; bit++) {
      const n = 699 - bit;
      const cell = (n + 1) % 32;
      if (i & (1 << bit)) {
        tape[0][4 * n + 1] = cell;
        expected[cell] = "r";
      }
    }
    const args = { ...proposal, room, players: ids, transcript: JSON.stringify(tape) };
    const a = { ...args, actor: ids[0] }, b = { ...args, actor: ids[1] };
    return {
      room, expected: [expected.join(""), board, board],
      one: () => first.mutation(anyApi.play.bulk, a),
      two: (overrides = {}) => second.mutation(anyApi.play.bulk, { ...b, ...overrides }),
      read: (target = room) => first.query(anyApi.play.saved, { room: target }),
    };
  }
  try {
    const matches = await Promise.all(Array.from({ length: batchSize }, (_, i) => series(i)));
    await counts();
    const before = await usage();
    // Same arrival schedule for the receipt-per-room control and every
    // window. Simulate cohorts of up to 32 pairs finishing 100 ms apart.
    const start = performance.now();
    const latency = [];
    await Promise.all(matches.map(async (match, index) => {
      if (index >= 32) await new Promise(r => setTimeout(r, 100 * Math.floor(index / 32)));
      const t = performance.now();
      assert.equal((await match.one()).status, "pending");
      const reply = await match.two();
      latency.push(performance.now() - t);
      assert.equal(reply.status, "committed");
      assert.deepEqual(reply.results.map(unpackBoard), match.expected);
    }));
    const elapsedMs = Math.round(performance.now() - start);
    const counters = await counts();
    const after = await usage();
    assert.equal(after.pending, null);
    assert.equal(after.reservations, 0);
    assert.equal(after.calls - before.calls, 2 * batchSize);
    assert.equal(after.written - before.written, counters.receipts);
    assert.equal(requests, 2 * batchSize);
    assert.ok(counters.receipts > 0 && counters.receipts <= batchSize);
    if (!batchWait) assert.equal(counters.receipts, batchSize);
    latency.sort((a, b) => a - b);
    console.log("Direct settlements", JSON.stringify({
      matches: batchSize, rounds: batchSize * 3, requests, maxWaitMs: batchWait, elapsedMs,
      calls: after.calls - before.calls, billedRows: after.written - before.written,
      p50Ms: Math.round(latency[Math.ceil(batchSize * 0.5) - 1]),
      p95Ms: Math.round(latency[Math.ceil(batchSize * 0.95) - 1]), ...counters,
    }));
    await mf.dispose();
    mf = boot();
    await counts();
    assert.equal(await (await mf.dispatchFetch(api + "/counts?analytics")).json(), 2 * batchSize);
    const first = matches[0], last = matches.at(-1);
    for (let i = 0; i < matches.length; i += 16) {
      await Promise.all(matches.slice(i, i + 16).map(async m => assert.deepEqual(await m.read(), m.expected)));
    }
    for (const match of [last, first]) {
      for (const reply of [await match.one(), await match.two()]) {
        assert.equal(reply.status, "committed");
        assert.deepEqual(reply.results.map(unpackBoard), match.expected);
      }
    }
    await assert.rejects(first.read(first === last ? directBatchRoom("foreign", 0) : last.room));
    await assert.rejects(first.two({ transcript: "[[0,128,1,128]]" }));
    assert.equal((await counts()).receipts, 0);
    console.log("Verified every room after restart. Duplicate approvals made no receipt writes.");
  } finally {
    for (const client of clients) client.disconnect();
  }
}

// Exercise the same logical edits as --rematches at full speed. The peers
// exchange strings locally, then each sends one real HTTP mutation to workerd.
async function testDirect(dispatch) {
  let requests = 0;
  const fetch = (...args) => { requests++; return dispatch(...args); };
  const players = ["alice", "bob"];
  const clients = await Promise.all(players.map(async id => createAndromedusClient({
    url: api, project: slug, publishableKey: pk, transport: "http", fetch,
    token: await createClientToken({ secret: config.signingSecret, user: { id } }),
  })));
  const counts = async () => (await mf.dispatchFetch(api + "/counts?settle")).json();
  const [left, right] = players.map(actor => createDirectSession(paint, { players, room: "series", actor }));
  const approve = (seat, proposal) => clients[seat].mutation(anyApi.play.saveArt, proposal);
  try {
    await counts();
    const results = [];
    const cross = (x, y) => { left.receive(y); right.receive(x); };
    const start = performance.now();
    for (let round = 0; round < 3; round++) {
      if (round) { left.nextRound(); right.nextRound(); }
      for (let i = 1; i <= 700; i++) cross(left.push(64 + i % 32), right.push(32 + i % 32));
      cross(left.push(128), right.push(128));
      cross(left.seal(), right.seal());
      assert.deepEqual(left.state, right.state);
      assert.equal(left.state.cells, "b".repeat(32) + "r".repeat(32));
      results.push(left.state);
    }
    const a = left.proposal(), b = right.proposal();
    assert.equal(a.transcript, b.transcript);
    const playMs = Math.round(performance.now() - start);
    assert.deepEqual(replayDirectSession(paint, JSON.parse(JSON.stringify(a))), results);
    const gameplay = await counts();
    assert.equal(requests, 0);
    for (const [key, value] of Object.entries(gameplay)) if (key !== "settled") assert.equal(value, 0, key);
    if (batched) return await testBatches(dispatch, a, results[0].cells);
    const begin = performance.now();
    const first = await approve(0, a);
    assert.equal(first.status, "pending");
    const final = await approve(1, b);
    const board = "b".repeat(32) + "r".repeat(32);
    assert.deepEqual(final, { status: "committed", results: [board, board, board] });
    const settleMs = Math.round(performance.now() - begin);
    const settlement = await counts();
    assert.equal(requests, 2);
    assert.equal(settlement.receipts, 1);
    console.log("Direct series", { edits: 4200, rounds: 3, playMs, gameplay, settleMs, requests, settlement,
      proposalBytes: Buffer.byteLength(JSON.stringify(a)) });
    const analytics = async () => (await mf.dispatchFetch(api + "/counts?analytics")).json();
    assert.equal(await analytics(), 2);
    assert.equal((await counts()).writes, 0);
    await mf.dispose();
    mf = boot();
    await counts();
    const cold = performance.now();
    assert.equal((await approve(0, { ...a, room: "cold" })).status, "pending");
    assert.deepEqual(await approve(1, { ...b, room: "cold" }), final);
    const coldMs = Math.round(performance.now() - cold);
    const coldSettle = await counts();
    assert.equal(coldSettle.receipts, 1);
    console.log("After restart", { coldMs, ...coldSettle });
    assert.equal(await analytics(), 4);
    // Cold replay, forged identity, conflicting approvals, invalid terminal
    // inputs and retries must never create a second receipt.
    assert.deepEqual(await approve(0, a), final);
    assert.equal((await counts()).receipts, 0);
    await assert.rejects(approve(1, a));
    await assert.rejects(approve(0, { ...a, transcript: "[]" }));
    const newA = { ...a, room: "restart" }, newB = { ...b, room: "restart" };
    const extra = JSON.stringify([[0, 128, 1, 128, 1, 0]]);
    assert.equal((await approve(0, { ...a, room: "bad", transcript: extra })).status, "pending");
    await assert.rejects(approve(1, { ...b, room: "bad", transcript: extra }));
    const pending = await approve(0, newA);
    assert.equal(pending.status, "pending");
    assert.deepEqual(await approve(0, newA), pending);
    await assert.rejects(approve(1, { ...newB, transcript: "[[0,128,1,128]]" }));
    assert.equal((await counts()).receipts, 0);
    await mf.dispose();
    mf = boot();
    assert.equal((await approve(1, newB)).status, "pending");
    assert.equal((await counts()).receipts, 0);
    assert.deepEqual(await approve(0, newA), final);
    assert.equal((await counts()).receipts, 1);
    // Many independent boards can share the same accounting window.
    const series = 32;
    const before = requests;
    const latency = [];
    for (let i = 0; i < series; i++) {
      const room = "board_" + i;
      const t = performance.now();
      const pair = await Promise.all([approve(0, { ...a, room }), approve(1, { ...b, room })]);
      assert.deepEqual(pair.map(x => x.status).sort(), ["committed", "pending"]);
      assert.deepEqual(pair.find(x => x.status === "committed"), final);
      latency.push(performance.now() - t);
    }
    const burst = await counts();
    assert.equal(burst.receipts, series);
    assert.equal(requests - before, 2 * series);
    latency.sort((a, b) => a - b);
    console.log("Shared window", { series, requests: requests - before, ...burst,
      p50Ms: Math.round(latency[15]), p95Ms: Math.round(latency[30]) });
    const usage = async () => (await mf.dispatchFetch(api + "/counts?usage")).json();
    let current;
    for (let i = 0; i < 96; i++) {
      const room = "pause_" + i;
      await approve(0, { ...a, room });
      assert.deepEqual(await approve(1, { ...b, room }), final);
      current = await usage();
      if (current.pending) break;
    }
    assert.ok(current?.pending?.rowsWritten > 0 && current.pending.calls > 0, JSON.stringify(current));
    assert.equal(current.reservations, 1);
    await mf.dispose();
    mf = boot();
    await counts();
    const recovered = await usage();
    assert.deepEqual(recovered, { pending: null, calls: current.calls + current.pending.calls,
      written: current.written + current.pending.rowsWritten, reservations: 0 });
    await mf.dispose();
    mf = boot();
    await counts();
    assert.deepEqual(await usage(), recovered);
    console.log("Recovered once", { calls: current.pending.calls, writes: current.pending.rowsWritten });
  } finally {
    for (const client of clients) client.disconnect();
  }
}

try {
  cpSync(join(root, "../sdk/examples/sessions/andromedus"), join(cwd, "andromedus"), { recursive: true });
  if (batched) {
    appendFileSync(join(cwd, "andromedus/play.mjs"), `
      const roster = (_, room) => ["red_" + room, "blue_" + room];
      export const bulk = defineDirectSettlement({
        ...paint, players: roster, ${batchWait ? `batch: { maxWaitMs: ${batchWait} },` : ""}
        result: ({ cells }) => packBoard(cells),
      });
      export const saved = query({
        args: { room: v.string() },
        async handler(ctx, { room }) {
          if (!roster(ctx, room).includes(ctx.auth.requireUser().id)) throw new AppError("Not a player");
          const boards = ${batchWait ? "await directBatchResult(ctx.db, room)" :
            'JSON.parse((await ctx.db.get("sessionReceipts", room)).checkpoint).results'};
          return boards?.map(unpackBoard) ?? null;
        },
      });
    `);
  }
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
  const peers = batched || mode === "--direct" ? [] : await connectPeers();
  if (batched || mode === "--direct") await testDirect(io.fetch);
  else try {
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
