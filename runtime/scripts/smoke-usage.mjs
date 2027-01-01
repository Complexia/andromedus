// Exercise real SQLite cursor accounting, shared budgets and recovery reads in workerd.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { build } from "esbuild";
import { Response as EdgeResponse, Miniflare, convertV4MiniflareOptions } from "miniflare";

const secret = randomUUID();
const key = randomUUID();
const account = { owner: "first", tier: "free", revision: 1, mode: "enforce" };
const projects = ["alpha", "beta", "gamma"].map(slug => ({
  id: slug, slug, ownerId: slug === "gamma" ? "second" : account.owner,
  usageMode: account.mode, usageRevision: account.revision, tier: account.tier,
  authConfig: { mode: "mixed", allowAnonymous: true }, signingSecret: randomUUID(),
  apiKeys: [{ id: "owner", role: "server", keyHash: createHash("sha256").update(key).digest("hex") }],
}));
projects.push({ ...projects[0], id: "idle", slug: "idle", ownerId: "preview", usageMode: "shadow" });
// Run real SQLite writes from concurrent operations on the same hub. Only
// the two application writes should reach the ledger, even across awaits.
const source = await build({
  stdin: { resolveDir: process.cwd(), contents: `
    export * from "./src/index";
    export { default } from "./src/index";
    import { DurangoLiveHub } from "./src/hub-do";
    import { defaultRuntimeContext } from "./src/hub-core";
    import { INTERNAL_CONTEXT_HEADER, INTERNAL_SECRET_AUTHED_HEADER } from "./src/types";
    export class SettlementProbe extends DurangoLiveHub {
      constructor(ctx, env) {
        const reports = [];
        let fail = true;
        let unblock;
        const hold = new Promise(resolve => { unblock = resolve; });
        const meterRpc = async ({ op }) => {
          if (op.kind === "report") {
            reports.push(op.sequence);
            if (reports.length === 1) await hold;
            if (fail) return {ok:false, status:503, code:"unavailable"};
          }
          return {ok:true,value:{grant:1000000}};
        };
        super(ctx, { ...env, LIVE_USAGE: { idFromName: name => name, get: () => ({meterRpc}) } });
        this.reports = reports;
        this.unblock = unblock;
        this.resume = () => { fail = false; };
      }
      async fetch() {
        const context = { ...defaultRuntimeContext(), projectId: "test", hub: "global",
          account: {owner:"cold",tier:"free",revision:1,mode:"enforce"} };
        let calls = 0;
        const read = () => this.measured(context, {requests:1}, 0, async () => ++calls, false, true);
        const first = await read();
        const pending = this.ctx.storage.kv.get("outbox").queue.length;
        this.unblock();
        let blocked = false;
        try { await read(); } catch (e) { blocked = e.status === 503; }
        this.resume();
        const second = await read();
        return Response.json({first, second, pending, blocked, reports:this.reports,
          remaining:this.ctx.storage.kv.get("outbox").queue.length});
      }
    }
    export class ReleaseProbe extends DurangoLiveHub {
      async fetch() {
        const context = { ...defaultRuntimeContext(), account: { owner: "overlap", tier: "pro", mode: "enforce", revision: 1 },
          projectId: "overlap", hub: "global" };
        this.execMeasured("CREATE TABLE probe (n INTEGER)");
        const insert = () => this.execMeasured("INSERT INTO probe VALUES (1)");
        await this.measured(context, {requests: 1}, 1, async () => {
          insert();
          const payload = { release: "r1", version: "v1", source: "code", vars: "{}",
            manifest: { queries: [], mutations: [], actions: [] }, deploymentEpoch: 1 };
          await this.syncDeploymentRpc(context, payload);
          const active = await this.getDeploymentReleaseRpc(context);
          const current = await this.exportDeploymentRpc(context);
          if (active?.release !== "r1" || current?.version !== "v1") throw Error("Shard sync failed");
          const response = await super.fetch(new Request("https://probe.test/__live/fn/sync-deployment", {
            method: "POST", headers: { [INTERNAL_CONTEXT_HEADER]: JSON.stringify(context),
              [INTERNAL_SECRET_AUTHED_HEADER]: "1", "content-type": "application/json" },
            body: JSON.stringify({ ...payload, version: "v2", release: "r2", deploymentEpoch: 2 }),
          }));
          if (!response.ok || !(await response.json()).synced) throw Error("HTTP sync failed");
          insert();
        });
        return Response.json(this.execMeasured("SELECT COUNT(*) AS n FROM probe")[0]);
      }
    }
  ` },
  bundle: true, write: false, format: "esm", external: ["cloudflare:workers"],
});
const notices = [];
const mf = new Miniflare(convertV4MiniflareOptions({
  modules: true, script: source.outputFiles[0].text, compatibilityDate: "2026-08-01",
  outboundService: async request => {
    assert.equal(request.url, "https://control.test/api/live/internal/usage");
    assert.equal(request.headers.get("authorization"), "Bearer " + secret);
    notices.push(await request.json());
    return new EdgeResponse("{}");
  },
  bindings: { ANDROMEDUS_FREE_DAILY_CENTS: "505", DURANGO_CONTROL_PLANE_URL: "https://control.test", DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify(projects), DURANGO_LIVE_CONTROL_SECRET: secret },
  r2Buckets: ["STORAGE_BUCKET"],
  durableObjects: {
    SETTLEMENT_PROBE: { className: "SettlementProbe", useSQLite: true },
    RELEASE_PROBE: { className: "ReleaseProbe", useSQLite: true },
    LIVE_HUB: { className: "DurangoLiveHub", useSQLite: true },
    LIVE_HOSTING: { className: "LiveHosting", useSQLite: true },
    LIVE_USAGE: { className: "LiveUsage", useSQLite: true },
  },
}));
async function post(path, body, token = secret, status = 200) {
  const response = await mf.dispatchFetch("https://api.andromedus.dev/v1/" + path, {
    method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  const result = await response.text();
  assert.equal(response.status, status, path + " " + result);
  return JSON.parse(result);
}
const summary = () => post("internal/usage", { account, op: { kind: "summary" } });
try {
  const cold = await mf.getDurableObjectNamespace("SETTLEMENT_PROBE");
  const result = await (await cold.get(cold.idFromName("retry")).fetch("https://probe.test")).json();
  assert.deepEqual([result.first, result.pending, result.blocked, result.second, result.remaining], [1, 1, true, 2, 0]);
  assert.ok(result.reports.length >= 2 && result.reports[0] > 0);
  assert.equal(result.reports[1], result.reports[0]);
  // Failed settlement marks files dirty, so the second read reports a fresh snapshot.
  assert.ok(result.reports.at(-1) > result.reports[0]);
  const ns = await mf.getDurableObjectNamespace("RELEASE_PROBE");
  const response = await ns.get(ns.idFromName("probe")).fetch("https://probe.test");
  assert.deepEqual(await response.json(), { n: 2 });
  const overlap = await post("internal/usage", {
    account: { ...account, owner: "overlap", tier: "pro" }, op: { kind: "summary" },
  });
  assert.equal(overlap.units.requests, 1);
  assert.equal(overlap.units.rowsWritten, 2);
  assert.equal(overlap.units.rowsRead ?? 0, 0);
  console.log("Overlapping release and application writes isolated");
  await post("internal/usage", { account, op: { kind: "summary" } }, key, 401);
  await Promise.all(["alpha", "beta"].map(slug =>
    post("projects/" + slug + "/publish", { topic: "tasks", event: "change", payload: 1 }, key)));
  const first = await summary();
  assert.equal(first.units.requests, 2);
  assert.ok(first.units.rowsWritten >= 2);
  assert.ok(first.databaseBytes > 0);
  console.log("Two project publishes", first);
  const costs = await post("internal/usage", { account, op: { kind: "projects" } });
  assert.equal(costs.items.length, 2);
  assert.ok(costs.items.every(project => project.operationCents > 0));
  await post("internal/usage", { account, op: { kind: "project", project: "alpha", cents: 0 } });
  await post("projects/alpha/state/get", { key: "test" }, key, 429);
  await post("internal/usage", { account, op: { kind: "project", project: "alpha", cents: null } });
  const sockets = await Promise.all(Array.from({ length: 12 }, async () => {
    const response = await mf.dispatchFetch("https://api.andromedus.dev/v1/projects/alpha/ws", { headers: { upgrade: "websocket" } });
    assert.equal(response.status, 101);
    response.webSocket.accept();
    return response.webSocket;
  }));
  assert.equal((await summary()).connections, sockets.length);
  // Model a missing close report from a previous client, followed by a clean
  // disconnect. The hub must reconcile the orphan even if nobody reconnects.
  const usage = await mf.getDurableObjectNamespace("LIVE_USAGE");
  const meter = usage.get(usage.idFromName("account:" + account.owner));
  const admitted = await meter.fetch("https://usage.internal/", {
    method: "POST", body: JSON.stringify({ account, op: { kind: "admit", connect: true }, source: "alpha:ws:global:lost" }),
  });
  assert.equal(admitted.status, 200);
  assert.equal((await summary()).connections, sockets.length + 1);
  for (const socket of sockets) socket.close(1000);
  for (let i = 0; i < 100 && (await summary()).connections > 1; i++) await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal((await summary()).connections, 1);
  const cleanupDeadline = Date.now() + 20_000;
  while ((await summary()).connections && Date.now() < cleanupDeadline) await new Promise(resolve => setTimeout(resolve, 250));
  assert.equal((await summary()).connections, 0);
  const repaired = await post("internal/usage", { account, op: { kind: "projects", project: "alpha" } });
  assert.equal(repaired.items[0].connections, 0);
  const file = await mf.dispatchFetch("https://api.andromedus.dev/v1/projects/beta/storage/upload", {
    method: "POST", headers: { authorization: "Bearer " + key, "content-type": "text/plain" }, body: "hello",
  });
  assert.ok(file.ok, await file.text());
  // A burst should retain every unit, including the partially filled last batch.
  for (let i = 0; i < 64; i++)
    await Promise.all(Array.from({length: 8}, () => post("projects/alpha/state/get", { key: "test" }, key)));
  // Let the hot read window close before spending the exact remaining budget.
  // Account for the 15s maximum idle window and durable alarm scheduling.
  const deadline = Date.now() + 18_000;
  const expectedRequests = 2 + sockets.length + 1 + 512;
  let after = await summary();
  while ((after.units.requests ?? 0) < expectedRequests && Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, 250));
    after = await summary();
  }
  assert.equal(after.units.requests, expectedRequests);
  console.log("Concurrent reads settled", after.units.requests);
  assert.equal(after.fileBytes, 5);
  assert.equal(after.units.fileWrites, 1);
  await post("internal/usage", { account, op: { kind: "admit", units: { requests: Math.floor(after.availableCents * 20_000) } } });
  await post("projects/alpha/state/get", { key: "test" }, key, 429);
  await post("projects/beta/state/get", { key: "test" }, key, 429);
  await post("projects/gamma/state/get", { key: "test" }, key);
  await post("internal/projects/alpha/db/query", { sql: "SELECT 1 as ok" });
  const blocked = { ...account, owner: "third" };
  await post("internal/usage", { account: blocked, op: { kind: "admit", units: { requests: 1000000 } } }, secret, 429);
  await post("internal/usage", { account: { ...blocked, tier: "pro" }, op: { kind: "admit", units: { requests: 1 } } });
  console.log("Account enforcement and isolated console read passed");

  // A rollback-safe revocation before activation must not fence the shadow
  // meter. An idle project still contributes storage on the first live page.
  const idle = { ...account, owner: "preview" };
  const preview = { ...idle, mode: "shadow" };
  await post("internal/usage", { account: idle, op: { kind: "disable" } });
  const inventory = "internal/projects/idle/obs/refresh-shadow";
  await post(inventory, {}, key, 401);
  await post("internal/projects/alpha/obs/refresh-shadow", {}, secret, 403);
  const bucket = await mf.getR2Bucket("STORAGE_BUCKET");
  const label = "amd-" + createHash("sha256").update("andromedus:hosting:v1:idle").digest("hex").slice(0, 32);
  const site = "hosting/v1/" + label;
  await bucket.put(site + "/blobs/blob", "stored");
  await bucket.put(site + "/state.json", "{}");
  for (let i = 0; i < 2; i++) {
    const hub = await post(inventory, { hub: "global", files: 9999 });
    const release = await post(inventory, { hosting: true });
    const snapshot = await post("internal/usage", { account: preview, op: { kind: "summary" } });
    assert.ok(hub.database > 0);
    assert.equal(snapshot.databaseBytes, hub.database);
    assert.equal(release.files, 6);
    assert.equal(snapshot.fileBytes, 6);
    assert.deepEqual(snapshot.units, {});
  }
  assert.equal((await bucket.list({ prefix: site + "/" })).objects.length, 2);
  await post("projects/idle/state/get", { key: "example" }, key);
  let measured;
  for (let i = 0; i < 50; i++) {
    measured = await post("internal/usage", { account: preview, op: { kind: "summary" } });
    if (measured.units.requests) break;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  assert.equal(measured.units.requests, 1);
  assert.ok(measured.databaseBytes > 0);
  const activated = await post("internal/usage", { account: idle, op: { kind: "projects" } });
  assert.equal(activated.items.length, 1);
  assert.equal(activated.items[0].databaseBytes, measured.databaseBytes);
  assert.equal(activated.items[0].operationCents, 0);
  console.log("Shadow reporting and idle project cutover passed");

  const other = { ...account, owner: "second", mode: "prepaid", tier: "payg", revision: 2 };
  const call = op => post("internal/usage", { account: other, op });
  await call({ kind: "limit", cents: 500 });
  await call({ kind: "setup", token: "explicit" });
  await call({ kind: "enable", token: "explicit", method: "pm_test" });
  await call({ kind: "admit", units: { requests: 9_800_000 } });
  for (let i = 0; i < 50 && !notices.some(n => n.threshold === 0); i++)
    await new Promise(resolve => setTimeout(resolve, 100));
  const reload = notices.find(n => n.threshold === 0 && n.owner === "second");
  assert.ok(reload);
  assert.equal((await call({ kind: "authorize", id: reload.id })).method, "pm_test");
  await call({ kind: "disable" });
  assert.equal((await call({ kind: "authorize", id: reload.id })).method, undefined);
  console.log("Durable alarm delivered alerts and cancellable reload", notices.map(n => n.threshold));

} finally {
  await mf.dispose();
}
