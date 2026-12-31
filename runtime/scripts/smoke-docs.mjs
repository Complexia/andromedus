// Live documents in workerd, through the built SDK (`bun run build` in ../sdk).
// Checks cost, crashes, sleep, access, billing and deletion. About 40 seconds.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { createAndromedusClient } from "../../sdk/dist/index.js";
import { createLiveServer } from "../../sdk/dist/server.js";

const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(check, label, ms = 30_000) {
  const end = Date.now() + ms;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > end) throw new Error("Timed out: " + label);
    await wait(50);
  }
}
const step = text => console.log(`${((Date.now() - began) / 1000).toFixed(1).padStart(5)}s  ${text}`);
const began = Date.now();

const secretKey = randomUUID(), publishableKey = randomUUID(), control = randomUUID();
const hash = key => createHash("sha256").update(key).digest("hex");
const base = {
  status: "active", tier: "pro", usageMode: "enforce", signingSecret: randomUUID(), allowedOrigins: ["*"],
  authConfig: { mode: "mixed", allowAnonymous: true },
  apiKeys: [{ id: "s", role: "server", keyHash: hash(secretKey) }, { id: "p", role: "publishable", keyHash: hash(publishableKey) }],
};
const projects = {
  game: { ...base, id: "game-id", slug: "game", ownerId: "owner" },
  broke: { ...base, id: "broke-id", slug: "broke", ownerId: "broke-owner", tier: "free" },
  plain: { ...base, id: "plain-id", slug: "plain", unmetered: true, usageMode: undefined },
};
const source = await build({
  entryPoints: [fileURLToPath(new URL("../src/index.ts", import.meta.url))],
  write: false, bundle: true, format: "esm", external: ["cloudflare:*"],
});
const persist = await mkdtemp(join(tmpdir(), "smoke-docs-"));
let port = 0;
const start = async () => {
  const mf = new Miniflare(convertV4MiniflareOptions({
    cf: false, script: source.outputFiles[0].text, modules: true, host: "127.0.0.1", port,
    compatibilityDate: "2026-08-01", resourcePersistencePath: persist,
    durableObjects: Object.fromEntries([["LIVE_HUB", "DurangoLiveHub"], ["LIVE_USAGE", "LiveUsage"], ["LIVE_SCOPED_HUB", "ScopedRealtimeHub"],
      ["LIVE_HOSTING", "LiveHosting"], ["LIVE_DOCS", "LiveDocs"]].map(([name, className]) => [name, { className, useSQLite: true }])),
    r2Buckets: ["STORAGE_BUCKET"],
    bindings: { DURANGO_CONTROL_PLANE_URL: "https://example.test", DURANGO_LIVE_CONTROL_SECRET: control },
    outboundService: request => {
      const slug = new URL(request.url).pathname.split("/").pop();
      return projects[slug] ? Response.json({ project: projects[slug] }) : Response.json({});
    },
  }));
  port = Number((await mf.ready).port);
  return mf;
};
let mf = await start();
const origin = `http://127.0.0.1:${port}`;
const internal = async (path, body) => {
  const response = await fetch(origin + "/v1/internal/" + path, {
    method: "POST", headers: { authorization: "Bearer " + control, "content-type": "application/json" }, body: JSON.stringify(body),
  });
  const text = await response.text();
  assert.equal(response.status, 200, text);
  return JSON.parse(text);
};
const account = project => ({ owner: project.ownerId, tier: project.tier, mode: project.usageMode });
const usage = async (project, op = { kind: "projects" }) => internal("usage", { account: account(project), op });
const units = async project => (await usage(project)).items.find(item => item.id === project.id) ?? { units: {} };
const server = createLiveServer({ url: origin, project: "game", secretKey });
const clients = [];
const client = async (id, grants = {}, project = "game") => {
  const admin = project === "game" ? server : createLiveServer({ url: origin, project, secretKey });
  const it = createAndromedusClient({
    url: origin, project, publishableKey, getToken: async () => (await admin.tokens.create({ user: { id }, ...grants })).token,
  });
  clients.push(it);
  return it;
};

try {
  // ---- access and everyday use
  const ada = await client("ada", { docs: ["world/1"] }), bob = await client("bob", { docsRead: ["world/1"] });
  const save = ada.doc("user/ada");
  save.change(d => { d.coins = 5; });
  await save.saved();
  assert.deepEqual(await server.docs.get("user/ada"), { id: "user/ada", data: { coins: 5 }, version: 1 });
  const world = ada.doc("world/1"), watching = bob.doc("world/1");
  await Promise.all([world.ready, watching.ready]);
  world.change(d => { d.blocks = { "0,0": "stone" }; });
  await until(() => watching.data.blocks?.["0,0"] === "stone", "a change to reach another player");
  await server.docs.change("world/1", [{ path: ["round"], add: 1 }]);
  await until(() => watching.data.round === 1 && world.data.round === 1, "a server change");
  for (const id of ["world/2", "user/ada"]) {
    const denied = bob.doc(id);
    await until(() => denied.status === "denied", "denied " + id);
    assert.equal(denied.error.code, "forbidden");
  }
  assert.deepEqual((await server.docs.list("world")).map(doc => doc.id), ["world/1"]);
  assert.deepEqual((await server.docs.list("user")).map(doc => doc.id), ["user/ada"]);
  await assert.rejects(server.docs.get("bad"), /space\/name/);
  step("access, sharing and server changes");

  // The world now stays quiet until its object has left memory (about 20s).
  const quiet = Date.now();

  // ---- cost
  const before = await units(projects.game);
  const crowd = await client("crowd", { docPrefixes: ["players/"] });
  const players = Array.from({ length: 150 }, (_, i) => crowd.doc("players/" + i, { flushMs: 200 }));
  await Promise.all(players.map(player => player.ready));
  const seconds = 8;
  let changes = 0;
  for (const end = Date.now() + seconds * 1000; Date.now() < end;) {
    for (const player of players) { player.change(d => { d.x = Math.random(); d.steps = (d.steps ?? 0) + 1; }); changes++; }
    await wait(50);
  }
  await Promise.all(players.map(player => player.saved()));
  const steps = players.map(player => player.data.steps);
  step(`${players.length} players made ${changes} changes in ${seconds} seconds`);

  // ---- sleep: nobody types for longer than the object stays in memory
  await wait(Math.max(0, quiet + 23_000 - Date.now()));
  world.change(d => { d.blocks["1,0"] = "wood"; });
  await until(() => watching.data.blocks["1,0"] === "wood", "a change after sleeping");
  assert.deepEqual([world.status, watching.status], ["live", "live"]);
  step("still connected and correct after sleeping");

  // ---- crash: the process dies in the middle of a change
  for (const player of players) player.change(d => { d.last = "before the crash"; });
  await wait(220);
  const dropped = new Set();
  players.forEach(player => player.subscribe(() => { if (player.status === "offline") dropped.add(player); }));
  execFileSync("pkill", ["-9", "-P", String(process.pid), "workerd"]);
  for (const player of players) player.change(d => { d.offline = true; });
  await until(() => dropped.size === players.length, "every connection to drop");
  // Miniflare may already have started a new process.
  await mf.dispose().catch(() => {});
  mf = await start();
  await Promise.all(players.map(player => player.saved()));
  const stored = await Promise.all(players.map((_, i) => server.docs.get("players/" + i)));
  stored.forEach((doc, i) => {
    assert.equal(doc.data.steps, steps[i]);
    assert.deepEqual([doc.data.last, doc.data.offline], ["before the crash", true]);
  });
  step("nothing lost in a crash, including changes made while it was down");

  const { connections } = await units(projects.game);
  for (const player of players) player.close();
  await until(async () => (await units(projects.game)).connections <= connections - players.length, "connections to be released");
  const after = await until(async () => {
    const now = await units(projects.game);
    return now.units.messages > (before.units.messages ?? 0) && now;
  }, "usage");
  const spent = Object.fromEntries(Object.entries(after.units).map(([key, value]) => [key, value - (before.units[key] ?? 0)]));
  step(`billed ${JSON.stringify(spent)}`);
  // One row a second for everyone, and one each when a player arrives and leaves.
  assert.ok(spent.rowsWritten < players.length * 4 + 60, `${spent.rowsWritten} rows for ${changes} changes`);
  assert.ok(spent.messages < changes, "changes are combined before sending");

  // ---- an account without money stops, and says why
  const poor = (await client("ada", {}, "broke")).doc("user/ada");
  await poor.ready;
  await internal("usage", { account: account(projects.broke), op: { kind: "project", project: "broke-id", cents: 0 } });
  poor.change(d => { d.x = 1; });
  await until(() => poor.status === "offline" && poor.error?.code === "limit_exceeded", "the spending limit");
  assert.equal(poor.data.x, 1);
  step("a spending limit disconnects and keeps the change on the client");

  // ---- suspension and deletion
  projects.game.status = "suspended";
  projects.game.configVersion = 2;
  await internal("projects/disconnect", { projectId: "game-id", slug: "game", suspend: true });
  await until(() => world.status === "offline", "suspension");
  projects.game.status = "active";
  projects.game.configVersion = 3;
  await internal("cache/invalidate", { slug: "game" });
  await until(() => world.status === "live", "the project to come back");
  assert.equal(world.data.blocks["1,0"], "wood");
  assert.deepEqual(await server.docs.delete("user/ada"), { deleted: true });
  await until(() => save.data.coins === undefined, "deletion to reach the player");
  delete projects.game;
  for (const each of clients) each.dispose();
  const purged = await internal("projects/purge", { projectId: "game-id", slug: "game" });
  assert.equal(purged.ok, true);
  // An unmetered project can be asked again afterwards.
  const pristine = await internal("projects/purge", { projectId: "plain-id", slug: "plain", maxShards: 4 });
  assert.equal(pristine.purgedHubs, pristine.totalHubs);
  assert.ok(pristine.emptyHubs >= 4, JSON.stringify(pristine));
  const gone = createLiveServer({ url: origin, project: "plain", secretKey });
  await gone.docs.set("world/1", { secret: true });
  assert.equal((await gone.docs.get("world/1")).version, 1);
  await internal("projects/purge", { projectId: "plain-id", slug: "plain" });
  assert.equal(await gone.docs.get("world/1"), null);
  assert.deepEqual(await gone.docs.list("world"), []);
  step("suspended, resumed, deleted and purged");
  console.log("Live documents smoke passed");
} catch (error) {
  console.error(error);
  process.exitCode = 1;
}
for (const each of clients) each.dispose();
await Promise.race([mf.dispose(), wait(3_000)]);
await rm(persist, { recursive: true, force: true });
process.exit();
