// Node 22+. Run from a consumer directory with the matching andromedus SDK installed.
import assert from "node:assert/strict";
import { randomUUID, createHash } from "node:crypto";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

const consumer = createRequire(process.cwd() + "/package.json");
const sdk = name => import(pathToFileURL(consumer.resolve(name)));
const { createAndromedusClient } = await sdk("andromedus");
const { createLiveServer } = await sdk("andromedus/server");
const { grantBinding, invalidateRealtimeTopics, publishRealtimeBatch } = await sdk("andromedus/realtime");
const secretKey = randomUUID(), publishableKey = randomUUID(), secret = randomUUID(), project = "trial";
const control = randomUUID();
const config = {
  id: "project-id", slug: project, status: "active", tier: "free", ownerId: "test-owner", usageMode: "enforce",
  allowedOrigins: ["*"], signingSecret: secret,
  shardConfig: { strategy: "manual", shardCount: 3 },
  apiKeys: [["server", secretKey], ["publishable", publishableKey]].map(([role, key]) =>
    ({ id: role, role, keyHash: createHash("sha256").update(key).digest("hex") })),
  authConfig: { mode: "hs256", allowAnonymous: false },
};
const source = await build({
  entryPoints: [fileURLToPath(new URL("../src/index.ts", import.meta.url))],
  write: false, bundle: true, format: "esm", external: ["cloudflare:*"],
});
const mf = new Miniflare(convertV4MiniflareOptions({
  cf: false, script: source.outputFiles[0].text, modules: true, host: "127.0.0.1", port: 0,
  compatibilityDate: "2026-08-01", durableObjects: {
    LIVE_HUB: { className: "DurangoLiveHub", useSQLite: true },
    LIVE_USAGE: { className: "LiveUsage", useSQLite: true },
    LIVE_SCOPED_HUB: { className: "ScopedRealtimeHub", useSQLite: true },
  },
  bindings: { DURANGO_CONTROL_PLANE_URL: "https://example.test", DURANGO_LIVE_CONTROL_SECRET: control },
  outboundService: request => {
    assert.equal(request.url, "https://example.test/api/live/internal/projects/trial");
    return Response.json({ project: config });
  },
}));
const deadline = (p, label) => {
  const timeout = Promise.withResolvers();
  const timer = setTimeout(() => timeout.reject(new Error(label)), 6000);
  return Promise.race([p, timeout.promise]).finally(() => clearTimeout(timer));
};
try {
  const origin = (await mf.ready).origin;
  const internal = async (path, body) => {
    const res = await fetch(origin + "/v1/internal/" + path, {
      method: "POST", headers: { authorization: "Bearer " + control, "content-type": "application/json" },
      body: JSON.stringify({ slug: project, projectId: config.id, ...body }),
    });
    assert.equal(res.status, 200, await res.text());
  };
  const usage = async (op = { kind: "summary" }) => {
    const res = await fetch(origin + "/v1/internal/usage", {
      method: "POST", headers: { authorization: "Bearer " + control, "content-type": "application/json" },
      body: JSON.stringify({ account: { owner: config.ownerId, tier: config.tier, mode: config.usageMode }, op }),
    });
    assert.equal(res.status, 200);
    return res.json();
  };
  const url = origin + "/scoped";
  const live = createLiveServer({ url, project, secretKey });
  const topic = "team:blue:notes";
  const key = await grantBinding("team", "blue");
  const issued = await live.tokens.create({ user: { id: "alice" }, topics: [topic], expiresInSeconds: 300 });
  assert.ok(issued.jti);
  const socket = async (base, token) => mf.dispatchFetch(base + "/v1/projects/trial/ws?publishableKey=" + publishableKey + "&token=" + token,
    { headers: { Upgrade: "websocket" } });
  assert.equal((await socket(url, issued.token)).status, 401);
  const before = (await usage()).units.rowsWritten ?? 0;
  const bindings = [key, await grantBinding("member", "alice")];
  await live.grants.register({ jti: issued.jti, expiry: issued.expiresAt }, bindings);
  assert.ok((await usage()).units.rowsWritten - before >= bindings.length * config.shardConfig.shardCount, "meter grant inserts across shards");
  assert.equal((await socket(origin, issued.token)).status, 401);
  const ready = Promise.withResolvers(), event = Promise.withResolvers(), closed = Promise.withResolvers();
  const client = createAndromedusClient({ url, project, publishableKey, token: issued.token, waitForHello: true,
    tokenRotation: "reconnect-overlap", onReady: ready.resolve,
    onClose: e => { closed.resolve(e.code); return "stop"; } });
  try {
    client.subscribe(topic, { onEvent: event.resolve });
    await deadline(ready.promise, "subscription");
    const opts = { config: { url, projectSlug: project, serverKey: secretKey } };
    const batch = await publishRealtimeBatch([{ topic, event: "ordinary" }], { config: { ...opts.config, url: origin } });
    assert.equal(batch.delivered, 0);
    const ack = await invalidateRealtimeTopics([topic, "team:red:notes"], opts);
    assert.equal(ack.delivered, 1, JSON.stringify(ack));
    assert.equal((await deadline(event.promise, "invalidation")).kind, "invalidate");
    const sent = await publishRealtimeBatch([{ topic, event: "changed" }, { topic: "team:red:notes", event: "other" }], opts);
    assert.deepEqual(sent.results.map(item => item.delivered), [1, 0]);
    config.shardConfig.shardCount = 1;
    await internal("cache/invalidate");
    await usage({ kind: "project", project: config.id, cents: 0 });
    await live.grants.revoke([key]);
    await usage({ kind: "project", project: config.id, cents: null });
    assert.equal(await deadline(closed.promise, "revocation"), 4001);
    assert.equal((await socket(url, issued.token)).status, 401);
  } finally { client.dispose(); }
  const next = await live.tokens.create({ user: { id: "alice" }, topics: [topic] });
  await live.grants.register({ jti: next.jti, expiry: next.expiresAt }, [key]);
  const connected = await socket(url, next.token);
  assert.equal(connected.status, 101);
  connected.webSocket.accept();
  const message = Promise.withResolvers();
  connected.webSocket.addEventListener("message", e => {
    const msg = JSON.parse(e.data);
    if (msg.type === "error") message.resolve(msg.code);
  });
  connected.webSocket.send(JSON.stringify({ type: "subscribe", topic: "team:blue:billing" }));
  assert.equal(await deadline(message.promise, "exact topic check"), "forbidden");
  config.status = "suspended";
  await internal("projects/disconnect", { suspend: true });
  assert.equal((await socket(url, next.token)).status, 403);
  config.status = "active";
  await internal("cache/invalidate");
  assert.equal((await socket(url, next.token)).status, 401);
  await internal("projects/purge");
  console.log("Managed scoped realtime smoke passed");
} finally {
  await mf.dispose();
}
