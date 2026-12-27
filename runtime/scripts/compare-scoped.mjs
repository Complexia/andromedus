// Run with Node 22+ from a consumer with the matching andromedus package installed.
// Uses two disposable local Workers, credentials and a simulated control plane.
import assert from "node:assert/strict";
import { randomUUID, createHash } from "node:crypto";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

const consumer = createRequire(process.cwd() + "/package.json");
const sdk = name => import(pathToFileURL(consumer.resolve(name)));
const { createAndromedusClient } = await sdk("andromedus");
const { createClientToken, createLiveServer } = await sdk("andromedus/server");
const { grantBinding, invalidateRealtimeTopics } = await sdk("andromedus/realtime");
const src = fileURLToPath(new URL("../src/", import.meta.url));

async function compare(shared) {
  const secretKey = randomUUID(), secret = randomUUID(), project = "trial";
  const publishableKey = randomUUID(), control = randomUUID();
  const config = {
    id: "trial-id", slug: project, status: "active", tier: "pro", unmetered: true,
    allowedOrigins: ["*"], signingSecret: secret, shardConfig: { strategy: "manual", shardCount: 3 },
    apiKeys: [["server", secretKey], ["publishable", publishableKey]].map(([role, key]) =>
      ({ id: role, role, keyHash: createHash("sha256").update(key).digest("hex") })),
    authConfig: { mode: "hs256", allowAnonymous: false, scopedTopicPrefixes: ["org:"] },
  };
  const source = await build({
    ...(shared ? { entryPoints: [src + "index.ts"] } : {
      stdin: { contents: `import {createScopedRealtimeWorker,ScopedRealtimeHub} from "./scoped-realtime";
        export {ScopedRealtimeHub};
        export default createScopedRealtimeWorker({ project: "trial", shards: 3 });`,
        resolveDir: src, loader: "ts" },
    }),
    write: false, bundle: true, format: "esm", external: ["cloudflare:*"],
  });
  let available = true;
  let requests = 0;
  const mf = new Miniflare(convertV4MiniflareOptions({
    cf: false, script: source.outputFiles[0].text, modules: true, host: "127.0.0.1", port: 0,
    compatibilityDate: "2026-08-01", durableObjects: shared ? {
      LIVE_HUB: { className: "DurangoLiveHub", useSQLite: true },
      LIVE_USAGE: { className: "LiveUsage", useSQLite: true },
      LIVE_SCOPED_HUB: { className: "ScopedRealtimeHub", useSQLite: true },
    } : { LIVE_HUB: { className: "ScopedRealtimeHub", useSQLite: true } },
    bindings: shared ? { DURANGO_CONTROL_PLANE_URL: "https://example.test", DURANGO_LIVE_CONTROL_SECRET: control } :
      { DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([config]), LIVE_DISABLE_HOSTED_FUNCTIONS: "true" },
    outboundService: request => {
      assert.equal(request.url, "https://example.test/api/live/internal/projects/trial");
      requests++;
      return available ? Response.json({ project: config }) : new Response(null, { status: 503 });
    },
  }));
  const deadline = async p => {
    const timeout = Promise.withResolvers();
    const timer = setTimeout(() => timeout.reject(new Error("Socket timed out")), 5000);
    try { return await Promise.race([p, timeout.promise]); } finally { clearTimeout(timer); }
  };
  try {
    const origin = (await mf.ready).origin;
    const url = origin + (shared ? "/scoped" : "");
    const live = createLiveServer({ url, project, secretKey });
    const topic = "org:blue:notes", key = await grantBinding("org", "blue");
    const options = { config: { url, projectSlug: project, serverKey: secretKey } };
    const user = { id: "alice" }, topics = [topic], expiresInSeconds = 300, jti = randomUUID();
    const issued = shared ? await live.tokens.create({ user, topics, expiresInSeconds }) :
      { token: await createClientToken({ secret, user, expiresInSeconds, claims: { jti, topics } }),
        jti, expiresAt: Date.now() + 300000 };
    await live.grants.register({ jti: issued.jti, expiry: issued.expiresAt }, [key]);
    const second = await grantBinding("org", "red");
    await live.grants.register({ jti: randomUUID(), expiry: Date.now() + 300000 }, [second]);
    const ready = Promise.withResolvers(), closed = Promise.withResolvers();
    async function handshake() {
      const path = new URL(url + "/v1/projects/" + project + "/ws");
      path.search = new URLSearchParams({ publishableKey, token: issued.token }).toString();
      const res = await mf.dispatchFetch(path.href, { headers: { Upgrade: "websocket" } });
      if (res.webSocket) {
        res.webSocket.accept();
        res.webSocket.close(1000);
      }
      return res.status;
    }
    assert.equal(await handshake(), 101);
    const client = createAndromedusClient({ url, project, publishableKey, token: issued.token, waitForHello: true,
      onReady: ready.resolve, onClose: e => { closed.resolve(e.code); return "stop"; } });
    try {
      let received = 0;
      client.subscribe(topic, { onEvent: () => { received++; } });
      await deadline(ready.promise);
      async function send() {
        const result = await invalidateRealtimeTopics([topic], options);
        assert.equal(result.delivered, 1);
      }
      await send();
      const samples = [];
      for (let i = 0; i < 100; i++) {
        const start = performance.now();
        await send();
        samples.push(performance.now() - start);
      }
      samples.sort((a, b) => a - b);
      available = false;
      await send(); // warm project config
      if (shared) {
        const clear = await fetch(origin + "/v1/internal/cache/invalidate", {
          method: "POST", headers: { authorization: "Bearer " + control, "content-type": "application/json" },
          body: JSON.stringify({ slug: project, projectId: config.id }),
        });
        assert.equal(clear.status, 200);
        const prior = requests;
        const blocked = await fetch(url + "/v1/projects/" + project + "/invalidate", {
          method: "POST", headers: { authorization: "Bearer " + secretKey, "content-type": "application/json" },
          body: JSON.stringify({ topics: [topic] }),
        });
        assert.equal(blocked.status, 503);
        assert.equal(await handshake(), 503);
        await assert.rejects(live.grants.revoke([second]));
        assert.ok(requests > prior);
      } else {
        await send();
        assert.equal(await handshake(), 101);
        await live.grants.revoke([second]);
        assert.equal(requests, 0);
      }
      available = true;
      if (shared) await live.grants.revoke([second]);
      await send();
      await live.grants.revoke([key]);
      assert.equal(await deadline(closed.promise), 4001);
      assert.equal(await handshake(), 401);
      assert.equal(received, shared ? 103 : 104);
      console.log({ shared, received, medianMs: samples[49], p95Ms: samples[94], p99Ms: samples[98], requests });
    } finally { client.dispose(); }
  } finally { await mf.dispose(); }
}
await compare(false);
await compare(true);
