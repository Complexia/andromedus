// Stream placement smoke test. Builds the Worker from source. Only generated
// test credentials enter this process. Use the SDK build under ../sdk/dist.
import assert from "node:assert/strict";
import { randomUUID, createHash } from "node:crypto";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { createLiveServer } from "../../sdk/dist/server.js";
import {
  measureStreamRoutes,
  selectStreamRoute,
  buildLiveWebSocketUrl,
} from "../../sdk/dist/index.js";
import { trial } from "./stream-trial.mjs";

const key = randomUUID(),
  pk = randomUUID();
const hash = (value) => createHash("sha256").update(value).digest("hex");
const project = {
  slug: "timing",
  id: randomUUID(),
  status: "active",
  tier: "pro",
  unmetered: true,
  shardConfig: { strategy: "manual", shardCount: 4 },
  signingSecret: randomUUID(),
  allowedOrigins: [],
  authConfig: { mode: "hs256", allowAnonymous: false },
  apiKeys: [
    { role: "server", id: "server", keyHash: hash(key) },
    { role: "publishable", id: "pk", keyHash: hash(pk) },
  ],
};
const source = await build({
  entryPoints: [fileURLToPath(new URL("../src/index.ts", import.meta.url))],
  external: ["cloudflare:*"],
  format: "esm",
  write: false,
  bundle: true,
});

const mf = new Miniflare(
  convertV4MiniflareOptions({
    modules: true,
    script: source.outputFiles[0].text,
    cf: false,
    host: "127.0.0.1",
    port: 0,
    compatibilityDate: "2026-08-01",
    bindings: { DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([project]) },
    durableObjects: {
      LIVE_HUB: { className: "DurangoLiveHub", useSQLite: true },
    },
    outboundService: () => {
      throw Error("Unexpected outbound request");
    },
  }),
);
try {
  const url = (await mf.ready).origin;
  const config = { url, project: project.slug, publishableKey: pk };
  const live = createLiveServer({ ...config, secretKey: key });
  const routes = [
    { hub: "shard-0", locationHint: "oc" },
    { hub: "shard-1", locationHint: "wnam" },
  ];
  const issue = () => Promise.all(routes.map((route) => live.streamProbe(route)));
  const probes = await issue();
  let opened = 0;
  class CountedSocket extends WebSocket {
    constructor(...args) {
      super(...args);
      opened++;
    }
  }
  const measure = tickets => measureStreamRoutes({ ...config, WebSocket: CountedSocket }, tickets);
  // Identical calls on one device should share only the live probes.
  const local = await Promise.all(Array.from({ length: 8 }, () => measure(probes)));
  assert.ok(local.every(report => report.length === routes.length));
  assert.equal(opened, routes.length);
  // Distinct players always measure their own routes, even on loopback.
  const players = await Promise.all(Array.from({ length: 8 }, issue));
  const start = performance.now();
  const reports = await Promise.all(players.map(measure));
  assert.ok(reports.every(report => report.length === routes.length));
  assert.equal(opened, routes.length * (1 + players.length));
  console.log({ players: players.length, routes: routes.length, opened, groupMs: performance.now() - start });
  const { selected } = selectStreamRoute(routes, reports);
  const room = "race";
  const tokens = await Promise.all(
    [0, 1].map(
      async (i) =>
        (await live.streamSession({ ...selected, userId: "driver" + i, room }))
          .token,
    ),
  );

  async function forbidden(ticket, hub, message) {
    const ws = new WebSocket(buildLiveWebSocketUrl({ ...config, hub }), [
      "durango-live.v1",
      "durango-live.pk." + pk,
      "durango-live.auth." + ticket,
    ]);
    try {
      const result = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(Error("no reply")), 3000);
        ws.onerror = () => {
          clearTimeout(timer);
          resolve("upgrade failed");
        };
        ws.onmessage = ({ data }) => {
          const m = JSON.parse(data);
          if (message && m.type === "hello") ws.send(JSON.stringify(message));
          else {
            clearTimeout(timer);
            resolve(m.code ?? m.type);
          }
        };
      });
      assert.equal(result, message ? "forbidden" : "upgrade failed");
    } finally {
      ws.close();
    }
  }
  await forbidden(tokens[0], routes.find((r) => r.hub !== selected.hub).hub);
  await forbidden(probes[0].token, probes[0].hub, {
    type: "subscribe",
    topic: "public",
  });
  await forbidden(tokens[0], selected.hub, {
    type: "subscribe",
    topic: "auth:stream:locked:other",
  });
  await forbidden(tokens[0], selected.hub, { type: "auth", token: tokens[1] });
  await forbidden(tokens[0], selected.hub, {
    type: "rpc_req",
    kind: "query",
    id: "q",
    path: "scores",
    args: {},
  });
  const stats = await trial(
    { ...config, hub: selected.hub, tokens },
    { n: 2, hz: 10, seconds: 3, room, start: Date.now() + 2000 },
  );
  assert.equal(stats.join.ready, 2);
  assert.equal(stats.invalid, 0);
  assert.equal(stats.final, 2);
  assert.ok(stats.delivered > 0);
  console.log({
    delivered: stats.delivered,
    expected: stats.expected,
    latency: stats.local,
  });
} finally {
  await mf.dispose();
}
