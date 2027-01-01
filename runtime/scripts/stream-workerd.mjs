// Local, single-host comparison. Builds the Worker from source. Only generated
// test credentials enter this process. Use the SDK build under ../sdk/dist.
import assert from "node:assert/strict";
import { randomUUID, createHash } from "node:crypto";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { createLiveServer } from "../../sdk/dist/server.js";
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
const hidden = process.argv.includes("--hidden");
const backpressure = hidden || process.argv.includes("--backpressure");
const compareSlots = process.argv.includes("--slots");
for (const enabled of [false, true, true, false]) {
  const streamPings = hidden && enabled;
  const sample = backpressure || (!compareSlots && enabled);
  const compactStreams = !compareSlots || enabled;
  const mf = new Miniflare(
    convertV4MiniflareOptions({
      modules: true,
      script: source.outputFiles[0].text,
      cf: false,
      host: "127.0.0.1",
      port: 0,
      compatibilityDate: "2026-08-01",
      bindings: {
        DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([project]),
        ...(sample ? {
          LIVE_STREAM_SAMPLE_EVERY: "64",
          LIVE_STREAM_SAMPLE_PROJECT_ID: project.id,
          LIVE_STREAM_SAMPLE_HUB: "global",
          LIVE_STREAM_SAMPLE_UNTIL: new Date(Date.now() + 600_000).toISOString(),
        } : {}),
      },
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
    const live = createLiveServer({
      project: project.slug,
      url,
      secretKey: key,
    });
    const tokens = [];
    for (let i = 0; i < 32; i++)
      tokens.push(
        (
          await live.tokens.create({
            user: { id: "driver" + i },
            topics: ["auth:stream:locked:p1a"],
          })
        ).token,
      );
    const row = await trial(
      { url, project: project.slug, publishableKey: pk, tokens, compactStreams, streamPings },
      {
        room: "p1a", start: Date.now() + 3000, n: backpressure && !hidden ? 8 : 32, hz: 30,
        seconds: 8, ...(backpressure ? { holdMs: 700, exposeHold: !hidden && enabled } : {}),
      },
    );
    console.log(JSON.stringify({ sample, compactStreams, ...row }));
    assert.equal(row.compactFrames > 0, compactStreams);
    assert.equal(row.bindingFrames > 0, compactStreams);
    assert.equal(row.final, row.n * (row.n - 1));
    assert.equal(row.invalid + row.stale + row.duplicate, 0);
    assert.equal(row.close.timedOut + row.close.unclean, 0);
    if (hidden) {
      assert.ok(row.held > 0);
      assert.equal(row.sdkBursts.overBudget, 0);
      if (enabled) assert.equal(row.bursts.overBudget, 0);
    }
    if (backpressure && !enabled) {
      assert.ok(row.held > 0);
      assert.equal(row.errors.limit_exceeded ?? 0, row.relayLimits);
      assert.ok(Object.keys(row.errors).every((code) => code === "limit_exceeded"));
    } else {
      assert.deepEqual(row.errors, {});
      if (backpressure) assert.ok(row.coalescedOrCancelled > 0);
    }
  } finally {
    await mf.dispose();
  }
}
