// Local SQLite stress probe. Exercises the same per-connection transactions as
// a reconnect wave, without opening real sockets or making provider requests.
import assert from "node:assert/strict";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";

const bundle = await build({
  stdin: { resolveDir: process.cwd(), contents: `
    import { accountOperation } from "./src/account-usage";
    export class Probe {
      constructor(ctx) { this.storage = ctx.storage; }
      async fetch(request) {
        const { tier, first, count, kind } = await request.json();
        const account = { owner: "test", tier, revision: 1, mode: "enforce" };
        const run = (op, source) => this.storage.transactionSync(() =>
          accountOperation(this.storage.kv, { account, op, source }, Date.now()));
        let rejected = 0;
        for (let i = first; i < first + count; i++) {
          const source = i % 100 + ":ws:" + i;
          try {
            run(kind === "open" ? { kind: "admit", connect: true }
              : { kind: "report", units: {}, snapshot: { sockets: 0 } }, source);
          } catch (error) {
            if (error.status !== 429) throw error;
            rejected++;
          }
        }
        return Response.json({ rejected, connections: run({ kind: "summary" }).connections });
      }
    }
    export default { fetch(request, env) {
      return env.PROBE.get(env.PROBE.idFromName(new URL(request.url).pathname)).fetch(request);
    }};
  ` },
  bundle: true, format: "esm", write: false,
});
const mf = new Miniflare(convertV4MiniflareOptions({
  modules: true, script: bundle.outputFiles[0].text, compatibilityDate: "2026-08-01",
  durableObjects: { PROBE: { className: "Probe", useSQLite: true } },
}));
try {
  for (const [tier, limit] of [["pro", 10000], ["scale", 50000]]) {
    const began = performance.now();
    for (const kind of ["open", "close"]) {
      for (let first = 0; first < limit; first += 500) {
        const more = kind === "open" && first + 500 === limit;
        const response = await mf.dispatchFetch("http://test/" + tier, {
          method: "POST", body: JSON.stringify({ tier, first, kind, count: more ? 501 : 500 }),
        });
        assert.equal(response.status, 200);
        const stats = await response.json();
        assert.equal(stats.rejected, more ? 1 : 0);
        assert.equal(stats.connections, kind === "open" ? first + 500 : limit - first - 500);
      }
    }
    console.log(tier, limit, "connection lifecycles, overflow rejected, 0 left,", Math.round(performance.now() - began), "ms");
  }
} finally {
  await mf.dispose();
}
