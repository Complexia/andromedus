// Exercise a generated project in a Worker isolate without a hosted account.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseEnv } from "node:util";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { createLiveServer } from "../../sdk/dist/server.js";

const dir = mkdtempSync(join(tmpdir(), "andromedus-"));
let mf;
try {
  const script = fileURLToPath(new URL("./init-project.mjs", import.meta.url));
  execFileSync(process.execPath, [script], { cwd: dir });
  const read = name => parseEnv(readFileSync(join(dir, name), "utf8"));
  const { ANDROMEDUS_PROJECT: project, ANDROMEDUS_SECRET_KEY: secretKey } = read(".env.server");
  const config = JSON.parse(readFileSync(new URL("../wrangler.jsonc", import.meta.url), "utf8"));
  const source = await build({
    entryPoints: [fileURLToPath(new URL("../" + config.main, import.meta.url))],
    write: false, bundle: true, format: "esm", external: ["cloudflare:*"],
  });
  mf = new Miniflare(convertV4MiniflareOptions({
    cf: false, script: source.outputFiles[0].text, modules: true, host: "127.0.0.1", port: 0,
    compatibilityDate: config.compatibility_date, bindings: { ...config.vars, ...read(".dev.vars") },
    durableObjects: Object.fromEntries(config.durable_objects.bindings.map(b =>
      [b.name, { className: b.class_name, useSQLite: true }])),
    outboundService: () => { throw Error("Unexpected outbound request"); },
  }));
  const url = (await mf.ready).origin;
  const live = createLiveServer({ url, project, secretKey });
  await live.state.set("example", { value: 42 });
  assert.deepEqual((await live.state.get("example")).value, { value: 42 });
  const issued = await createLiveServer({ url: url + "/scoped", project, secretKey })
    .tokens.create({ user: { id: "alice" }, topics: ["team:blue:notes"], expiresInSeconds: 300 });
  assert.ok(issued.jti);
  console.log("Self-hosted state and scoped token issuance passed");
} finally {
  await mf?.dispose();
  rmSync(dir, { recursive: true, force: true });
}
