// Local end-to-end trial. The control plane and claim are simulated.
// The generated frontend, CLI, Worker, Durable Objects and R2 run locally.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { Miniflare, convertV4MiniflareOptions } from "miniflare";
import { runCli } from "../../sdk/dist/cli.js";

const root = fileURLToPath(new URL("../", import.meta.url));
const sdk = fileURLToPath(new URL("../../sdk", import.meta.url));
const source = await build({
  stdin: {
    contents: `
    import api,{HostingService} from "./src/index";
    export {DurangoLiveHub,LiveHosting} from "./src/index";
    import {serveHosted} from "./src/hosting";
    export default {fetch(req,env){
      return new URL(req.url).hostname.endsWith(".durango.run") ? serveHosted(req,env) : api.fetch(req,env);
    }};
  `,
    resolveDir: root,
  },
  write: false,
  bundle: true,
  format: "esm",
  external: ["cloudflare:workers"],
});
const temp = mkdtempSync(join(root, ".mossbell-"));
const branch = "mossbell";
const edge = "https://api.andromedus.dev";
const claim = randomUUID(),
  owner = randomUUID(),
  control = randomUUID();
const credentials = { publishableKey: randomUUID(), secretKey: randomUUID(), signingSecret: randomUUID() };
const project = {
  id: randomUUID(),
  name: branch,
  slug: branch,
  edgeUrl: edge,
  endpointUrl: edge,
  expiresAt: new Date(Date.now() + 72 * 3600000).toISOString(),
  isAnonymous: true,
};
const hash = (value) => createHash("sha256").update(value).digest("hex");
const options = () =>
  convertV4MiniflareOptions({
    modules: true,
    script: source.outputFiles[0].text,
    compatibilityDate: "2026-08-01",
    bindings: {
      DURANGO_LIVE_CONTROL_SECRET: control,
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([
        {
          ...project,
          allowedOrigins: [],
          authConfig: { mode: "open", allowAnonymous: true },
          signingSecret: credentials.signingSecret,
          apiKeys: [
            { id: "pk", role: "publishable", keyHash: hash(credentials.publishableKey) },
            {
              id: "server",
              role: "server",
              keyHash: hash(project.isAnonymous ? credentials.secretKey : owner),
            },
          ],
        },
      ]),
    },
    workerLoaders: { FUNCTION_LOADER: {} },
    r2Buckets: ["STORAGE_BUCKET"],
    durableObjects: {
      LIVE_HUB: { className: "DurangoLiveHub", useSQLite: true },
      LIVE_HOSTING: { className: "LiveHosting", useSQLite: true },
    },
  });
const mf = new Miniflare(options());
let cwd = temp;
const env = {};
const local = async (input, init = {}) => {
  const url = String(input);
  if (url === "https://andromedus.dev/api/live/sandbox")
    return Response.json({
      project,
      credentials,
      claim: { token: claim, url: "https://andromedus.dev/claim/" + claim },
    });
  if (url === "https://andromedus.dev/api/live/claim/" + claim)
    return Response.json({
      project,
      status: project.isAnonymous ? "claimable" : "claimed",
    });
  return mf.dispatchFetch(url, {
    ...init,
    headers: Object.fromEntries(new Headers(init.headers)),
    signal: undefined,
  });
};
async function run(...args) {
  const output = [];
  const exit = await runCli([...args, "--json"], {
    cwd,
    env,
    fetch: local,
    stdout: (s) => output.push(s),
    stderr: () => {},
  });
  assert.equal(output.length, 1, args[0]);
  const value = JSON.parse(output[0]);
  if (exit !== 0) throw new Error(value.message ?? args[0] + " failed");
  if (args[0] !== "claim")
    for (const token of [owner, claim, credentials.secretKey, credentials.signingSecret])
      assert(!output[0].includes(token), "credential disclosure");
  return value;
}
try {
  await run("create", branch, "--auth", "none");
  cwd = join(temp, branch);
  const pkg = join(cwd, "package.json");
  const starter = JSON.parse(readFileSync(pkg, "utf8"));
  starter.dependencies.andromedus = "file:" + sdk;
  writeFileSync(pkg, JSON.stringify(starter));
  execFileSync("bun", ["install", "--ignore-scripts"], { cwd, stdio: "inherit" });
  const preview = await run("preview", "--branch", branch);
  assert(preview.release && preview.backendVersion);
  assert((await run("doctor", "--preview", branch)).healthy);
  const call = (path, args) =>
    local(edge + "/v1/projects/" + branch + "/fn/" + path, {
      method: "POST",
      headers: { "x-andromedus-publishable-key": credentials.publishableKey },
      body: JSON.stringify(args),
    });
  assert(
    (await call("mutation", { path: "tasks:create", args: { title: "town clock", roomId: "demo" } })).ok,
  );
  assert.equal((await call("mutation", { path: "tasks:create", args: {} })).status, 400);
  const diagnosis = await run("doctor", "--preview", branch);
  assert.equal(diagnosis.sample.failures, 1);
  assert.equal((await run("trace", diagnosis.sample.traceIds[0], "--preview", branch)).logs.length, 1);
  assert.equal((await run("claim", "--preview", branch)).status, "claimable");
  project.isAnonymous = false;
  project.expiresAt = null;
  await mf.setOptions(options());
  assert.equal((await run("claim", "--preview", branch)).status, "claimed");
  env.ANDROMEDUS_CLAIMED_KEY = owner;
  const deploy = () => run("deploy", "--claimed", branch);
  const release = await deploy();
  assert.equal(release.url, preview.url);
  assert.equal(
    (await (await call("query", { path: "tasks:list", args: { roomId: "demo" } })).json()).value[0].title,
    "town clock",
  );
  assert.match(await (await local(release.url)).text(), /mossbell/i);
  await deploy();
  const inspection = await run("release", "inspect", "--app", "--claimed", branch);
  assert(inspection.backend.previous.compatible);
  const restored = await run(
    "release",
    "rollback",
    "--app",
    "--claimed",
    branch,
    "--confirm",
    inspection.backend.release,
  );
  assert.equal(restored.site.release, release.release);
  assert.equal(restored.backend.version, release.backendVersion);
  console.log(
    "Mossbell passed locally: create, Vite, preview, writes, doctor, trace, simulated claim, owner redeploy, paired rollback.",
  );
} finally {
  await mf.dispose();
  rmSync(temp, { recursive: true, force: true });
}
