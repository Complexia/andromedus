import { afterEach, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { previewFingerprint, previewTreeChanged, runCli } from "./cli";
import { collectAssets } from "./hosting";

const dirs: string[] = [];
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function fixture(mode?: "managed" | "guest" | "none") {
  const cwd = mkdtempSync(join(tmpdir(), "andromedus-preview-"));
  dirs.push(cwd);
  if (mode) writeFileSync(join(cwd, "andromedus.json"), JSON.stringify({ auth: mode }));
  const dist = join(cwd, "dist");
  mkdirSync(dist);
  writeFileSync(join(dist, "index.html"), "Hello");
  const output: string[] = [];
  const calls: string[] = [];
  const env: Record<string, string> = { ANDROMEDUS_SECRET_KEY: "production-credential", ANDROMEDUS_PROJECT: "production" };
  const state = { ended: "", name: "", live: "first", deleted: false, claimed: false, pending: false };
  const app = "https://amd-example.durango.run";
  const projectId = "preview-project";
  const run = (...args: string[]) =>
    runCli([...args, "--json"], {
      cwd,
      env,
      stdout: (s) => output.push(s),
      stderr: (s) => output.push(s),
      fetch: async (input, init) => {
        const url = String(input);
        const headers = new Headers(init?.headers);
        const auth = headers.get("authorization");
        calls.push(url + "|" + auth);
        if (url.endsWith("/api/live/sandbox/receipt")) {
          expect(auth).toBe("Bearer claim-private");
          return Response.json({ status: state.ended });
        }
        if (url.endsWith("/api/live/sandbox")) {
          state.ended = "";
          if (init?.method === "DELETE") {
            expect(auth).toBe("Bearer claim-private");
            return Response.json({}, { status: state.deleted ? 200 : 503 });
          }
          state.name = JSON.parse(String(init?.body)).name;
          const body = JSON.parse(String(init?.body));
          expect(body.appAuth).toBe(mode ? undefined : true);
          expect(body.managedAuth).toBe(mode === "none" ? undefined : mode);
          return Response.json(
            {
              project: {
                id: projectId,
                slug: "sandbox-1",
                name: "Test",
                edgeUrl: "https://api.andromedus.dev",
                endpointUrl: "https://api.andromedus.dev",
                isAnonymous: true,
                expiresAt: new Date(Date.now() + 3600000).toISOString(),
              },
              credentials: {
                publishableKey: "dl_pub_test",
                secretKey: "dl_sec_private",
                signingSecret: "jwt-private",
              },
              claim: { token: "claim-private", url: "https://andromedus.dev/claim/claim-private" },
            },
            { status: 201 },
          );
        }
        if (url.endsWith("/api/live/claim/claim-private")) {
          expect(auth).toBeNull();
          return Response.json({status:state.claimed ? "claimed" : "claimable", disconnectPending:state.pending, project:{slug:"sandbox-1"}});
        }
        if (url === app) {
          expect(init?.method).toBe("HEAD");
          expect(auth).toBeNull();
          return new Response(null, { headers: { "x-andromedus-release": state.live } });
        }
        expect(auth).toBe(state.claimed ? "Bearer " + env.ANDROMEDUS_CLAIMED_KEY : "Bearer dl_sec_private");
        expect(headers.get("x-andromedus-preview")).toBe(state.claimed ? null : projectId);
        if (url.endsWith("/hosting/reserve") && state.ended)
          return Response.json({ error: "Not available" }, {status: 404});
        if (url.endsWith("/hosting/reserve")) return Response.json({ url: app, release: null });
        if (url.endsWith("/hosting/prepare")) return Response.json({ uploadId: "up", missing: [] });
        if (url.endsWith("/hosting/publish")) return Response.json({ url: app, release: "first" });
        throw Error("Unexpected request " + url);
      },
    });
  return { cwd, env, run, calls, output, state, dist, file: join(cwd, ".andromedus/previews/feat-x/cloud.json") };
}

test("preview provisions the sign-in option selected during create", async () => {
  for (const mode of ["managed", "guest", "none"] as const) {
    const { run } = fixture(mode);
    expect(await run("preview", "--branch", "demo", "--out", "dist")).toBe(0);
  }
});

test("a malformed auth setting cannot silently provision a public preview", async () => {
  const { cwd, run, calls } = fixture();
  writeFileSync(join(cwd, "andromedus.json"), JSON.stringify({ auth: "unknown" }));
  expect(await run("preview", "--branch", "demo", "--out", "dist")).toBe(1);
  expect(calls).toEqual([]);
});

test("an explicit app name is independent of the local preview branch", async () => {
  const { run, state } = fixture();
  expect(await run("preview", "--branch", "feat/x", "--name", "Mossbell", "--out", "dist")).toBe(0);
  expect(state.name).toBe("Mossbell");
});

test("missing or ambiguous preview targets never reach the configured production backend", async () => {
  const { run, calls } = fixture();
  for (const args of [
    ["deploy", "--app", "--preview"],
    ["deploy", "--app", "--preview", "missing"],
    ["dev", "--preview", "other", "--cloud"],
    ["preview", "--branch", "x", "--url", "https://example.org"],
    ["deploy", "--app", "--claimed", "a", "--preview", "b"],
    ["preview", "rollback", "--branch", "oops"],
    ["deploy", "--branch", "x"],
    ["preview", "--branch="],
    ["deploy", "--app", "--dry-run=true"],
    ["preview", "--share=false"],
  ])
    expect(await run(...args)).toBe(1);
  expect(calls).toEqual([]);
});

test("preview isolates credentials, detects stale releases and retains local state for cleanup retries", async () => {
  const { run, calls, output, state, file } = fixture();
  const publish = () => run("preview", "--branch", "feat/x", "--out", "dist");
  expect(await publish()).toBe(0);
  if (process.platform !== "win32") expect(statSync(file).mode & 0o777).toBe(0o600);
  expect(await run("preview", "list")).toBe(0);
  expect(output.join(" ")).not.toMatch(/private|production-credential/);
  const count = calls.length;
  expect(await run("preview", "delete", "feat-x", "--local-only")).toBe(1);
  expect(await run("preview", "create", "feat-x")).toBe(1);
  expect(await run("env", "set", "TOKEN", "oops", "--preview", "feat-x")).toBe(1);
  expect(calls.length).toBe(count);
  state.live = "old";
  expect(await publish()).toBe(1);
  expect(output.join(" ")).toContain("not confirmed");
  expect(calls.join(" ")).not.toContain("production-credential");
  expect(await run("preview", "delete", "feat/x")).toBe(1);
  expect(existsSync(file)).toBe(true);
  state.deleted = true;
  expect(await run("preview", "delete", "feat/x")).toBe(0);
  expect(existsSync(file)).toBe(false);
});

test("refuses private content and links in static exports", () => {
  const { dist } = fixture();
  writeFileSync(join(dist, "bundle.js"), "production-credential");
  expect(() => collectAssets(dist, ["production-credential"])).toThrow(/credential/);
  writeFileSync(join(dist, "bundle.js"), "dgo_" + "k".repeat(43));
  expect(() => collectAssets(dist, [])).toThrow(/credential/);
  writeFileSync(join(dist, "bundle.js"), "mtl_cli_" + "a".repeat(64));
  expect(() => collectAssets(dist, [])).toThrow(/credential/);
  writeFileSync(join(dist, "bundle.js"), "and_revoke_" + "a".repeat(64));
  expect(() => collectAssets(dist, [])).toThrow(/credential/);
  writeFileSync(join(dist, "bundle.js"), "");
  if (process.platform !== "win32") {
    symlinkSync("../", join(dist, "escape"));
    expect(() => collectAssets(dist, [])).toThrow(/Refusing/);
  }
});

test("environment writes reserve branch names before provisioning and reject corrupt files", async () => {
  const { run, calls, file, output } = fixture();
  expect(await run("env", "set", "TOKEN", "local-only", "--preview", "feat/x")).toBe(0);
  expect(await run("preview", "--branch", "feat-x", "--out", "dist")).toBe(1);
  expect(calls.length).toBe(0);
  writeFileSync(join(file, "..", "env.json"), '{"TOKEN":local-only}');
  expect(await run("env", "list", "--preview", "feat/x")).toBe(1);
  expect(output.join(" ")).not.toContain("local-only");
});

test("prebuilt previews reject publishable keys for other apps", async () => {
  const { run, dist, calls, output } = fixture();
  writeFileSync(join(dist, "app.js"), "const key = 'and_pub_" + "a".repeat(32) + "';");
  expect(await run("preview", "--branch", "feat/x", "--out", "dist")).toBe(1);
  expect(output.join(" ")).toContain("different project's publishable key");
  expect(calls.join(" ")).not.toContain("/hosting/prepare");
});

test("claim needs a separate owner key and never trusts project-provided credentials or destination hosts", async () => {
  const { cwd, run, state, calls, output, env, file } = fixture();
  expect(await run("preview", "--branch", "feat/x", "--out", "dist")).toBe(0);
  calls.length = 0;
  const deploy = () => run("deploy", "--app", "--claimed", "feat/x", "--out", "dist");
  const key = crypto.randomUUID();
  writeFileSync(join(cwd, ".env.local"), "ANDROMEDUS_CLAIMED_KEY=" + key);
  expect(await deploy()).toBe(1);
  env.ANDROMEDUS_CLAIMED_KEY = "dl_sec_private";
  expect(await deploy()).toBe(1);
  env.ANDROMEDUS_CLAIMED_KEY = key;
  const record = JSON.parse(readFileSync(file, "utf8"));
  writeFileSync(file, JSON.stringify({...record, project:{...record.project, edgeUrl:"https://other.invalid"}}));
  expect(await deploy()).toBe(1);
  expect(calls.length).toBe(0);
  writeFileSync(file, JSON.stringify(record));
  expect(await deploy()).toBe(1);
  expect(calls).toEqual(["https://andromedus.dev/api/live/claim/claim-private|null"]);
  state.claimed = true;
  state.pending = true;
  expect(await deploy()).toBe(1);
  expect(calls.join(" ")).not.toContain("Bearer");
  state.pending = false;
  expect(await deploy()).toBe(0);
  expect(calls.join(" ")).toContain("Bearer " + key);
  expect(calls.join(" ")).not.toMatch(/production-credential|dl_sec_private/);
  expect(output.join(" ")).not.toContain(key);
  expect(readFileSync(file, "utf8")).not.toContain(key);
});

test("named environments use independent secret stores and never fall back to the default project", async () => {
  const { cwd, run, env, output, calls } = fixture();
  env.MAIL_TOKEN = crypto.randomUUID();
  expect(await run("env", "set", "MAIL", "--from-env", "MAIL_TOKEN", "--environment", "dev")).toBe(0);
  expect(output.join(" ")).not.toContain(env.MAIL_TOKEN);
  expect(statSync(join(cwd, ".andromedus/env.dev.json")).mode & 0o777).toEqual(0o600);
  expect(await run("env", "list", "--environment", "prod")).toBe(0);
  expect(JSON.parse(output.at(-1)!).keys).toEqual([]);
  expect(await run("doctor", "--environment", "prod")).toBe(1);
  expect(JSON.parse(output.at(-1)!)).toMatchObject({ ok: false, code: "check_credentials" });
  expect(await run("deploy", "--environment", "dev", "--preview", "branch")).toBe(1);
  expect(calls).toEqual([]);
});

test("a paired rollback refuses mismatched releases before sending a write", async () => {
  const { cwd, env } = fixture();
  let writes = 0;
  let result = "";
  expect(
    await runCli(["release", "rollback", "--app", "--confirm", "active", "--json"], {
      cwd,
      env,
      stdout: (s) => {
        result = s;
      },
      fetch: async (url, init) => {
        if (init?.method !== "GET") writes++;
        return Response.json(
          String(url).endsWith("/fn/release")
            ? { version: "current", release: "active", previous: { version: "last", compatible: true } }
            : { previous: "previous", backendVersion: "current", previousBackendVersion: "unrelated" },
        );
      },
    }),
  ).toBe(1);
  expect(JSON.parse(result).message).toContain("not paired");
  expect(writes).toBe(0);
});

test("named deployments reject foreign credentials before staging a prebuilt app", async () => {
  for (const [name, other] of [
    ["dev", "PROD"],
    ["prod", "DEV"],
  ]) {
    const { cwd, dist } = fixture();
    const env = {
      ANDROMEDUS_DEV_PROJECT: "dev",
      ANDROMEDUS_DEV_SECRET_KEY: "development-private",
      ANDROMEDUS_DEV_PUBLISHABLE_KEY: "development-public",
      ANDROMEDUS_PROD_PROJECT: "prod",
      ANDROMEDUS_PROD_SECRET_KEY: "production-private",
      ANDROMEDUS_PROD_PUBLISHABLE_KEY: "production-public",
    } as Record<string, string>;
    for (const key of ["PUBLISHABLE_KEY", "SECRET_KEY"]) {
      const calls: string[] = [];
      const output: string[] = [];
      writeFileSync(join(dist, "app.js"), env["ANDROMEDUS_" + other + "_" + key]!);
      expect(
        await runCli(["deploy", "--app", "--environment", name!, "--out", "dist", "--json"], {
          cwd,
          env,
          stdout: (s) => output.push(s),
          stderr: (s) => output.push(s),
          fetch: async (input) => {
            calls.push(String(input));
            return Response.json({ url: "https://app.example", release: null });
          },
        }),
      ).toBe(1);
      expect(output.join(" ")).toMatch(
        key === "SECRET_KEY" ? /credential|secret/i : /different project's publishable key/,
      );
      expect(calls).toHaveLength(1);
      expect(calls[0]).toContain("/hosting/reserve");
    }
  }
});

test("dev rejects secrets from production, default and preview function stores before staging", async () => {
  const { cwd, dist, run } = fixture();
  const env = {
    ANDROMEDUS_DEV_PROJECT: "dev",
    ANDROMEDUS_DEV_SECRET_KEY: "development-private",
    ANDROMEDUS_DEV_PUBLISHABLE_KEY: "development-public",
  };
  const calls: string[] = [];
  const output: string[] = [];
  const deploy = () =>
    runCli(["deploy", "--app", "--environment", "dev", "--out", "dist", "--json"], {
      cwd,
      env,
      stdout: (line) => output.push(line),
      stderr: (line) => output.push(line),
      fetch: async (input) => {
        const url = String(input);
        calls.push(url);
        if (url.endsWith("/hosting/reserve")) return Response.json({ url: "https://app.example", release: null });
        if (url.endsWith("/hosting/prepare")) return Response.json({ uploadId: "up", missing: [] });
        if (url.endsWith("/hosting/publish")) return Response.json({ url: "https://app.example", release: "ok" });
        return new Response(null, { headers: { "x-andromedus-release": "ok" } });
      },
    });
  for (const flags of [["--environment", "prod"], [], ["--preview", "trial"]]) {
    const value = crypto.randomUUID();
    expect(await run("env", "set", "WEBHOOK_SECRET", value, ...flags)).toBe(0);
    writeFileSync(join(dist, "app.js"), JSON.stringify({ value }));
    expect(await deploy()).toBe(1);
    expect(output.at(-1)).toContain("credential");
    expect(output.join(" ")).not.toContain(value);
    expect(calls.every(url => url.endsWith("/hosting/reserve"))).toBe(true);
  }
  writeFileSync(join(dist, "app.js"), "console.log('clean')");
  expect(await deploy()).toBe(0);
  expect(calls.some(url => url.endsWith("/hosting/publish"))).toBe(true);
});

test("preview backend cache tracks external inputs, new modules and env but ignores frontend edits", () => {
  const { cwd, dist } = fixture();
  const dir = join(cwd, "andromedus");
  mkdirSync(dir);
  const helper = join(cwd, "common.ts"), env = join(cwd, "env.json");
  const key = () => previewFingerprint(cwd, dir, env, new Set([helper]));
  const first = key();
  writeFileSync(join(dist, "index.html"), "New");
  expect(key()).toBe(first);
  const states = [first];
  for (const file of [helper, join(dir, "new.ts"), env, helper]) {
    writeFileSync(file, String(states.length));
    states.push(key());
  }
  expect(new Set(states).size).toBe(states.length);
});

test("preview distinguishes atomic saves from changes to module resolution", () => {
  const {cwd} = fixture();
  const file = join(cwd, "frontend.ts");
  writeFileSync(file, "before");
  const changed = previewTreeChanged(cwd);
  writeFileSync(file, "after");
  expect(changed("frontend.ts")).toBe(false);
  const helper = join(cwd, "shared.ts");
  writeFileSync(helper, "new");
  expect(changed("shared.ts")).toBe(true);
  rmSync(helper);
  expect(changed("shared.ts")).toBe(true);
});

test("paired app deployment uses a single activation and preserves the remote environment", async () => {
  const { cwd, env, run } = fixture();
  expect(await run("init", "--backend", "--project", "production")).toBe(0);
  env.ANDROMEDUS_PUBLISHABLE_KEY = "production-publishable";
  const secret = crypto.randomUUID();
  expect(await run("env", "set", "LOCAL_VALUE", secret)).toBe(0);
  const calls: string[] = [];
  const output: string[] = [];
  const url = "https://app.example";
  const code = await runCli(["deploy", "--app", "--out", "dist", "--no-env", "--json"], {
    cwd, env, stdout: line => output.push(line), stderr: line => output.push(line),
    fetch: async (input, init) => {
      const path = String(input);
      calls.push(path);
      if (path.endsWith("/hosting/reserve")) return Response.json({ url, release: "site1", pairedReleases: true });
      if (path.endsWith("/fn/release")) return Response.json({ release: "fn1", version: "one" });
      if (path.endsWith("/hosting/prepare")) return Response.json({ uploadId: "site2", missing: [] });
      if (path.endsWith("/hosting/activate")) {
        const payload = JSON.parse(String(init?.body));
        expect(payload).toMatchObject({ expectedRelease: "site1", expectedBackendRelease: "fn1", uploadId: "site2",
          backend: { expectedDeployment: "one" } });
        expect(payload.backend.bundle.length).toBeGreaterThan(0);
        expect(payload.backend.env).toBeUndefined();
        expect(String(init?.body)).not.toContain(secret);
        const version = payload.backend.version;
        return Response.json({ url, release: "site2", backendRelease: "fn2", backendVersion: version,
          backend: { release: "fn2", version, schemaResult: { version: 2, appliedStatements: [], tables: [] } } });
      }
      if (path === url) return new Response(null, { headers: { "x-andromedus-release": "site2" } });
      throw new Error("Unexpected " + path);
    },
  });
  expect(code, output.join(" ")).toBe(0);
  expect(JSON.parse(output.at(-1)!)).toMatchObject({ release: "site2", backendRelease: "fn2" });
  expect(calls).toHaveLength(5);
  expect(output.join(" ")).not.toContain(secret);
});

test("paired rollback checks the exact previous release and never falls back to separate writes", async () => {
  const { cwd, env } = fixture();
  let previous = "unrelated";
  const writes: string[] = [];
  const run = () => runCli(["release", "rollback", "--app", "--confirm", "fn2", "--json"], {
    cwd, env, stdout: () => {}, stderr: () => {},
    fetch: async (input, init) => {
      const path = String(input);
      if (init?.method !== "GET") writes.push(path);
      if (path.endsWith("/hosting/status")) return Response.json({ pairedReleases: true,
        release: "site2", previous: "site1", backendRelease: "fn2", previousBackendRelease: "fn1",
        backendVersion: "two", previousBackendVersion: "one" });
      if (path.endsWith("/fn/release")) return Response.json({ release: "fn2", version: "two",
        previous: { release: previous, version: "one", compatible: true } });
      if (!path.endsWith("/hosting/revert")) throw new Error("Unexpected " + path);
      expect(JSON.parse(String(init?.body))).toEqual({ expectedRelease: "site2", expectedBackendRelease: "fn2" });
      return Response.json({ release: "site1", backendRelease: "fn3", backendVersion: "one",
        backend: { release: "fn3", version: "one" } });
    },
  });
  expect(await run()).toBe(1);
  expect(writes).toEqual([]);
  previous = "fn1";
  expect(await run()).toBe(0);
  expect(writes).toHaveLength(1);
});

test("game preview accepts a 20 MiB build and rejects over-limit individual files", () => {
  const { dist } = fixture();
  writeFileSync(join(dist, "level.glb"), Buffer.alloc(20 * 1024 ** 2));
  expect(collectAssets(dist, []).files.find(f => f.path === "level.glb")?.size).toBe(20 * 1024 ** 2);
  writeFileSync(join(dist, "level.glb"), Buffer.alloc(24 * 1024 ** 2 + 1));
  expect(() => collectAssets(dist, [])).toThrow("oversized");
});

test("dashboard attachment uses a login only at the official origin and keeps the claim out of URLs", async () => {
  const { attachPreview } = await import("./launch-auth");
  const { cwd, env, file, run } = fixture();
  expect(await run("preview", "--branch", "feat/x", "--out", "dist")).toBe(0);
  const record = JSON.parse(readFileSync(file, "utf8"));
  record.project.id = crypto.randomUUID();
  record.claim.token = "and_claim_" + "b".repeat(48);
  const token = "and_cli_" + "z".repeat(43);
  let calls = 0;
  const io: import("./cli").CliIo = {
    cwd, env, stdout: () => {}, stderr: () => {},
    fetch: async (url, init) => {
      calls++;
      expect(String(url)).toBe("https://andromedus.dev/api/live/cli/attach-preview");
      expect(init?.redirect).toBe("error");
      expect(new Headers(init?.headers).get("authorization")).toBe("Bearer " + token);
      expect(JSON.parse(String(init?.body))).toEqual({ projectId: record.project.id, claim: record.claim.token, branch: "feat/x" });
      return Response.json({ attached: true });
    },
  };
  const vault = { get: () => token, put() {}, remove() {} };
  await expect(attachPreview(io, { ...record, controlUrl: "https://example.org" }, "feat/x", vault)).rejects.toThrow();
  await expect(attachPreview(io, record, "feat/x", { ...vault, get: () => undefined })).rejects.toThrow();
  expect(calls).toBe(0);
  expect(await attachPreview(io, record, "feat/x", vault)).toBe("https://andromedus.dev/console/previews");
  expect(calls).toBe(1);
});

test("public links reuse the branch, replace confirmed kills and never replace an uncertain or claimed site", async () => {
  const { run, state, calls, output } = fixture();
  const publish = () => run("preview", "--public", "--branch", "feat/x", "--out", "dist");
  expect(await publish()).toBe(0);
  expect(JSON.parse(output.at(-1)!)).toMatchObject({ public: true, fresh: true });
  expect(await publish()).toBe(0);
  expect(JSON.parse(output.at(-1)!).fresh).toBe(false);
  for (const status of ["unknown", "claimed", "suspended"]) {
    state.ended = status;
    expect(await publish()).toBe(1);
  }
  expect(calls.filter(c => c.includes("/sandbox|"))).toHaveLength(1);
  state.ended = "killed";
  expect(await publish()).toBe(0);
  expect(JSON.parse(output.at(-1)!).fresh).toBe(true);
  expect(calls.filter(c => c.includes("/sandbox|"))).toHaveLength(2);
  expect(await run("preview", "--public", "--private")).toBe(1);
  expect(calls.some(c => c.includes("/api/live/cli/start"))).toBe(false);
});

test("account proofs stay at the official sandbox endpoint and quotas never trigger anonymous retries", async () => {
  const { provisionCloudSandbox } = await import("./sandbox");
  const pass = "ap1:preview:pass:test";
  let calls = 0;
  const fake = async (_: unknown, init?: RequestInit) => {
    calls++;
    expect(new Headers(init?.headers).get("authorization")).toBe("Bearer " + pass);
    expect(init?.redirect).toBe("error");
    return Response.json({ error: "limit" }, { status: 429 });
  };
  const request = (site: string) => provisionCloudSandbox(site, "test", fake, "guest", undefined, pass);
  await expect(request("https://example.org")).rejects.toThrow("official");
  expect(calls).toBe(0);
  await expect(request("https://andromedus.dev")).rejects.toThrow("limit");
  expect(calls).toBe(1);
});

test.skipIf(process.platform === "win32")("Code preview detection skips package shims, honors opt-out and accepts a global install", async () => {
  const { durangoPreviewPass } = await import("./preview-pass");
  const { cwd } = fixture();
  const shim = join(cwd, "node_modules/.bin");
  const bin = join(cwd, "bin");
  mkdirSync(shim, { recursive: true });
  mkdirSync(bin);
  const real = join(cwd, "node_modules/durango-code");
  writeFileSync(real, '#!/bin/sh\n[ "$1" = whoami ] && [ "$2" = --andromedus-preview-pass ] && echo ap1:test:only:proof\n');
  chmodSync(real, 0o755);
  symlinkSync(real, join(bin, "durango-code"));
  writeFileSync(join(shim, "durango-code"), "#!/bin/sh\necho ap1:local:package:shim\n", { mode: 0o755 });
  const old = process.env.PATH;
  const optOut = process.env.ANDROMEDUS_NO_DURANGO;
  const tokens = [process.env.DURANGO_CODE_TOKEN, process.env.ORION_TOKEN];
  try {
    delete process.env.DURANGO_CODE_TOKEN;
    delete process.env.ORION_TOKEN;
    process.env.PATH = [shim, bin].join(":");
    process.env.ANDROMEDUS_NO_DURANGO = "1";
    expect(durangoPreviewPass()).toBeUndefined();
    delete process.env.ANDROMEDUS_NO_DURANGO;
    expect(durangoPreviewPass()).toBe("ap1:test:only:proof");
  } finally {
    process.env.PATH = old;
    if (tokens[0]) process.env.DURANGO_CODE_TOKEN = tokens[0];
    if (tokens[1]) process.env.ORION_TOKEN = tokens[1];
    if (optOut === undefined) delete process.env.ANDROMEDUS_NO_DURANGO;
    else process.env.ANDROMEDUS_NO_DURANGO = optOut;
  }
});

test("a stale login can use a Code pass on the same public request", async () => {
  const { provisionCloudSandbox } = await import("./sandbox");
  const seen: (string | null)[] = [];
  await provisionCloudSandbox("https://andromedus.dev", "test", async (_, init) => {
    seen.push(new Headers(init?.headers).get("authorization"));
    return seen.length === 1 ? Response.json({}, { status: 401 })
      : Response.json({ project: {}, credentials: {}, claim: {} });
  }, "guest", undefined, "old", () => "ap1:test:only:proof");
  expect(seen).toEqual(["Bearer old", "Bearer ap1:test:only:proof"]);
});

test("Windows Code uses the bundled Node entry without executing a batch file", async () => {
  const { durangoPreviewPass } = await import("./preview-pass");
  const dir = mkdtempSync(join(tmpdir(), "Code with spaces & punctuation "));
  const saved = { ...process.env };
  try {
    process.env.PATH = dir;
    delete process.env.ANDROMEDUS_NO_DURANGO;
    delete process.env.DURANGO_CODE_TOKEN;
    delete process.env.ORION_TOKEN;
    writeFileSync(join(dir, "durango-code.cmd"), "exit /b 1");
    writeFileSync(join(dir, "durango-code.mjs"),
      'if (process.argv.slice(2).join(" ") === "whoami --andromedus-preview-pass") console.log("ap1:windows:wrapper:test")');
    expect(durangoPreviewPass(true)).toBe("ap1:windows:wrapper:test");
  } finally {
    for (const key of ["PATH", "ANDROMEDUS_NO_DURANGO", "DURANGO_CODE_TOKEN", "ORION_TOKEN"]) {
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
    }
    rmSync(dir, { recursive: true, force: true });
  }
});
