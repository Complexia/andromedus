import { afterEach, expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCli, type CliIo } from "./cli.js";
import { runLaunch, type Actions } from "./launch.js";
import { CONTROL, EDGE } from "./launch-auth.js";
import { collectAssets } from "./hosting.js";

const token = "and_cli_" + "t".repeat(43),
  secretKey = "and_dp_" + "a".repeat(64),
  publishableKey = "and_pub_" + "b".repeat(32);
const dirs: string[] = [];
afterEach(() => {
  for (const cwd of dirs.splice(0)) rmSync(cwd, { force: true, recursive: true });
});

function fixture() {
  const cwd = mkdtempSync(join(process.cwd(), ".launch-test-"));
  dirs.push(cwd);
  const file = join(cwd, "andromedus.json");
  writeFileSync(
    file,
    JSON.stringify({
      access: "private",
      auth: { providers: ["email"], guests: false },
      hosting: { enabled: true },
    }),
  );
  writeFileSync(
    join(cwd, ".env"),
    "ANDROMEDUS_DEPLOY_TOKEN=" + token + "\nANDROMEDUS_URL=https://bad.example\n",
  );
  const saved = new Map<string, string>();
  const vault = {
    get: (key: string) => saved.get(key),
    put: (key: string, v: string) => {
      saved.set(key, v);
    },
    remove: (key: string) => {
      saved.delete(key);
    },
  };
  const id = randomUUID(),
    projectId = randomUUID(),
    release = randomUUID(),
    backendRelease = randomUUID();
  const origin = "https://project.durango.run";
  const expiresAt = new Date(Date.now() + 600000).toISOString();
  const session = {
    status: "approved",
    url: EDGE,
    project: "alpha",
    projectId,
    ownerId: "owner",
    hostedOrigin: origin,
    mode: "production",
    publishableKey,
    secretKey,
    access: "private",
    providers: ["email"],
    costs: { plan: "free", monthlyCents: 0, monthlyEvents: 10000 },
    handoffUrl: CONTROL + "/launch/" + id + "/manage",
    expiresAt,
    previewExpiresAt: null as string | null,
  };
  const calls: string[] = [],
    out: string[] = [],
    err: string[] = [];
  let challenge = "",
    verifier = "";
  const options = {
    pending: false,
    codeLaunch: false,
    codeResult: "approved",
    denied: true,
    providers: true,
    pair: true,
    login: false,
    failComplete: false,
  };
  const request: Record<string, unknown> = {};
  const io: CliIo = {
    cwd,
    env: {},
    stdout: (v) => out.push(v),
    stderr: (v) => err.push(v),
    fetch: async (input, init) => {
      const url = String(input);
      calls.push(url);
      expect(init?.redirect).toBe("error");
      const auth = new Headers(init?.headers).get("authorization");
      if (url.startsWith(CONTROL + "/api/live/cli/")) {
        const body = JSON.parse(String(init?.body));
        if (url.endsWith("/start")) {
          challenge = body.challenge;
          Object.assign(request, body);
          return Response.json({
            id,
            codeLaunch: options.codeLaunch,
            verificationUrl: CONTROL + "/launch/" + id,
            userCode: "ABCD-1234",
            expiresAt,
          });
        }
        if (url.endsWith("/code-launch")) {
          expect(auth).toBe("Bearer al1:test:only:pass");
          expect(body).toEqual({ id, code: "ABCD-1234", ...(options.login && { expectedOwnerId: "owner" }) });
          if (options.codeResult === "limited") return Response.json({
            code: "creation_rate", limit: 20, includesDeleted: true, error: "private-server-message",
          }, { status: 429, headers: { "Retry-After": "75" } });
          if (options.codeResult === "denied") return new Response(null, { status: 403 });
          if (options.codeResult === "lost") throw Error("lost response");
          return Response.json({ status: options.codeResult });
        }
        if (url.endsWith("/poll")) {
          verifier = body.verifier;
          expect(challenge).toBe(createHash("sha256").update(verifier).digest("base64url"));
          expect(body.id).toBe(id);
          if (options.pending) return Response.json({ status: "pending" }, { status: 202 });
          return Response.json({
            ...(options.login ? { ownerId: "owner", status: "approved", expiresAt } : session),
            token,
          });
        }
        expect(auth).toBe("Bearer " + token);
        if (url.endsWith("/logout")) return Response.json({ status: "revoked" });
        if (url.endsWith("/complete"))
          return Response.json({ status: "complete", token }, { status: options.failComplete ? 502 : 200 });
        if (url.endsWith("/session"))
          return Response.json(options.login ? { ownerId: "owner", expiresAt } : session);
      }
      if (url.startsWith(EDGE + "/v1/projects/alpha/") && !url.endsWith("/fn/query")) {
        expect(auth).toBe("Bearer " + secretKey);
        if (url.endsWith("/hosting/status"))
          return Response.json({
            url: origin,
            release,
            backendRelease,
            backendVersion: options.pair ? "v1" : "v2",
          });
        if (url.endsWith("/fn/release"))
          return Response.json({
            release: backendRelease,
            version: "v1",
            handlers: [{ path: "tasks:list", kind: "query", visibility: "public" }],
          });
        if (url.endsWith("/schema"))
          return Response.json({ tables: [{ name: "tasks" }], snapshot: {}, version: 1 });
      }
      expect(auth).toBeNull();
      if (url === origin) return new Response(null, { headers: { "x-andromedus-release": release } });
      expect(new Headers(init?.headers).get("x-andromedus-publishable-key")).toEqual(publishableKey);
      if (url === origin + "/__andromedus/auth/alpha/session")
        return Response.json({ session: null, methods: { guest: false, email: options.providers } });
      if (url.endsWith("/fn/query"))
        return Response.json({ error: "unauthorized" }, { status: options.denied ? 401 : 200 });
      throw Error("unexpected " + url);
    },
  };
  const actions: Actions = {
    preflight: async (_, safe) => {
      calls.push("preflight");
      expect(safe.env).toEqual({});
      safe.stdout(JSON.stringify({ ok: true, tables: ["tasks"] }));
      return 0;
    },
    deploy: async (flags, safe) => {
      calls.push("deploy");
      expect(flags).toMatchObject({
        project: "alpha",
        "secret-key": secretKey,
        "publishable-key": publishableKey,
        "no-env": true,
        unified: true,
      });
      expect(safe.env).toEqual({});
      safe.stderr(token);
      safe.stdout(JSON.stringify({ ok: true, release, backendRelease, token, secretKey }));
      return 0;
    },
    rollback: async (flags, safe) => {
      expect(flags).toMatchObject({ confirm: backendRelease, unified: true });
      safe.stdout(JSON.stringify({ ok: true, site: { release, backendRelease } }));
      return 0;
    },
  };
  const command = async (cmd: string, flags: Record<string, string | boolean> = {}, args: string[] = []) => {
    const exit = await runLaunch(cmd, args, { json: true, ...flags }, io, actions, vault);
    const result = JSON.parse(out.at(-1)!);
    expect(exit).toBe(result.ok ? 0 : 1);
    for (const secret of [token, secretKey, publishableKey, verifier].filter(Boolean))
      expect([...out, ...err].join(" ")).not.toContain(secret);
    return result;
  };
  return {
    cwd,
    file,
    command,
    saved,
    calls,
    io,
    out,
    err,
    request,
    options,
    actions,
    session,
    backendRelease,
    expiresAt,
  };
}

test("browser approval binds the scoped token to this device, then preflight, deployment, completion and verification use the approved project", async () => {
  const f = fixture();
  const result = await f.command("launch", { device: true });
  expect(result).toMatchObject({
    ok: true,
    project: "alpha",
    completion: "confirmed",
    activated: true,
    checks: { authentication: true, paired: true, anonymousDenied: true },
  });
  expect(result.pending).toContain("real_sign_in");
  expect(f.err[0]).toContain("ABCD-1234");
  expect(f.calls[0]).toBe("preflight");
  expect(f.calls).toContain(CONTROL + "/api/live/cli/complete");
  expect([...f.saved.values()]).toEqual([token]);
  expect(JSON.parse(readFileSync(join(f.cwd, ".andromedus/launch-production.json"), "utf8"))).toEqual({
    project: "alpha",
    projectId: f.session.projectId,
  });
  expect(await f.command("costs")).toMatchObject({ ok: true, costs: { plan: "free", monthlyCents: 0 } });
  expect(await f.command("rollback", { confirm: f.backendRelease })).toMatchObject({
    ok: true,
    activated: true,
  });
  expect((await f.command("logout")).ok).toBe(true);
  expect(f.saved.size).toBe(0);
  expect(f.calls.at(-1)).toEndWith("/logout");
});

test.skipIf(process.platform === "win32")("signed-in launch exchanges a scoped pass without a prompt and can recover a lost response", async () => {
  const bin = mkdtempSync(join(tmpdir(), "launch-bin-"));
  dirs.push(bin);
  const env = process.env, previous = globalThis.fetch;
  try {
    process.env = { ...env, PATH: bin };
    delete process.env.DURANGO_CODE_TOKEN;
    delete process.env.ORION_TOKEN;
    delete process.env.ANDROMEDUS_NO_DURANGO;
    writeFileSync(join(bin, "durango-code"), [
      "#!/bin/sh",
      '[ "$1" = whoami ] && [ "$2" = --andromedus-launch-pass ] && [ "${#3}" = 80 ] && echo al1:test:only:pass',
    ].join("\n"), { mode: 0o755 });
    for (const scenario of ["launch", "authorization", "lost", "denied", "limited", "account-mismatch", "opt-out"]) {
      const f = fixture();
      f.options.codeLaunch = true;
      globalThis.fetch = f.io.fetch as typeof fetch;
      delete f.io.fetch;
      if (scenario === "account-mismatch") {
        f.options.login = true;
        await f.command("login", { device: true });
        f.err.length = 0;
      }
      if (scenario === "opt-out") f.io.env.ANDROMEDUS_NO_DURANGO = "1";
      if (["lost", "denied", "limited", "account-mismatch"].includes(scenario)) f.options.codeResult = scenario;
      const result = await f.command("launch", { device: true, ...(scenario !== "launch" && { "approval-only": true }) });
      expect(f.calls.includes(CONTROL + "/api/live/cli/code-launch")).toBe(scenario !== "opt-out");
      expect(f.calls.includes("deploy")).toBe(scenario === "launch");
      expect([...f.out, ...f.err].join(" ")).not.toContain("al1:");
      if (scenario === "account-mismatch" || scenario === "opt-out") {
        expect(result).toMatchObject({ status: "pending", userCode: "ABCD-1234" });
        continue;
      }
      expect(f.err.join(" ")).not.toContain("ABCD-1234");
      if (scenario === "denied" || scenario === "limited") {
        if (scenario === "limited") {
          expect(result).toMatchObject({ ok: false, code: "RATE_LIMITED", retryAfterSeconds: 75 });
          expect(result.message).toContain("20 project creations or claims, including deleted projects");
          expect(result.message).toContain("Retry in 75 seconds");
          expect(JSON.stringify(result)).not.toContain("private-server-message");
        } else expect(result.code).toBe("LAUNCH_DENIED");
        expect(f.saved.size).toBe(0);
        expect(existsSync(join(f.cwd, ".andromedus/launch-pending.json"))).toBe(false);
        continue;
      }
      if (scenario === "lost") {
        expect(result.code).toBe("LAUNCH_UNCONFIRMED");
        expect((await f.command("launch", { status: true })).status).toBe("approved");
      } else {
        expect(result).toMatchObject({ ok: true, project: "alpha" });
        if (scenario === "authorization") expect(result.status).toBe("approved");
      }
      expect([...f.saved.values()]).toEqual([token]);
      expect(existsSync(join(f.cwd, ".andromedus/launch-pending.json"))).toBe(false);
    }
  } finally {
    process.env = env;
    globalThis.fetch = previous;
  }
});

test("resumable approval keeps verifier in the vault and remains separate from deploy", async () => {
  const f = fixture();
  expect(await f.command("launch", { device: true, "approval-only": true, auth: "google" })).toMatchObject({
    userCode: "ABCD-1234",
    status: "pending",
  });
  expect(f.request.providers).toEqual(["email", "google"]);
  const text = readFileSync(join(f.cwd, ".andromedus/launch-pending.json"), "utf8");
  expect(text).not.toContain([...f.saved.values()][0]!);
  f.options.pending = true;
  expect((await f.command("launch", { status: true })).status).toBe("pending");
  f.options.pending = false;
  expect((await f.command("launch", { status: true })).status).toBe("approved");
  expect(f.calls).not.toContain("deploy");
  expect((await f.command("deploy")).ok).toBe(true);
});

test("managed preview validates TTL, remains isolated, and rejects alternate targets", async () => {
  const f = fixture();
  expect((await f.command("preview", { private: true, "ttl-hours": "0" })).code).toBe("INVALID_TTL");
  expect((await f.command("preview", { private: true, project: "alternate" })).code).toBe("INVALID_ARGUMENT");
  expect(f.calls).toHaveLength(0);
  f.session.mode = "preview";
  f.session.previewExpiresAt = f.expiresAt;
  expect(await f.command("preview", { private: true, device: true, "ttl-hours": "8" })).toMatchObject({
    ok: true,
    mode: "preview",
  });
  expect(f.request).toMatchObject({ intent: "preview", ttlHours: 8, access: "private" });
  const first = f.request;
  expect(await f.command("preview", { private: true })).toMatchObject({ ok: true, publicFrontend: true });
  expect(f.request).toBe(first);
  expect((await f.command("deploy", { production: true })).code).toBe("UNLINKED");
  expect((await f.command("verify", { private: true })).ok).toBe(true);
});

test("private deletion never selects a branch, production, or a CI token", async () => {
  const f = fixture();
  for (const args of [[], ["demo"], ["--production"], ["--local-only"], ["--branch", "demo"]]) {
    expect(await runCli(["preview", "delete", "--private", "--json", ...args], f.io)).toBe(1);
    expect(JSON.parse(f.out.at(-1)!).code).toBe(args.length ? "INVALID_ARGUMENT" : "UNLINKED");
  }
  f.io.env.ANDROMEDUS_DEPLOY_TOKEN = token;
  expect((await f.command("preview", { private: true }, ["delete"])).code).toBe("INVALID_TARGET");
  expect(f.calls).toHaveLength(0);
});

test("private deletion requires matching confirmation and only clears the preview grant", async () => {
  const f = fixture();
  expect((await f.command("launch", { device: true })).ok).toBe(true);
  const production = join(f.cwd, ".andromedus/launch-production.json");
  const before = readFileSync(production, "utf8");
  f.session.mode = "preview";
  f.session.projectId = randomUUID();
  f.session.previewExpiresAt = f.expiresAt;
  expect(await f.command("preview", { private: true, device: true })).toMatchObject({
    ok: true, previewsUrl: CONTROL + "/console/previews",
  });
  const preview = join(f.cwd, ".andromedus/launch-preview.json");
  const expected = JSON.parse(readFileSync(preview, "utf8"));
  const remove = () => f.command("preview", { private: true }, ["delete"]);
  const responses = [
    new Response(null, { status: 401 }),
    new Response(null, { status: 503 }),
    Response.json({ ...expected, deleted: true, projectId: randomUUID() }),
    Response.json({ ...expected, deleted: true }),
  ];
  f.io.fetch = async (url, init) => {
    expect(String(url)).toBe(CONTROL + "/api/live/cli/delete-private-preview");
    expect(init?.redirect).toBe("error");
    expect(new Headers(init?.headers).get("authorization")).toBe("Bearer " + token);
    expect(JSON.parse(String(init?.body))).toEqual(expected);
    return responses.shift()!;
  };
  for (const code of ["DELETE_DENIED", "CONTROL_ERROR", "DELETE_UNCONFIRMED"]) {
    expect((await remove()).code).toBe(code);
    expect(existsSync(preview)).toBe(true);
    expect(f.saved.size).toBe(2);
  }
  expect(await remove()).toEqual({ ok: true, deleted: true, ...expected });
  expect(existsSync(preview)).toBe(false);
  expect(f.saved.size).toBe(1);
  expect(readFileSync(production, "utf8")).toBe(before);
  expect((await remove()).code).toBe("UNLINKED");
});

test("CI token cannot override local binding, read private data, or be returned in an error", async () => {
  const f = fixture();
  expect((await f.command("link", { device: true }, ["alpha"])).ok).toBe(true);
  f.io.env.ANDROMEDUS_DEPLOY_TOKEN = token;
  f.session.projectId = randomUUID();
  expect((await f.command("deploy")).code).toBe("WRONG_TARGET");
  expect(f.calls).not.toContain("deploy");
  const ci = fixture();
  ci.io.env.ANDROMEDUS_DEPLOY_TOKEN = token;
  ci.options.failComplete = true;
  expect(await ci.command("deploy")).toMatchObject({ ok: false, activated: true, completion: "unconfirmed" });
  ci.actions.deploy = async () => {
    throw Error(secretKey);
  };
  expect((await ci.command("deploy")).code).toBe("RELEASE_UNCONFIRMED");
});

test("live verification fails closed on mismatched releases, missing auth and successful anonymous reads", async () => {
  const f = fixture();
  f.io.env.ANDROMEDUS_DEPLOY_TOKEN = token;
  Object.assign(f.options, { denied: false, providers: false, pair: false });
  expect(await f.command("verify", { production: true })).toMatchObject({
    ok: false,
    checks: { paired: false, authentication: false, anonymousDenied: false },
  });
});

test("login establishes developer identity only and cannot publish", async () => {
  const f = fixture();
  f.options.login = true;
  expect(await f.command("login", { device: true })).toMatchObject({ ok: true, ownerId: "owner" });
  expect((await f.command("whoami")).ownerId).toBe("owner");
  expect((await f.command("deploy")).code).toBe("UNLINKED");
  expect((await f.command("logout")).ok).toBe(true);
});

test("CLI launch plan reads old and new auth config without network or dotenv credentials", async () => {
  const f = fixture();
  for (const config of [
    { auth: "managed", deployApp: true },
    { auth: { providers: ["google"] }, hosting: { enabled: true } },
    { auth: { providers: ["durango"] }, hosting: { enabled: true } },
  ]) {
    writeFileSync(f.file, JSON.stringify({ ...config, access: "private" }));
    expect(await runCli(["launch", "--plan", "--json"], f.io)).toBe(0);
    expect(JSON.parse(f.out.at(-1)!)).toMatchObject({
      ok: true,
      linked: false,
      providers: typeof config.auth === "string" ? ["email"] : ["email", ...config.auth.providers],
    });
  }
  expect(await runCli(["launch", "--plan", "--auth", "durango", "--json"], f.io)).toBe(0);
  expect(JSON.parse(f.out.at(-1)!).providers).toEqual(["email", "durango"]);
  expect(await runCli(["deploy", "--production", "--json"], f.io)).toBe(1);
  expect(await runCli(["preview", "--private", "--branch", "x", "--json"], f.io)).toBe(1);
  expect(f.calls).toHaveLength(0);
  writeFileSync(
    f.file,
    JSON.stringify({ auth: { providers: ["email"], guests: true }, access: "private", deployApp: true }),
  );
  expect(await runCli(["launch", "--plan", "--json"], f.io)).toBe(1);
});

test("hosting scanner rejects device grants and deploy credentials", () => {
  const f = fixture();
  for (const key of [token, secretKey]) {
    writeFileSync(join(f.cwd, "index.html"), key);
    expect(() => collectAssets(f.cwd, [])).toThrow("credential");
  }
});

test("deep verification never deploys to the source and never redeems fixtures for a mismatched bundle", async () => {
  for (const sameProject of [true, false]) {
    const f = fixture();
    const original = f.io.fetch!;
    const preview = {
      ...f.session, verification: true, mode: "preview", previewExpiresAt: f.expiresAt,
      projectId: sameProject ? f.session.projectId : randomUUID(),
      project: "probe", hostedOrigin: "https://probe.durango.run",
    };
    const probe = "and_cli_" + "p".repeat(43);
    f.io.env = { ANDROMEDUS_DEPLOY_TOKEN: token };
    let revoked = false, redeemed = false;
    f.io.fetch = async (input, init) => {
      const url = String(input);
      const auth = new Headers(init?.headers).get("authorization");
      if (url.endsWith("/poll")) return Response.json({...preview,token:probe});
      if (auth === "Bearer " + probe) {
        if (url.endsWith("/logout")) revoked = true;
        if (url.endsWith("/verification")) redeemed = true;
        return Response.json(preview);
      }
      const normalized = url.replace("/projects/probe/","/projects/alpha/").replace(preview.hostedOrigin, f.session.hostedOrigin).replace("/auth/probe/", "/auth/alpha/");
      if (url.endsWith("?digest=1")) return Response.json({
        release: f.backendRelease,
        bundleDigest: (normalized === url ? "a" : "b").repeat(64),
        handlers:["list","create","toggle","remove"].map(op=>({path:"tasks:"+op,visibility:"public",kind:op==="list"?"query":"mutation"}))
      });
      const response = await original(normalized,init);
      if (url !== normalized && url.endsWith("/hosting/status")) return Response.json({...await response.json(), url:preview.hostedOrigin});
      return response;
    };
    const deploy = f.actions.deploy;
    f.actions.deploy = async (flags, io) => {
      expect(flags.project).toBe("probe");
      return deploy({...flags,project:"alpha"},io);
    };
    const result = await f.command("verify",{production:true,deep:true,device:true});
    expect(result.deep).toMatchObject({ok:false, failedAt:sameProject ? "owner_approval" : "matching_bundle"});
    expect(f.calls.includes("deploy")).toBe(!sameProject);
    expect(f.request).toMatchObject({intent:"preview", verification:true, ttlHours:1});
    expect(redeemed).toBe(false);
    expect(revoked).toBe(true);
    expect([...f.out,...f.err].join(" ")).not.toContain(probe);
  }
});
