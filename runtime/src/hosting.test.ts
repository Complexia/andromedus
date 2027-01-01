import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import { createHmac } from "node:crypto";
import { accountOperation, type MeterRequest, type UsageAccount } from "./account-usage";
import { sha256Hex } from "./auth";
import { buildRuntimeContext, getProjectConfig, invalidateProjectConfig } from "./config-store";
import { LiveHosting, revokeHosting, serveHosted } from "./hosting";
import { handleWorkerFetch } from "./router";
import { StandaloneLiveHubCore } from "./hub-core";
import type { LiveEnv } from "./types";

async function fixture() {
  const id = crypto.randomUUID();
  const slug = "test-" + id;
  const server = crypto.randomUUID();
  const project = {
    id, slug, isAnonymous: true, expiresAt: new Date(Date.now() + 120_000).toISOString(),
    status: "active", allowedOrigins: [],
    apiKeys: [
      { id: "server", role: "server", keyHash: await sha256Hex(server) },
      { id: "guest", role: "publishable", keyHash: await sha256Hex("guest") },
    ],
  };
  const map = new Map<string, Uint8Array>();
  const records = new Map<string, unknown>();
  const reviewed = new Map<string, R2PutOptions["customMetadata"]>();
  const ctx = {
    blockConcurrencyWhile: (cb: () => Promise<unknown>) => cb(),
    storage: {
      get: (key: string) => records.get(key),
      put: (key: string, value: unknown) => records.set(key, value),
      delete: (key: string) => records.delete(key),
      setAlarm: (at: number) => records.set("alarm", at),
      deleteAlarm: () => records.delete("alarm"),
    },
  } as unknown as DurableObjectState;
  const env = {
    DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([project]),
    DURANGO_LIVE_CONTROL_SECRET: crypto.randomUUID(),
    LIVE_HOSTING: { idFromName: (name: string) => name, get: () => writer },
    STORAGE_BUCKET: {
      put(key: string, value: string | Uint8Array, options?: R2PutOptions) {
        if (options?.customMetadata) reviewed.set(key, options.customMetadata);
        map.set(key, typeof value === "string" ? new TextEncoder().encode(value) : value);
      },
      get(key: string) {
        const bytes = map.get(key);
        return bytes ? { body: bytes, json: () => JSON.parse(new TextDecoder().decode(bytes)) } : null;
      },
      list({ prefix }: { prefix: string }) {
        return { objects: [...map].filter(([key]) => key.startsWith(prefix)).map(([key, data]) => ({ key, size: data.length, customMetadata: reviewed.get(key) ?? {} })) };
      },
      delete(keys: string | string[]) {
        for (const key of [keys].flat()) map.delete(key);
      },
    },
  } as unknown as LiveEnv;
  const writer = new LiveHosting(ctx, env);

  const call = (action: string, data?: unknown, key = server, preview = true) =>
    handleWorkerFetch(new Request("https://edge.invalid/v1/projects/" + slug + "/hosting/" + action, {
      method: data instanceof Uint8Array ? "PUT" : data === undefined ? "GET" : "POST",
      body: data instanceof Uint8Array ? data : JSON.stringify(data),
      headers: {
        Authorization: "Bearer " + key,
        ...(preview ? { "x-andromedus-preview": id } : {}),
      },
    }), env);
  const json = async (action: string, data?: unknown) => {
    const res = await call(action, data);
    expect(res.status).toBe(200);
    return res.json() as Promise<{ url: string; uploadId: string; release: string; previous: string; missing: string[] }>;
  };
  const { url } = await json("status");
  const open = (path = "/", init?: RequestInit) => serveHosted(new Request(url + path, init), env);
  const guest = url.replace("://amd-", "://amdp-");
  const frame = (path = "/") => serveHosted(new Request(guest + path, {
    headers: { "sec-fetch-dest": "iframe", accept: "text/html" },
  }), env);
  const stage = async (name: string) => {
    const hash = await sha256Hex(name);
    const bytes = new TextEncoder().encode(name);
    const files = [{ path: "index.html", sha256: hash, size: bytes.length }];
    const res = await json("prepare", { files });
    const upload = (data = bytes) => call("upload/" + res.uploadId + "/" + hash, data);
    const publish = () => call("publish", { uploadId: res.uploadId });
    return { ...res, upload, publish, hash };
  };
  return { env, writer, project, map, records, url, call, json, open, stage, frame, guest, reviewed };
}

describe("shareable static hosting", () => {
  test("claim fences delayed preview writes and cancels staged changes without removing the active release", async () => {
    const { env, project, stage, open, call } = await fixture();
    const active = await stage("active");
    await active.upload();
    await active.publish();
    const staged = await stage("next");
    await staged.upload();
    await revokeHosting(env, project.id, "claim");
    expect((await staged.publish()).status).toBe(409);
    expect((await call("delete", {})).status).toBe(409);
    expect((await open()).headers.get("x-andromedus-release")).toBe(active.uploadId);
  });

  test("server key, origin, path, count and release limits", async () => {
    const { call, url, open } = await fixture();
    expect(url).toMatch(/^https:\/\/amd-[a-f0-9]{32}\.durango\.run$/);
    expect((await call("prepare", {}, "guest", false)).status).toBe(401);
    const item = { path: "index.html", sha256: "a".repeat(64), size: 1 };
    for (const path of ["../index.js", "/path", "a//b", "src/.env", ".git/config", "x.js.map", "key.pem",
      "node_modules/main.js", "index.html", "__andromedus/release", "path?query"]) {
      expect((await call("prepare", { files: [item, { ...item, path }] })).status).toBe(400);
    }
    expect((await call("prepare", { files: Array(513).fill(item) })).status).toBe(400);
    expect((await call("prepare", { files: [{ ...item, size: 24 * 1024 ** 2 + 1 }] })).status).toBe(413);
    expect((await call("prepare", { files: ["index.html", "a", "b", "c", "d", "e"].map(path => ({ ...item, path, size: 24 * 1024 ** 2 })) })).status).toBe(413);
    expect((await open()).status).toBe(404);
  });

  test("accepts a game at the 128 MiB boundary and screens large assets", async () => {
    const { call, stage } = await fixture();
    const files = ["index.html", "a.wasm", "b.glb", "c.gltf", "d.pck", "e.bin", "f.data", "g.ktx2"]
      .map((path, i) => ({ path, size: 16 * 1024 ** 2, sha256: String(i).repeat(64) }));
    expect((await call("prepare", { files })).status).toBe(200);
    const large = await stage("x".repeat(256 * 1024 - 8) + "mtl_cli_" + crypto.randomUUID().replaceAll("-", "").repeat(2) + "x".repeat(11 * 1024 ** 2));
    expect((await large.upload()).status).toBe(403);
  });

  test("only the shell controls the warning and the release-specific signed report", async () => {
    const { stage, open, frame, url, guest, env, project } = await fixture();
    const active = await stage("<main>User code</main>");
    await active.upload();
    await active.publish();
    const shell = await open("/page?context=private", { headers: { accept: "text/html" } });
    const body = await shell.text();
    expect(body).toContain("Unverified preview");
    expect(body).toContain("Report abuse");
    expect(body).toContain(guest);
    expect(body).not.toContain("User code");
    expect(body).not.toContain("context=private");
    expect(shell.headers.get("content-security-policy")).toContain("frame-src " + guest);
    expect(shell.headers.get("content-security-policy")).toContain("frame-ancestors 'none'");
    const report = await open("/__andromedus/report");
    expect(report.status).toBe(303);
    const sig = createHmac("sha256", env.DURANGO_LIVE_CONTROL_SECRET!)
      .update("andromedus-report:v1:" + project.slug + ":" + active.uploadId).digest("hex");
    expect(report.headers.get("location")).toBe("https://andromedus.dev/api/live/report?project=" +
      project.slug + "&release=" + active.uploadId + "&sig=" + sig);
    expect(body).toContain("&amp;sig=" + sig);

    const child = await frame();
    const csp = child.headers.get("content-security-policy")!;
    expect(csp).toContain("frame-ancestors " + url);
    const sandbox = "allow-scripts allow-same-origin allow-forms allow-pointer-lock";
    expect(body).toContain(`sandbox="${sandbox}"`);
    expect(csp).toContain(`sandbox ${sandbox};`);
    for (const response of [shell, child]) {
      expect(response.headers.get("permissions-policy")).toContain("fullscreen=()");
    }
    expect(csp).toContain("form-action 'none'");
    expect(csp).toContain("worker-src 'none'");
    const api = "api.andromedus.dev/v1/projects/" + project.slug + "/";
    expect(csp).toContain("connect-src 'self' https://" + api + " wss://" + api + ";");
    expect(csp).not.toMatch(/allow-(?:popups|downloads|top-navigation)/);
    expect(child.headers.get("permissions-policy")).toContain("payment=()");
    expect(await child.text()).toContain("User code");
    for (const dest of ["document", "object", "embed", ""]) {
      const response = await serveHosted(new Request(guest, { headers: { "sec-fetch-dest": dest } }), env);
      expect(response.status).toBe(403);
    }
    delete env.DURANGO_LIVE_CONTROL_SECRET;
    expect((await open()).status).toBe(503);
    expect((await frame()).status).toBe(503);
    expect((await open("/__andromedus/report")).status).toBe(503);
  });

  test("anonymous uploads screen static files and legacy blobs before publication", async () => {
    const { stage, call, frame, reviewed } = await fixture();
    const active = await stage("<form><input name='title'></form>");
    await active.upload();
    await active.publish();
    const asset = { path: "index.html", sha256: active.hash, size: 1 };
    expect((await call("prepare", { files: [asset, { ...asset, path: "installer.exe" }] })).status).toBe(403);
    reviewed.clear();
    const legacy = await stage("<form><input name='title'></form>");
    expect(legacy.missing).toEqual([active.hash]);
    expect((await legacy.publish()).status).toBe(409);
    for (const contents of [
      '<INPUT TYPE = "password">', "render({type:'password'})", '<input autocomplete="cc-number">',
      '<meta http-equiv=refresh content="0">', '<form action="//example.invalid/">',
      ["-----BEGIN", "PRIVATE", "KEY-----"].join(" "), "and_sec_" + "a".repeat(32), "and_jwt_local_" + "f".repeat(48),
      "and_claim_" + "d".repeat(48), "dgo_" + "x-_A".repeat(11),
    ]) {
      const pending = await stage(contents);
      expect((await pending.upload()).status).toBe(403);
      expect((await pending.publish()).status).toBe(409);
    }
    expect(await (await frame()).text()).toContain("title");
  });

  test("friendly labels require exact ownership and share the immutable hash site", async () => {
    const { env, project, stage, json, open, frame, guest, url } = await fixture();
    const label = "mossbell";
    const friendly = "https://" + label + ".durango.run";
    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...project, hostedLabel: label }]);
    invalidateProjectConfig(project.slug);
    expect((await json("reserve", {})).url).toBe(friendly);
    const req = (href: string, id = project.id) => serveHosted(new Request(href,
      { headers: { "x-durango-hosted-project": id } }), env);
    expect((await req(friendly)).status).toBe(202);
    expect((await req(friendly, crypto.randomUUID())).status).toBe(404);
    expect((await req("https://other.durango.run")).status).toBe(404);
    expect((await serveHosted(new Request(friendly), env)).status).toBe(404);
    const item = await stage("guest");
    await item.upload();
    await item.publish();
    const page = await req(friendly);
    expect(page.headers.get("x-andromedus-release")).toBe((await open()).headers.get("x-andromedus-release"));
    const html = await page.text();
    expect(html).toContain("Unverified preview");
    expect(html).toContain(guest);
    expect((await frame()).headers.get("content-security-policy")).toContain("frame-ancestors " + url + " " + friendly);
    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...project, hostedLabel: label, isAnonymous: false, expiresAt: null }]);
    invalidateProjectConfig(project.slug);
    const claimed = await (await req(friendly)).text();
    expect(claimed).toContain("<title>mossbell</title>");
    expect(claimed).not.toContain("<header>");
    expect(claimed).not.toContain("Unverified preview");
    expect(claimed).toContain(guest);
    expect((await req(friendly + "/__andromedus/report")).status).toBe(303);
  });

  test("a claim removes the notice while preserving isolation, including after rollback", async () => {
    const { env, project, stage, open, frame, call } = await fixture();
    const preview = await stage("guest");
    await preview.upload();
    await preview.publish();
    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...project, isAnonymous: false, expiresAt: null }]);
    invalidateProjectConfig(project.slug);
    const shell = await (await open()).text();
    expect(shell).not.toContain("Unverified preview");
    expect(shell).toContain("<iframe");
    const leaked = new TextEncoder().encode("dgo_" + "a".repeat(43));
    const digest = await sha256Hex(new TextDecoder().decode(leaked));
    const pending = await call("prepare", { files: [{ path: "index.html", sha256: digest, size: leaked.length }] }, undefined, false);
    const { uploadId: unsafe } = await pending.json() as { uploadId: string };
    expect((await call("upload/" + unsafe + "/" + digest, leaked, undefined, false)).status).toBe(403);
    const hash = await sha256Hex("owner");
    const files = [{ path: "index.html", sha256: hash, size: 5 }];
    const prepare = await call("prepare", { files }, undefined, false);
    const { uploadId } = await prepare.json() as { uploadId: string };
    const upload = await call("upload/" + uploadId + "/" + hash, new TextEncoder().encode("owner"), undefined, false);
    expect(upload.status).toBe(200);
    expect((await call("publish", { uploadId }, undefined, false)).status).toBe(200);
    const direct = await open();
    expect(await direct.text()).toBe("owner");
    expect(direct.headers.get("link")).toContain("/__andromedus/report");
    expect((await open("/__andromedus/report")).status).toBe(303);
    expect((await frame()).status).toBe(404);
    expect((await call("rollback", {}, undefined, false)).status).toBe(200);
    expect(await (await open()).text()).not.toContain("Unverified preview");
    expect(await (await frame()).text()).toBe("guest");
  });

  test("stale and partial uploads never replace a working site", async () => {
    const { call, json, open, frame, stage, map } = await fixture();
    await json("reserve", {});
    expect((await open()).status).toBe(202);
    const first = await stage("first");
    expect((await first.upload(new Uint8Array([0]))).status).toBe(400);
    expect((await first.publish()).status).toBe(409);
    expect((await first.upload()).status).toBe(200);
    expect((await first.publish()).status).toBe(200);
    expect((await first.publish()).status).toBe(200);
    expect((await call("prepare", { expectedRelease: null })).status).toBe(409);
    const duplicate = await stage("first");
    expect(duplicate.missing).toEqual([]);
    const second = await stage("second");
    expect((await duplicate.upload()).status).toBe(409);
    expect((await duplicate.publish()).status).toBe(409);
    expect((await second.publish()).status).toBe(409);
    expect(await (await frame()).text()).toBe("first");
    await second.upload();
    await second.publish();
    expect(await (await frame()).text()).toBe("second");
    expect(await (await open("/__andromedus/release")).text()).toBe(second.uploadId);
    const back = await json("rollback", { expectedRelease: second.uploadId });
    expect(back.release).toBe(first.uploadId);
    expect(await (await frame()).text()).toBe("first");
    const last = await stage("last");
    await last.upload();
    await last.publish();
    expect(map.size).toBe(3); // one pointer plus active & rollback
    await json("delete", {});
    expect(map.size).toBe(0);
    expect((await open()).status).toBe(404);
  });

  test("SPA fallback only for navigations, no persistent service workers", async () => {
    const { stage, open, frame } = await fixture();
    const first = await stage("home");
    await first.upload();
    await first.publish();
    for (const path of ["/workspace/a", "/workspace/b/"]) {
      const page = await frame(path);
      expect(await page.text()).toBe("home");
      expect(page.headers.get("cache-control")).toBe("no-store");
      expect(page.headers.get("cross-origin-opener-policy")).toBe("same-origin-allow-popups");
    }
    expect((await open("/missing.js", { headers: { accept: "text/html" } })).status).toBe(404);
    expect((await open("/workspace/a")).status).toBe(404);
    expect((await open("/", { headers: { "service-worker": "script" } })).status).toBe(403);
    expect((await open("/", { method: "HEAD" })).body).toBeNull();
  });

  test("a claim fences preview writes even with a cached config, purge revokes all in-flight uploads", async () => {
    const { env, project, stage, open, frame, map, call } = await fixture();
    const active = await stage("home");
    await active.upload();
    await active.publish();
    const pending = await stage("new");
    await pending.upload();
    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...project, isAnonymous: false, expiresAt: null }]);
    expect((await pending.publish()).status).toBe(409);
    expect((await call("delete", {})).status).toBe(409);
    expect(await (await frame()).text()).toBe("home");
    await revokeHosting(env, project.id, "suspend");
    expect((await open()).status).toBe(404);
    expect((await frame()).status).toBe(404);
    expect((await call("reserve", {}, undefined, false)).status).toBe(404);
    await revokeHosting(env, project.id, "purge");
    expect(map.size).toBe(0);
    expect((await call("prepare", {}, undefined, false)).status).toBe(404);
  });

  test("anonymous upload limits persist across retries and never prevent revocation", async () => {
    const { records, call, stage, open, frame } = await fixture();
    const active = await stage("home");
    await active.upload();
    await active.publish();
    records.set("usage", { start: Date.now(), bytes: 256 * 1024 ** 2, operations: 4 });
    expect((await call("reserve", {})).status).toBe(429);
    records.set("usage", { start: Date.now(), bytes: 1, operations: 12000 });
    expect((await call("prepare", {})).status).toBe(429);
    expect(await (await frame()).text()).toBe("home");
    expect((await call("delete", {})).status).toBe(200);
    expect((await open()).status).toBe(404);
  });

  test("expiry denies access during the claim grace period and retries uncertain ownership", async () => {
    const { env, project, writer, stage, open, frame, map, records } = await fixture();
    const active = await stage("claimed");
    await active.upload();
    await active.publish();
    const expiredAt = Date.now() - 1000;
    project.expiresAt = new Date(expiredAt).toISOString();
    const key = [...map.keys()].find(key => key.endsWith("state.json"))!;
    const read = () => JSON.parse(new TextDecoder().decode(map.get(key)!));
    const state = read();
    state.owner.expiresAt = project.expiresAt;
    map.set(key, new TextEncoder().encode(JSON.stringify(state)));
    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([project]);
    await writer.alarm();
    expect(records.get("alarm")).toBe(expiredAt + 60_000);
    expect((await open()).status).toBe(410);

    project.expiresAt = new Date(0).toISOString();
    for (const config of [
      "[]", "{", JSON.stringify([{ ...project, id: crypto.randomUUID() }]),
      JSON.stringify([{ ...project, expiresAt: null }]),
    ]) {
      env.DURANGO_LIVE_STATIC_PROJECTS_JSON = config;
      records.delete("alarm");
      await writer.alarm();
      expect(records.get("alarm") as number).toBeGreaterThan(Date.now());
      expect(read().active.id).toBe(active.uploadId);
    }

    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...project, isAnonymous: false, expiresAt: null }]);
    await writer.alarm();
    expect(read().owner.isAnonymous).toBe(false);
    expect(await (await frame()).text()).toBe("claimed");
  });

  test("expired unclaimed projects lose access and alarms collect pending uploads", async () => {
    const { env, project, writer, stage, open, frame, map, records } = await fixture();
    const active = await stage("home");
    await active.upload();
    await active.publish();
    expect(await (await frame("/index.html")).text()).toBe("home");
    const next = await stage("upload");
    await next.upload();
    expect(records.get("alarm")).toBe(Date.parse(project.expiresAt));
    project.expiresAt = new Date(0).toISOString();
    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([project]);
    invalidateProjectConfig(project.slug);
    expect((await open()).status).toBe(410);
    expect((await open("/index.html")).status).toBe(410);
    expect((await open("/__andromedus/release")).status).toBe(410);
    const entry = [...map.entries()].find(([key]) => key.endsWith("state.json"))!;
    const state = JSON.parse(new TextDecoder().decode(entry[1]));
    state.owner.expiresAt = project.expiresAt;
    map.set(entry[0], new TextEncoder().encode(JSON.stringify(state)));
    await writer.alarm();
    expect(map.size).toBe(0);
  });
});

describe("durable hosting budgets", () => {
  test("shell, frame, release and HEAD share one daily budget while reports and deletion remain available", async () => {
    const { writer, records, stage, open, frame, call } = await fixture();
    const active = await stage("home");
    await active.upload();
    await active.publish();
    const day = Math.floor(Date.now() / 86_400_000);
    records.set("readUsage", { day, count: 24_998, bytes: 0 });
    writer.resetReadUsageCache();
    expect((await open("/", { method: "HEAD" })).status).toBe(200);
    expect(records.get("readUsage")).toEqual({ day, count: 24_999, bytes: 0 });
    expect(await (await frame()).text()).toBe("home");
    expect(records.get("readUsage")).toEqual({ day, count: 25_000, bytes: 4 });
    for (const response of [await open(), await open("/__andromedus/release"), await frame()]) {
      expect(response.status).toBe(429);
      expect(Number(response.headers.get("retry-after"))).toBeGreaterThan(0);
    }
    expect((await open("/__andromedus/report")).status).toBe(303);
    records.set("readUsage", { day, count: 1, bytes: 512 * 1024 ** 2 - 3 });
    writer.resetReadUsageCache();
    expect((await frame()).status).toBe(429);
    records.set("readUsage", { day: day - 1, count: 25_000, bytes: 512 * 1024 ** 2 });
    writer.resetReadUsageCache();
    expect((await frame()).status).toBe(200);
    expect(records.get("readUsage")).toEqual({ day, count: 1, bytes: 4 });
    records.set("readUsage", { day, count: -1, bytes: 0 });
    writer.resetReadUsageCache();
    expect((await frame()).status).toBe(503);
    expect((await call("delete", {})).status).toBe(200);
  });

  test("claiming a free account raises the ceilings but retains counters and limits", async () => {
    const { env, writer, project, records, stage, open, frame, call } = await fixture();
    const active = await stage("home");
    await active.upload();
    await active.publish();
    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...project, tier: "free", isAnonymous: false, expiresAt: null }]);
    invalidateProjectConfig(project.slug);
    const day = Math.floor(Date.now() / 86_400_000);
    records.set("readUsage", { day, count: 99_999, bytes: 0 });
    writer.resetReadUsageCache();
    expect((await open()).status).toBe(200);
    expect((await frame()).status).toBe(429);
    records.set("readUsage", { day, count: 1, bytes: 2_048 * 1024 ** 2 });
    writer.resetReadUsageCache();
    expect((await open()).status).toBe(429);
    records.set("usage", { start: Date.now(), operations: 48_000, bytes: 0 });
    expect((await call("reserve", {}, undefined, false)).status).toBe(429);
  });

  test("incident switches deny new work without preventing takedowns", async () => {
    const { env, project, call, stage, open, frame } = await fixture();
    const active = await stage("home");
    await active.upload();
    await active.publish();
    const fn = (kind: string) => handleWorkerFetch(new Request(
      "https://edge.invalid/v1/projects/" + project.slug + "/fn/" + kind,
      { method: "POST", body: "{}" },
    ), env);
    env.LIVE_DISABLE_HOSTED_FUNCTIONS = "1";
    for (const kind of ["deploy", "mutation", "query", "action"]) expect((await fn(kind)).status).toBe(503);
    expect((await open()).status).toBe(200);
    env.LIVE_DISABLE_HOSTED_FUNCTIONS = "false";
    env.LIVE_DISABLE_ANONYMOUS_PREVIEWS = "true";
    expect((await fn("deploy")).status).toBe(503);
    expect((await call("reserve", {})).status).toBe(503);
    expect((await open()).status).toBe(503);
    expect((await frame()).status).toBe(503);
    expect((await call("delete", {})).status).toBe(200);
  });

  test("concurrent static GETs execute in parallel outside blockConcurrencyWhile and batch usage RPCs", async () => {
    const id = crypto.randomUUID();
    const slug = "concurrent-" + id;
    const server = crypto.randomUUID();
    const account: UsageAccount = { owner: "owner-concurrent", tier: "pro", revision: 1, mode: "enforce" };
    const project = {
      id, slug, isAnonymous: false, expiresAt: null, tier: "pro",
      ownerId: account.owner, usageMode: account.mode, usageRevision: account.revision,
      status: "active", allowedOrigins: [],
      apiKeys: [{ id: "server", role: "server", keyHash: await sha256Hex(server) }],
    };

    const kvStore = new Map<string, unknown>();
    const kv: SyncKvStorage = {
      get: <T>(key: string) => structuredClone(kvStore.get(key)) as T | undefined,
      put: (key, value) => { kvStore.set(key, structuredClone(value)); },
      delete: (key) => kvStore.delete(key),
      list: <T>(opts?: SyncKvListOptions) => [...kvStore]
        .filter(([k]) => k.startsWith(opts?.prefix ?? "") && (!opts?.startAfter || k > opts.startAfter))
        .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
        .slice(0, opts?.limit).map(([k, v]) => [k, structuredClone(v)] as [string, T]),
    };

    let admitRpcs = 0;
    let reportRpcs = 0;
    let usageDelayMs = 0;

    const map = new Map<string, Uint8Array>();
    const records = new Map<string, unknown>();
    const reviewed = new Map<string, R2PutOptions["customMetadata"]>();

    // Real serializing blockConcurrencyWhile queue to prove GET/HEAD reads never enter it.
    let blockCalls = 0;
    let lock: Promise<void> = Promise.resolve();
    const ctx = {
      blockConcurrencyWhile: async <T>(cb: () => Promise<T>): Promise<T> => {
        blockCalls++;
        const prev = lock;
        let release!: () => void;
        lock = new Promise<void>((resolve) => { release = resolve; });
        await prev;
        try {
          return await cb();
        } finally {
          release();
        }
      },
      storage: {
        get: (key: string) => records.get(key),
        put: (key: string, value: unknown) => records.set(key, value),
        delete: (key: string) => records.delete(key),
        setAlarm: (at: number) => records.set("alarm", at),
        deleteAlarm: () => records.delete("alarm"),
      },
    } as unknown as DurableObjectState;

    const env = {
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([project]),
      DURANGO_LIVE_CONTROL_SECRET: crypto.randomUUID(),
      LIVE_USAGE: {
        idFromName: (name: string) => name,
        get: () => ({
          fetch: async (url: string | Request, init?: RequestInit) => {
            const payload = (typeof url === "string" ? JSON.parse(String(init?.body)) : await url.json()) as MeterRequest;
            if (payload.op.kind === "admit") admitRpcs++;
            if (payload.op.kind === "report") reportRpcs++;
            if (usageDelayMs > 0) await new Promise((resolve) => setTimeout(resolve, usageDelayMs));
            const out = accountOperation(kv, payload, Date.now());
            return Response.json(out);
          },
        }),
      },
      LIVE_HOSTING: { idFromName: (name: string) => name, get: () => writer },
      STORAGE_BUCKET: {
        put(key: string, value: string | Uint8Array, options?: R2PutOptions) {
          if (options?.customMetadata) reviewed.set(key, options.customMetadata);
          map.set(key, typeof value === "string" ? new TextEncoder().encode(value) : value);
        },
        get(key: string) {
          const bytes = map.get(key);
          return bytes ? { body: bytes, json: () => JSON.parse(new TextDecoder().decode(bytes)) } : null;
        },
        list({ prefix }: { prefix: string }) {
          return {
            objects: [...map]
              .filter(([key]) => key.startsWith(prefix))
              .map(([key, data]) => ({ key, size: data.length, customMetadata: reviewed.get(key) ?? {} })),
          };
        },
        delete(keys: string | string[]) {
          for (const key of [keys].flat()) map.delete(key);
        },
      },
    } as unknown as LiveEnv;

    const writer = new LiveHosting(ctx, env);
    const call = (action: string, data?: unknown) =>
      handleWorkerFetch(new Request("https://edge.invalid/v1/projects/" + slug + "/hosting/" + action, {
        method: data instanceof Uint8Array ? "PUT" : data === undefined ? "GET" : "POST",
        body: data instanceof Uint8Array ? data : JSON.stringify(data),
        headers: { Authorization: "Bearer " + server },
      }), env);

    const bytes = new TextEncoder().encode("<h1>hello world</h1>");
    const hash = await sha256Hex("<h1>hello world</h1>");
    const prep = await (await call("prepare", { files: [{ path: "index.html", sha256: hash, size: bytes.length }] })).json() as { url: string; uploadId: string };
    expect((await call("upload/" + prep.uploadId + "/" + hash, bytes)).status).toBe(200);
    expect((await call("publish", { uploadId: prep.uploadId })).status).toBe(200);

    // Reset counters and introduce a slow 60ms usage RPC.
    blockCalls = 0;
    admitRpcs = 0;
    reportRpcs = 0;
    usageDelayMs = 60;

    const t0 = Date.now();
    const responses = await Promise.all(
      Array.from({ length: 8 }, () => serveHosted(new Request(prep.url + "/"), env)),
    );
    const elapsedMs = Date.now() - t0;

    for (const res of responses) {
      expect(res.status).toBe(200);
      expect(await res.text()).toBe("<h1>hello world</h1>");
    }
    // Concurrent reads never touch blockConcurrencyWhile and coalesce into 1 admit RPC.
    expect(blockCalls).toBe(0);
    expect(admitRpcs).toBe(1);
    expect(elapsedMs).toBeLessThan(280);

    // A second concurrent burst reuses the open batch window with 0 extra admit RPCs.
    const burst2 = await Promise.all(
      Array.from({ length: 8 }, () => serveHosted(new Request(prep.url + "/"), env)),
    );
    for (const res of burst2) expect(res.status).toBe(200);
    expect(blockCalls).toBe(0);
    expect(admitRpcs).toBe(1);

    // Flushing settles all 16 reads in one report RPC with exact counters.
    usageDelayMs = 0;
    await writer.flushReadUsage();
    expect(reportRpcs).toBe(1);
    const statement = accountOperation(kv, { account, op: { kind: "summary" }, source: "control" }, Date.now());
    // 3 write-path admits (prepare, upload, publish) + 16 read-path requests = 19 requests, 19 hubRequests, 3 + 32 = 35 fileReads.
    const units = (statement as { units: Record<string, number> }).units;
    expect(units.requests).toBe(19);
    expect(units.hubRequests).toBe(19);
    expect(units.fileReads).toBe(35);
    expect((records.get("readUsage") as { count: number }).count).toBe(16);
  });

  test("payg tier receives paid daily read and upload ceilings distinct from free", async () => {
    const { env, writer, project, records, stage, open, frame, call } = await fixture();
    const active = await stage("home");
    await active.upload();
    await active.publish();
    env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...project, tier: "payg", isAnonymous: false, expiresAt: null }]);
    invalidateProjectConfig(project.slug);
    const day = Math.floor(Date.now() / 86_400_000);
    // Free caps at 100_000 requests and 2_048 MiB; PAYG allows 500_000 requests and 25_600 MiB.
    records.set("readUsage", { day, count: 100_000, bytes: 2_048 * 1024 ** 2 });
    writer.resetReadUsageCache();
    expect((await open()).status).toBe(200);
    records.set("readUsage", { day, count: 499_999, bytes: 0 });
    writer.resetReadUsageCache();
    expect((await open()).status).toBe(200);
    expect((await frame()).status).toBe(429);
    // Free upload ops cap at 48_000 (factor 4); PAYG allows 192_000 (factor 16).
    records.set("usage", { start: Date.now(), operations: 48_000, bytes: 0 });
    expect((await call("reserve", {}, undefined, false)).status).toBe(200);
    records.set("usage", { start: Date.now(), operations: 192_000, bytes: 0 });
    expect((await call("reserve", {}, undefined, false)).status).toBe(429);
  });

  test("abandoned hosting uploads delete staged R2 blobs and clear ghost storage billing on expiry", async () => {
    const id = crypto.randomUUID();
    const slug = "abandoned-" + id;
    const server = crypto.randomUUID();
    const account: UsageAccount = { owner: "owner-abandoned", tier: "pro", revision: 1, mode: "enforce" };
    const project = {
      id, slug, isAnonymous: false, expiresAt: null, tier: "pro",
      ownerId: account.owner, usageMode: account.mode, usageRevision: account.revision,
      status: "active", allowedOrigins: [],
      apiKeys: [{ id: "server", role: "server", keyHash: await sha256Hex(server) }],
    };

    const kvStore = new Map<string, unknown>();
    const kv: SyncKvStorage = {
      get: <T>(key: string) => structuredClone(kvStore.get(key)) as T | undefined,
      put: (key, value) => { kvStore.set(key, structuredClone(value)); },
      delete: (key) => kvStore.delete(key),
      list: <T>(opts?: SyncKvListOptions) => [...kvStore]
        .filter(([k]) => k.startsWith(opts?.prefix ?? "") && (!opts?.startAfter || k > opts.startAfter))
        .sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
        .slice(0, opts?.limit).map(([k, v]) => [k, structuredClone(v)] as [string, T]),
    };

    let failUsageOnce = false;
    const map = new Map<string, Uint8Array>();
    const records = new Map<string, unknown>();
    const reviewed = new Map<string, R2PutOptions["customMetadata"]>();
    const ctx = {
      blockConcurrencyWhile: (cb: () => Promise<unknown>) => cb(),
      storage: {
        get: (key: string) => records.get(key),
        put: (key: string, value: unknown) => records.set(key, value),
        delete: (key: string) => records.delete(key),
        setAlarm: (at: number) => records.set("alarm", at),
        deleteAlarm: () => records.delete("alarm"),
      },
    } as unknown as DurableObjectState;

    const env = {
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([project]),
      DURANGO_LIVE_CONTROL_SECRET: crypto.randomUUID(),
      LIVE_USAGE: {
        idFromName: (name: string) => name,
        get: () => ({
          fetch: async (url: string | Request, init?: RequestInit) => {
            if (failUsageOnce) {
              failUsageOnce = false;
              return Response.json({ message: "transient" }, { status: 503 });
            }
            const payload = (typeof url === "string" ? JSON.parse(String(init?.body)) : await url.json()) as MeterRequest;
            return Response.json(accountOperation(kv, payload, Date.now()));
          },
        }),
      },
      LIVE_HOSTING: { idFromName: (name: string) => name, get: () => writer },
      STORAGE_BUCKET: {
        put(key: string, value: string | Uint8Array, options?: R2PutOptions) {
          if (options?.customMetadata) reviewed.set(key, options.customMetadata);
          map.set(key, typeof value === "string" ? new TextEncoder().encode(value) : value);
        },
        get(key: string) {
          const bytes = map.get(key);
          return bytes ? { body: bytes, json: () => JSON.parse(new TextDecoder().decode(bytes)) } : null;
        },
        list({ prefix }: { prefix: string }) {
          return {
            objects: [...map]
              .filter(([key]) => key.startsWith(prefix))
              .map(([key, data]) => ({ key, size: data.length, customMetadata: reviewed.get(key) ?? {} })),
          };
        },
        delete(keys: string | string[]) {
          for (const key of [keys].flat()) map.delete(key);
        },
      },
    } as unknown as LiveEnv;

    const writer = new LiveHosting(ctx, env);
    const call = (action: string, data?: unknown) =>
      handleWorkerFetch(new Request("https://edge.invalid/v1/projects/" + slug + "/hosting/" + action, {
        method: data instanceof Uint8Array ? "PUT" : data === undefined ? "GET" : "POST",
        body: data instanceof Uint8Array ? data : JSON.stringify(data),
        headers: { Authorization: "Bearer " + server },
      }), env);
    const ledgerFiles = () =>
      (accountOperation(kv, { account, op: { kind: "summary" }, source: "control" }, Date.now()) as { fileBytes: number }).fileBytes;

    // 1. Abandoned initial upload (no active release): alarm deletes staged R2 blobs and reports files: 0.
    const stagedBytes = new TextEncoder().encode("a".repeat(2048));
    const stagedHash = await sha256Hex("a".repeat(2048));
    const prep1 = await (await call("prepare", { files: [{ path: "index.html", sha256: stagedHash, size: stagedBytes.length }] })).json() as { uploadId: string };
    expect((await call("upload/" + prep1.uploadId + "/" + stagedHash, stagedBytes)).status).toBe(200);
    expect(ledgerFiles()).toBe(2048);

    const stateKey = [...map.keys()].find((k) => k.endsWith("state.json"))!;
    const st1 = JSON.parse(new TextDecoder().decode(map.get(stateKey)!));
    st1.pending.until = Date.now() - 1000;
    map.set(stateKey, new TextEncoder().encode(JSON.stringify(st1)));

    // Simulate transient usage failure on first alarm, then recovery on retry alarm.
    failUsageOnce = true;
    await expect(writer.alarm()).rejects.toThrow();
    expect(map.size).toBe(0);
    expect(records.get("alarm")).toBeGreaterThan(Date.now());
    await writer.alarm();
    expect(ledgerFiles()).toBe(0);
    expect(records.get("clearOwner")).toBeUndefined();

    // 2. Abandoned second upload while an active release exists: alarm drops only staged bytes.
    const activeBytes = new TextEncoder().encode("active-release");
    const activeHash = await sha256Hex("active-release");
    const prepActive = await (await call("prepare", { files: [{ path: "index.html", sha256: activeHash, size: activeBytes.length }] })).json() as { uploadId: string };
    expect((await call("upload/" + prepActive.uploadId + "/" + activeHash, activeBytes)).status).toBe(200);
    expect((await call("publish", { uploadId: prepActive.uploadId })).status).toBe(200);
    expect(ledgerFiles()).toBe(activeBytes.length);

    const extraBytes = new TextEncoder().encode("b".repeat(4096));
    const extraHash = await sha256Hex("b".repeat(4096));
    const prepAbandoned = await (await call("prepare", { files: [{ path: "index.html", sha256: extraHash, size: extraBytes.length }] })).json() as { uploadId: string };
    expect((await call("upload/" + prepAbandoned.uploadId + "/" + extraHash, extraBytes)).status).toBe(200);
    expect(ledgerFiles()).toBe(activeBytes.length + extraBytes.length);

    const st2 = JSON.parse(new TextDecoder().decode(map.get(stateKey)!));
    st2.pending.until = Date.now() - 1000;
    map.set(stateKey, new TextEncoder().encode(JSON.stringify(st2)));
    await writer.alarm();
    expect(ledgerFiles()).toBe(activeBytes.length);
    expect([...map.keys()].some((k) => k.endsWith(extraHash))).toBe(false);
    expect([...map.keys()].some((k) => k.endsWith(activeHash))).toBe(true);
  });

  test("buffered readUsage avoids per-hit storage writes, flushes on threshold/flush/alarm with zero R2 calls, and supports RPC + fetch fallback", async () => {
    const id = crypto.randomUUID();
    const slug = "buffered-reads-" + id;
    const server = crypto.randomUUID();
    const futureExpiry = new Date(Date.now() + 3_600_000).toISOString();
    const project = {
      id,
      slug,
      isAnonymous: true,
      expiresAt: futureExpiry,
      status: "active",
      allowedOrigins: [],
      apiKeys: [{ id: "server", role: "server", keyHash: await sha256Hex(server) }],
    };

    const r2Map = new Map<string, Uint8Array>();
    const records = new Map<string, unknown>();
    const reviewed = new Map<string, R2PutOptions["customMetadata"]>();
    let readUsagePuts = 0;
    let r2Ops = 0;

    const ctx = {
      blockConcurrencyWhile: (cb: () => Promise<unknown>) => cb(),
      storage: {
        get: (key: string) => records.get(key),
        put: (key: string, value: unknown) => {
          if (key === "readUsage") readUsagePuts += 1;
          records.set(key, value);
        },
        delete: (key: string) => records.delete(key),
        getAlarm: () => (records.get("alarm") as number | undefined) ?? null,
        setAlarm: (at: number) => records.set("alarm", at),
        deleteAlarm: () => records.delete("alarm"),
      },
    } as unknown as DurableObjectState;

    let useRpc = true;
    let rpcCalls = 0;
    let fetchChargeCalls = 0;

    const env = {
      DURANGO_LIVE_STATIC_PROJECTS_JSON: JSON.stringify([project]),
      DURANGO_LIVE_CONTROL_SECRET: crypto.randomUUID(),
      LIVE_HOSTING: {
        idFromName: (name: string) => name,
        get: () =>
          useRpc
            ? {
                fetch: (req: Request) => writer.fetch(req),
                chargeReadRpc: (owner: Parameters<LiveHosting["chargeReadRpc"]>[0], bytes: number) => {
                  rpcCalls += 1;
                  return writer.chargeReadRpc(owner, bytes);
                },
              }
            : {
                fetch: (req: Request) => {
                  if (new URL(req.url).pathname === "/charge") fetchChargeCalls += 1;
                  return writer.fetch(req);
                },
              },
      },
      STORAGE_BUCKET: {
        put(key: string, value: string | Uint8Array, options?: R2PutOptions) {
          r2Ops += 1;
          if (options?.customMetadata) reviewed.set(key, options.customMetadata);
          r2Map.set(key, typeof value === "string" ? new TextEncoder().encode(value) : value);
        },
        get(key: string) {
          r2Ops += 1;
          const bytes = r2Map.get(key);
          return bytes ? { body: bytes, json: () => JSON.parse(new TextDecoder().decode(bytes)) } : null;
        },
        list({ prefix }: { prefix: string }) {
          r2Ops += 1;
          return {
            objects: [...r2Map]
              .filter(([key]) => key.startsWith(prefix))
              .map(([key, data]) => ({ key, size: data.length, customMetadata: reviewed.get(key) ?? {} })),
          };
        },
        delete(keys: string | string[]) {
          r2Ops += 1;
          for (const key of [keys].flat()) r2Map.delete(key);
        },
      },
    } as unknown as LiveEnv;

    const writer = new LiveHosting(ctx, env);
    const call = (action: string, data?: unknown) =>
      handleWorkerFetch(
        new Request("https://edge.invalid/v1/projects/" + slug + "/hosting/" + action, {
          method: data instanceof Uint8Array ? "PUT" : data === undefined ? "GET" : "POST",
          body: data instanceof Uint8Array ? data : JSON.stringify(data),
          headers: { Authorization: "Bearer " + server, "x-andromedus-preview": id },
        }),
        env,
      );
    const html = new TextEncoder().encode("<h1>buffered</h1>");
    const hash = await sha256Hex("<h1>buffered</h1>");
    const prep = await (await call("prepare", { files: [{ path: "index.html", sha256: hash, size: html.length }] })).json() as {
      url: string;
      uploadId: string;
    };
    expect((await call("upload/" + prep.uploadId + "/" + hash, html)).status).toBe(200);
    expect((await call("publish", { uploadId: prep.uploadId })).status).toBe(200);

    const guest = prep.url.replace("://amd-", "://amdp-");
    const hit = () => serveHosted(new Request(guest + "/", { headers: { "sec-fetch-dest": "iframe", accept: "text/html" } }), env);

    // Hit 1 (count === 1): persists immediately via chargeReadRpc
    expect((await hit()).status).toBe(200);
    expect(rpcCalls).toBe(1);
    expect(fetchChargeCalls).toBe(0);
    expect(readUsagePuts).toBe(1);
    expect((records.get("readUsage") as { count: number }).count).toBe(1);

    // Hits 2..64 (63 reads): buffered in memory -> ZERO additional storage puts!
    for (let i = 0; i < 63; i++) {
      expect((await hit()).status).toBe(200);
    }
    expect(readUsagePuts).toBe(1);
    expect((records.get("readUsage") as { count: number }).count).toBe(1);
    expect(records.get("readFlushAlarm")).toBe(true);

    // Hit 65 (dirtyReads reaches 64): flushes immediately to storage!
    expect((await hit()).status).toBe(200);
    expect(readUsagePuts).toBe(2);
    expect((records.get("readUsage") as { count: number }).count).toBe(65);
    expect(records.get("readFlushAlarm")).toBeUndefined();

    // Hits 66..68 via .fetch() fallback (when chargeReadRpc is absent)
    useRpc = false;
    for (let i = 0; i < 3; i++) {
      expect((await hit()).status).toBe(200);
    }
    expect(fetchChargeCalls).toBe(3);
    expect(readUsagePuts).toBe(2);
    expect(records.get("readFlushAlarm")).toBe(true);

    // Read-flush alarm wake flushes readUsage, re-arms future business alarm, and makes ZERO R2 calls!
    const r2BeforeAlarm = r2Ops;
    await writer.alarm();
    expect(r2Ops).toBe(r2BeforeAlarm);
    expect(readUsagePuts).toBe(3);
    expect((records.get("readUsage") as { count: number }).count).toBe(68);
    expect(records.get("readFlushAlarm")).toBeUndefined();
    expect(records.get("alarm")).toBe(Date.parse(futureExpiry));
  });
});

test("deployment grants activate and recover exact application pairs without granting server access", async () => {
  const { project, env, open, call, map, writer, records } = await fixture();
  const grant = "and_dp_" + "a".repeat(64);
  const token = { id: "grant", keyHash: await sha256Hex(grant), expiresAt: project.expiresAt };
  const owned = {
    ...project, isAnonymous: false, protectedApp: true, deployKeys: [token],
    managedSigningSecret: "managed",
    authConfig: { mode: "hs256", allowAnonymous: false, managed: { email: true, guest: false } },
  };
  env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([owned]);
  invalidateProjectConfig(project.slug);
  const config = (await getProjectConfig(project.slug, env))!;
  const db = new Database(":memory:");
  const hub = new StandaloneLiveHubCore({
    sql: {
      exec<T extends Record<string, unknown>>(query: string, ...params: unknown[]): T[] {
        return db.query(query).all(...(params as never[])) as T[];
      },
      transactionSync: <T>(fn: () => T) => db.transaction(fn)(),
    },
    context: buildRuntimeContext(config, "global"),
    alarm: { set: async () => {}, delete: async () => {} },
    sockets: { list: () => [] },
    functionLoader: {
      get: () => ({ getEntrypoint: () => ({ describe: async () => "[]" }) }),
    } as unknown as WorkerLoader,
  });
  hub.initSchema();
  let fault: "after" | "before" | undefined;
  const delayed: Request[] = [];
  env.LIVE_HUB = {
    idFromName: (name: string) => name,
    get: () => ({
      async fetch(request: Request) {
        if (request.url.endsWith("/pair")) {
          const { action } = await request.clone().json<{ action: string }>();
          if (action === "commit") {
            expect((await open()).status).toBe(503);
            if (fault === "before") {
              delayed.push(request);
              throw new Error("Timeout");
            }
            const response = await hub.handleRpc(request);
            if (fault === "after") throw new Error("Connection lost");
            return response;
          }
          if (action === "resolve" && fault === "after") throw new Error("Hub unavailable");
        }
        return hub.handleRpc(request);
      },
    }),
  } as unknown as DurableObjectNamespace;
  const request = (action: string, data?: unknown) => call(action, data, grant, false);
  const api = (path: string, post = false) => handleWorkerFetch(
    new Request("https://edge.invalid/v1/projects/" + project.slug + "/" + path, {
      headers: { Authorization: "Bearer " + grant }, method: post ? "POST" : "GET",
    }), env,
  );
  for (const path of ["db/query", "snapshots/create", "fn/deploy", "fn/rollback", "hosting/delete", "hosting/publish"])
    expect((await api(path, true)).status).toBe(401);
  expect((await api("fn/logs")).status).toBe(401);
  expect((await api("schema")).status).toBe(200);
  expect(await (await request("reserve", {})).json()).toMatchObject({ pairedReleases: true });
  const activate = async (name: string, expected: string | null, expectedBackend: string | null, version: string | null) => {
    const hash = await sha256Hex(name);
    const files = [{ path: "index.html", sha256: hash, size: name.length }];
    const prepared = await request("prepare", { files, expectedRelease: expected });
    const { uploadId } = await prepared.json<{ uploadId: string }>();
    const payload = {
      uploadId, expectedRelease: expected, expectedBackendRelease: expectedBackend,
      backend: { expectedDeployment: version, version: name, bundle: "code",
        manifest: { queries: [], mutations: [], actions: [], bindings: { auth: "managed" } } },
    };
    expect((await request("activate", payload)).status).toBe(409);
    expect((await request("upload/" + uploadId + "/" + hash, new TextEncoder().encode(name))).status).toBe(200);
    return payload;
  };
  const first = await activate("one", null, null, null);
  const attempt = (extra: object) => request("activate", { ...first, backend: { ...first.backend, ...extra } });
  expect((await attempt({ env: { SECRET: "no" } })).status).toBe(403);
  expect((await attempt({ schema: { allowBreaking: true } })).status).toBe(403);
  expect((await attempt({ manifest: { ...first.backend.manifest, bindings: {} } })).status).toBe(403);
  expect((await attempt({ expectedDeployment: "stale" })).status).toBe(409);
  expect(await (await request("status")).json()).toMatchObject({ release: null });
  const firstResult = await request("activate", first);
  expect(firstResult.status).toBe(200);
  const { backendRelease } = await firstResult.json<{ backendRelease: string }>();
  expect(await (await open()).text()).toBe("one");
  const second = await activate("two", first.uploadId, backendRelease, "one");
  fault = "before";
  expect((await request("activate", second)).status).toBe(503);
  expect((await hub.handleRpc(delayed[0]!)).status).toBe(409);
  expect(await (await open()).text()).toBe("one");
  fault = "after";
  expect((await request("activate", second)).status).toBe(503);
  expect((await open()).status).toBe(503);
  expect(records.get("alarm") as number).toBeGreaterThan(Date.now());
  fault = undefined;
  const current = await (await request("status")).json<{ backendRelease: string }>();
  expect(current).toMatchObject({ release: second.uploadId, previousBackendRelease: backendRelease });
  expect(await (await open()).text()).toBe("two");
  expect(await (await api("fn/release")).json()).toMatchObject({
    release: current.backendRelease, previous: { release: backendRelease, compatible: true },
  });
  expect(await (await api("fn/release?digest=1")).json()).toMatchObject({
    release: current.backendRelease, bundleDigest: await sha256Hex("code"),
  });
  const revert = { expectedRelease: second.uploadId, expectedBackendRelease: current.backendRelease };
  expect((await request("revert", { ...revert, expectedBackendRelease: backendRelease })).status).toBe(409);
  expect(await (await request("revert", revert)).json()).toMatchObject({
    release: first.uploadId, previous: second.uploadId, backendVersion: "one", previousBackendRelease: current.backendRelease,
  });
  expect(await (await open()).text()).toBe("one");
  expect((await request("revert", revert)).status).toBe(409);
  const old = new Date(0).toISOString();
  env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...owned, deployKeys: [{ ...token, expiresAt: old }] }]);
  expect((await request("status")).status).toBe(403);
  env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...owned, deployKeys: [] }]);
  expect((await request("reserve", {})).status).toBe(403);
  const key = [...map.keys()].find(key => key.endsWith("state.json"))!;
  const state = JSON.parse(new TextDecoder().decode(map.get(key)!));
  state.owner.expiresAt = old;
  map.set(key, new TextEncoder().encode(JSON.stringify(state)));
  env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...owned, expiresAt: old, protectedApp: false }]);
  await writer.alarm();
  expect(map.has(key)).toBe(true);
  env.DURANGO_LIVE_STATIC_PROJECTS_JSON = JSON.stringify([{ ...owned, expiresAt: old }]);
  await writer.alarm();
  expect(map.size).toBe(0);
  db.close();
});
