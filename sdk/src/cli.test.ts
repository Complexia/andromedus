import { describe, expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, truncateSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { loadDotEnvFiles, parseArgs, parseDotEnv, runCli, writeAndromedusEnvFile } from "./cli.js";

function createTestIo(
  cwd: string,
  env: Record<string, string | undefined> = {},
  signal?: AbortSignal,
) {
  const out: string[] = [];
  const err: string[] = [];
  return {
    out,
    err,
    io: {
      stdout: (line: string) => out.push(line),
      stderr: (line: string) => err.push(line),
      cwd,
      env,
      signal,
    },
  };
}

describe("andromedus CLI", () => {
  test("create starts private, preserving explicit guest and public options", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-create-"));
    try {
      for (const name of ["default", "guest", "managed", "none"]) {
        const mode = name === "default" ? "managed" : name;
        const access = mode === "managed" ? "private" : "public";
        const { io, out } = createTestIo(cwd);
        const flags = name === "default" ? [] : ["--auth", mode];
        expect(await runCli(["create", name, ...flags], io)).toBe(0);
        const read = (file: string) => readFileSync(join(cwd, name, file), "utf8");
        expect(JSON.parse(read("andromedus.json"))).toEqual({ auth: mode, access, deployApp: true });
        expect(out.join(" ")).toContain("bun run dev");
        expect(out.join(" ")).not.toContain("bun run preview");
        expect(JSON.parse(read("package.json")).scripts.dev).toBe("andromedus start");
        expect(read("AGENTS.md")).toContain("hosted auth mode is " + mode);
        expect(read("app.jsx").includes("useUser")).toBe(mode !== "none");
        expect(read("app.jsx")).not.toContain("DurangoSignIn");
        if (mode !== "none") expect(read("app.jsx")).toContain(`auth={local ? undefined : "${mode}"}`);
        expect(read("andromedus/tasks.ts")).toContain(access === "private" ? 'requireAccess(ctx, "private")' : "ctx.auth.getUser()");
        expect(read("tests/tasks.test.mjs")).toContain("andromedus/test");
      }
      for (const args of [["--cloud"], ["--preview", "test"], ["--port", "-1"], ["--frontend-port", "65536"], ["--host","0.0.0.0"]]) {
        expect(await runCli(["create", "unsafe", "--start", ...args], createTestIo(cwd).io)).toBe(1);
        expect(existsSync(join(cwd,"unsafe"))).toBe(false);
      }
      expect(await runCli(["create", "unknown", "--auth", "bad"], createTestIo(cwd).io)).toBe(1);
      expect(await runCli(["create", "unknown", "--access", "bad"], createTestIo(cwd).io)).toBe(1);
      expect(await runCli(["create", "unknown", "--access", "private", "--auth", "guest"], createTestIo(cwd).io)).toBe(1);
      expect(existsSync(join(cwd, "unknown"))).toBe(false);
    } finally { rmSync(cwd, { recursive: true, force: true }); }
  });

  test("start preserves standalone, cloud and edited credentials and permits local restarts", async () => {
    const root = mkdtempSync(join(tmpdir(), "andromedus-start-"));
    try {
      expect(await runCli(["create", "board"], createTestIo(root).io)).toBe(0);
      const cwd = join(root, "board");
      mkdirSync(join(cwd, "node_modules/vite"), {recursive:true});
      writeFileSync(join(cwd, "node_modules/vite/package.json"), "{}");
      const file = join(cwd, ".env.local");
      for (const env of [
        "ANDROMEDUS_PROJECT=hosted\r\nANDROMEDUS_SECRET_KEY=private\r\n",
        "  export ANDROMEDUS_URL = https://example.com\n",
        " VITE_ANDROMEDUS_PROJECT = hosted\n",
        "# andromedus:start\n# Temporary Andromedus Cloud sandbox\n# andromedus:end\n",
      ]) {
        writeFileSync(file, env);
        const {io, err} = createTestIo(cwd);
        expect(await runCli(["start", "--port", "0"], io)).toBe(1);
        expect(err.join(" ")).toContain("Preserving existing");
        expect(readFileSync(file, "utf8")).toBe(env);
      }
      writeFileSync(file, "OTHER=value\n");
      const options = { cwd, mode: "local" as const, protectExisting: true, url: "http://127.0.0.1:8787",
        project: "board", publishableKey:"pub", secretKey:"local", signingSecret:"test" };
      writeAndromedusEnvFile(options);
      writeAndromedusEnvFile({...options, url: "http://127.0.0.1:8788"});
      const updated = readFileSync(file, "utf8");
      expect(updated).toContain("OTHER=value");
      expect(updated).toContain("127.0.0.1:8788");
      expect(() => writeAndromedusEnvFile({...options, secretKey:"other"})).toThrow("Preserving existing");
      expect(readFileSync(file, "utf8")).toBe(updated);
    } finally { rmSync(root, { recursive: true, force: true }); }
  });

  test("parses positional arguments and boolean/value flags accurately", () => {
    const parsed = parseArgs([
      "publish",
      "tasks:42",
      "--event",
      "task.updated",
      "--payload={\"id\":\"1\"}",
      "--json",
    ]);
    expect(parsed.positionals).toEqual(["publish", "tasks:42"]);
    expect(parsed.flags).toEqual({
      event: "task.updated",
      payload: "{\"id\":\"1\"}",
      json: true,
    });

    // Boolean flag before positional does not swallow the positional
    const claimParsed = parseArgs(["claim", "--json", "tok_abc123"]);
    expect(claimParsed.positionals).toEqual(["claim", "tok_abc123"]);
    expect(claimParsed.flags).toEqual({ json: true });
  });

  test("storage upload sends only a Unicode basename and switches to ordered multipart above 50 MiB", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-storage-"));
    const env = { ANDROMEDUS_PROJECT: "files", ANDROMEDUS_SECRET_KEY: crypto.randomUUID() };
    const name = "café 🎮.zip";
    const path = join(cwd, name);
    const args = ["storage", "upload", path, "--access", "public", "--hub", "shard-1", "--json"];
    try {
      writeFileSync(path, "zip");
      const small = createTestIo(cwd, env);
      const result = { storageId: "st_small" };
      expect(await runCli(args, { ...small.io, fetch: async (input, init) => {
        expect(String(input)).toContain("/storage/upload?hub=shard-1&access=public");
        const headers = new Headers(init?.headers);
        expect(JSON.parse(headers.get("x-andromedus-metadata")!)).toEqual({ filename: name });
        expect(new TextDecoder().decode(init?.body as Uint8Array)).toBe("zip");
        return Response.json(result);
      } })).toBe(0);
      expect(JSON.parse(small.out.join(""))).toEqual({ ok: true, file: result });

      const partSize = 5 * 1024 ** 2;
      const size = 10 * partSize + 1;
      truncateSync(path, size);
      const large = createTestIo(cwd, env);
      const parts: { partNumber: number; etag: string }[] = [];
      const uploaded = { storageId: "st_large", sizeBytes: size, access: "public" };
      expect(await runCli(args, { ...large.io, fetch: async (input, init) => {
        const url = new URL(String(input));
        expect(url.searchParams.get("hub")).toBe("shard-1");
        if (url.pathname.endsWith("/multipart/create")) {
          expect(JSON.parse(String(init?.body))).toMatchObject({
            contentType: "application/zip", access: "public", metadata: { filename: name },
          });
          return Response.json({ uploadId: "multi", maxPartBytes: partSize });
        }
        if (init?.method === "PUT") {
          const partNumber = parts.length + 1;
          expect(url.pathname).toEndWith("/multi/part/" + partNumber);
          const bytes = init.body as Uint8Array;
          expect(bytes.byteLength).toBe(partNumber === 11 ? 1 : partSize);
          expect(bytes[0]).toBe(partNumber === 1 ? 122 : 0);
          const part = { partNumber, etag: "etag-" + partNumber };
          parts.push(part);
          return Response.json({ ...part, sizeBytes: bytes.length });
        }
        expect(url.pathname).toEndWith("/multi/complete");
        expect(JSON.parse(String(init?.body)).parts).toEqual(parts);
        return Response.json(uploaded);
      } })).toBe(0);
      expect(parts).toHaveLength(11);
      expect(JSON.parse(large.out.join(""))).toEqual({ ok: true, file: uploaded });
    } finally { rmSync(cwd, { recursive: true, force: true }); }
  });

  test("storage upload aborts on failure and preserves the original error on older Workers", async () => {
    const cwd = mkdtempSync(join(tmpdir(), "andromedus-storage-"));
    try {
      const { io, err } = createTestIo(cwd, { ANDROMEDUS_PROJECT: "files", ANDROMEDUS_SECRET_KEY: crypto.randomUUID() });
      const path = join(cwd, "game.bin");
      writeFileSync(path, "");
      truncateSync(path, 48 * 1024 ** 2 + 1);
      const calls: string[] = [];
      expect(await runCli(["storage", "upload", path, "--shard", "files"], { ...io, fetch: async (input, init) => {
        const url = new URL(String(input));
        calls.push(init?.method + " " + url.pathname.split("/multipart/")[1] + url.search);
        if (init?.method === "POST") return Response.json({ uploadId: "multi" });
        throw new Error(init?.method === "PUT" ? "part failed" : "cleanup failed");
      } })).toBe(1);
      expect(calls).toEqual(["POST create?shardKey=files", "PUT multi/part/1?shardKey=files", "DELETE multi?shardKey=files"]);
      expect(err.join("")).toContain("part failed");
    } finally { rmSync(cwd, { recursive: true, force: true }); }
  });

  test("prints help and version cleanly", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cli-"));
    try {
      const h = createTestIo(dir);
      expect(await runCli(["--help"], h.io)).toBe(0);
      const helpText = h.out.join("\n");
      const { version } = JSON.parse(readFileSync(join(import.meta.dirname, "../package.json"), "utf8"));
      const server = JSON.parse(readFileSync(join(import.meta.dirname, "../../server.json"), "utf8"));
      expect(server.version).toBe(version);
      expect(server.packages[0]).toMatchObject({ registryType: "npm", identifier: "andromedus", version });
      expect(helpText).toContain("andromedus v" + version);
      expect(helpText).toContain("dev --cloud");
      expect(helpText).toContain("claim [token]");
      expect(helpText).toContain("codegen [--dir <dir>] [--check]");
      expect(helpText).toContain("deploy [--dir <dir>] [--preview <branch>] [--dry-run]");
      expect(helpText).toContain("cdc sql [--outbox|--wal|--full]");
      expect(helpText).toContain("cdc status [--shard <key>]");
      expect(helpText).toContain("schema history [--limit <n>]");
      expect(helpText).toContain("schema check [--dir <dir>]");
      expect(helpText).toContain("snapshot create [label]");
      expect(helpText).toContain("storage upload <filePath>");
      expect(helpText).toContain("state incr <key> [delta] [--by <n>] [--shard <key>]");
      expect(helpText).toContain("Console & API keys: https://andromedus.dev");

      const v = createTestIo(dir);
      expect(await runCli(["-v"], v.io)).toBe(0);
      expect(v.out).toEqual([version]);

      const c = createTestIo(dir);
      expect(await runCli(["console"], c.io)).toBe(0);
      expect(c.out).toEqual(["https://andromedus.dev"]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("scaffolds andromedus.json via init and reads it in status", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cli-"));
    try {
      const initIo = createTestIo(dir);
      expect(await runCli(["init", "--project", "acme-board"], initIo.io)).toBe(0);
      const written = JSON.parse(readFileSync(join(dir, "andromedus.json"), "utf8"));
      expect(written).toEqual({
        url: "https://api.andromedus.dev",
        project: "acme-board",
      });

      const statusIo = createTestIo(dir);
      expect(await runCli(["status", "--json"], statusIo.io)).toBe(0);
      const status = JSON.parse(statusIo.out.join("\n"));
      expect(status.project).toBe("acme-board");
      expect(status.url).toBe("https://api.andromedus.dev");
      expect(status.hasJwtSecret).toBe(false);

      const humanNotSetIo = createTestIo(dir);
      expect(await runCli(["status"], humanNotSetIo.io)).toBe(0);
      expect(humanNotSetIo.out).toContain("Secret key:      not set");
      expect(humanNotSetIo.out).toContain("JWT secret:      not set");
      expect(humanNotSetIo.out.indexOf("JWT secret:      not set")).toBe(
        humanNotSetIo.out.indexOf("Secret key:      not set") + 1,
      );

      const humanConfiguredIo = createTestIo(dir, {
        ANDROMEDUS_SECRET_KEY: "and_sec_demo",
        ANDROMEDUS_JWT_SECRET: "and_jwt_demo",
      });
      expect(await runCli(["status"], humanConfiguredIo.io)).toBe(0);
      expect(humanConfiguredIo.out).toContain("Secret key:      configured");
      expect(humanConfiguredIo.out).toContain("JWT secret:      configured");
      expect(humanConfiguredIo.out.indexOf("JWT secret:      configured")).toBe(
        humanConfiguredIo.out.indexOf("Secret key:      configured") + 1,
      );

      const legacyJwtIo = createTestIo(dir, {
        DURANGO_LIVE_JWT_SECRET: ["legacy", "jwt", "fixture"].join("_"),
      });
      expect(await runCli(["status", "--json"], legacyJwtIo.io)).toBe(0);
      expect(JSON.parse(legacyJwtIo.out.join("\n")).hasJwtSecret).toBe(true);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("mints a valid HS256 client JWT via token mint", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cli-"));
    const testSecret = ["andromedus", "cli", "unit", "test", "secret"].join("-");
    try {
      const t = createTestIo(dir, { ANDROMEDUS_JWT_SECRET: testSecret });
      expect(await runCli(["token", "mint", "--user", "usr_123", "--name", "Ada"], t.io)).toBe(0);
      const token = t.out[0]!;
      const parts = token.split(".");
      expect(parts).toHaveLength(3);
      const payload = JSON.parse(Buffer.from(parts[1]!, "base64url").toString("utf8"));
      expect(payload.sub).toBe("usr_123");
      expect(payload.name).toBe("Ada");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("pings health endpoint using custom fetch", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cli-"));
    try {
      const h = createTestIo(dir);
      const code = await runCli(["health", "--json"], {
        ...h.io,
        fetch: async (input) => {
          expect(String(input)).toBe("https://api.andromedus.dev/healthz");
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        },
      });
      expect(code).toBe(0);
      const parsed = JSON.parse(h.out.join("\n"));
      expect(parsed.ok).toBe(true);
      expect(parsed.status).toBe(200);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("writes framework-aware .env.local idempotently without clobbering user vars", () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-env-"));
    try {
      // Simulate Next.js + Vite project with pre-existing user env vars
      writeFileSync(
        join(dir, "package.json"),
        JSON.stringify({ dependencies: { next: "15.0.0", expo: "52.0.0" }, devDependencies: { vite: "6.0.0" } }),
        "utf8",
      );
      writeFileSync(join(dir, ".env.local"), "DATABASE_URL=postgres://localhost/app\nCUSTOM_FLAG=true\n", "utf8");

      const r1 = writeAndromedusEnvFile({
        cwd: dir,
        url: "http://127.0.0.1:8787",
        project: "demo-app",
        publishableKey: "dl_pub_1",
        secretKey: "dl_sec_1",
        signingSecret: "dl_whsec_1",
        mode: "local",
      });
      expect(r1.frameworks).toEqual(["next", "vite", "expo"]);

      const content1 = readFileSync(join(dir, ".env.local"), "utf8");
      expect(content1).toContain("DATABASE_URL=postgres://localhost/app");
      expect(content1).toContain("CUSTOM_FLAG=true");
      expect(content1).toContain("ANDROMEDUS_URL=http://127.0.0.1:8787");
      expect(content1).toContain("NEXT_PUBLIC_ANDROMEDUS_PUBLISHABLE_KEY=dl_pub_1");
      expect(content1).toContain("VITE_ANDROMEDUS_PROJECT=demo-app");
      expect(content1).toContain("EXPO_PUBLIC_ANDROMEDUS_URL=http://127.0.0.1:8787");

      // Re-run with updated values -> replaces managed block cleanly without duplicating keys
      writeAndromedusEnvFile({
        cwd: dir,
        url: "https://api.andromedus.dev",
        project: "demo-cloud",
        publishableKey: "dl_pub_2",
        secretKey: "dl_sec_2",
        signingSecret: "dl_whsec_2",
        mode: "cloud",
        claimUrl: "https://andromedus.dev/claim/tok_1",
      });
      const content2 = readFileSync(join(dir, ".env.local"), "utf8");
      expect(content2).toContain("DATABASE_URL=postgres://localhost/app");
      expect(content2).toContain("ANDROMEDUS_URL=https://api.andromedus.dev");
      expect(content2).toContain("NEXT_PUBLIC_ANDROMEDUS_PUBLISHABLE_KEY=dl_pub_2");
      expect(content2).not.toContain("dl_pub_1");
      expect(content2.match(/# andromedus:start/g)).toHaveLength(1);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("starts local dev server via `andromedus dev`, writes .env.local & andromedus.json, and shuts down via signal", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-dev-cli-"));
    try {
      writeFileSync(join(dir, "package.json"), JSON.stringify({ dependencies: { next: "15.0.0" } }), "utf8");
      const ac = new AbortController();
      const out: string[] = [];
      const err: string[] = [];

      let resolvedStartup: (line: string) => void;
      const startupPromise = new Promise<string>((resolve) => {
        resolvedStartup = resolve;
      });

      const cliPromise = runCli(["dev", "--port", "0", "--project", "my-local", "--json"], {
        cwd: dir,
        env: {},
        signal: ac.signal,
        stdout: (line) => {
          out.push(line);
          resolvedStartup(line);
        },
        stderr: (line) => err.push(line),
      });

      const firstLine = await startupPromise;
      const info = JSON.parse(firstLine) as {
        ok: boolean;
        mode: string;
        url: string;
        project: string;
        credentials: { publishableKey: string; secretKey: string; signingSecret: string };
      };
      expect(info.ok).toBe(true);
      expect(info.mode).toBe("local");
      expect(info.project).toBe("my-local");

      // Verify server is actually reachable while running
      const healthRes = await fetch(`${info.url}/healthz`);
      expect(healthRes.status).toBe(200);

      // Verify .env.local, andromedus.json, and .andromedus/.gitignore
      const envText = readFileSync(join(dir, ".env.local"), "utf8");
      expect(envText).toContain(`ANDROMEDUS_URL=${info.url}`);
      expect(envText).toContain(`NEXT_PUBLIC_ANDROMEDUS_URL=${info.url}`);
      expect(existsSync(join(dir, ".andromedus", ".gitignore"))).toBe(true);
      expect(readFileSync(join(dir, ".andromedus", ".gitignore"), "utf8")).toBe("*\n");
      const cfg = JSON.parse(readFileSync(join(dir, "andromedus.json"), "utf8"));
      expect(cfg).toEqual({ url: info.url, project: "my-local" });

      // Trigger clean shutdown
      ac.abort();
      const exitCode = await cliPromise;
      expect(exitCode).toBe(0);
      expect(err).toEqual([]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("provisions, reuses, force-recreates (`--new`), and inspects claimable cloud sandboxes", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cloud-cli-"));
    try {
      let provisionCount = 0;
      const futureIso = new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString();
      let claimStatus = "claimable";
      const calls: Array<{ method: string; url: string }> = [];

      const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        calls.push({ method, url });

        if (method === "POST" && url.endsWith("/api/live/sandbox")) {
          provisionCount += 1;
          const n = provisionCount;
          return new Response(
            JSON.stringify({
              project: {
                id: `proj_${n}`,
                slug: `sandbox-${n}`,
                name: `Sandbox ${n}`,
                endpointUrl: "https://api.andromedus.dev",
                edgeUrl: "https://api.andromedus.dev",
                isAnonymous: true,
                expiresAt: futureIso,
              },
              credentials: {
                publishableKey: `dl_pub_sb_${n}`,
                secretKey: `dl_sec_sb_${n}`,
                signingSecret: `dl_whsec_sb_${n}`,
              },
              claim: {
                token: `clm_tok_${n}`,
                url: `https://andromedus.dev/claim/clm_tok_${n}`,
                expiresAt: futureIso,
              },
              limits: { maxConnections: 15, monthlyEvents: 25_000 },
            }),
            { status: 201, headers: { "content-type": "application/json" } },
          );
        }

        if (method === "GET" && url.includes("/api/live/claim/")) {
          const token = decodeURIComponent(url.split("/api/live/claim/")[1]!);
          return new Response(
            JSON.stringify({
              status: claimStatus,
              project: { slug: token === "clm_tok_1" ? "sandbox-1" : "sandbox-2", expiresAt: futureIso },
              claimUrl: `https://andromedus.dev/claim/${token}`,
              expiresAt: futureIso,
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }

        return new Response(JSON.stringify({ error: "not_found" }), { status: 404 });
      };

      // 1. First run provisions sandbox-1
      const run1 = createTestIo(dir);
      expect(await runCli(["dev", "--cloud", "--json"], { ...run1.io, fetch: mockFetch })).toBe(0);
      const parsed1 = JSON.parse(run1.out.join("\n"));
      expect(parsed1.reused).toBe(false);
      expect(parsed1.project.slug).toBe("sandbox-1");
      expect(parsed1.claim.url).toBe("https://andromedus.dev/claim/clm_tok_1");
      expect(existsSync(join(dir, ".andromedus", "cloud-sandbox.json"))).toBe(true);
      expect(readFileSync(join(dir, ".env.local"), "utf8")).toContain("ANDROMEDUS_SECRET_KEY=dl_sec_sb_1");

      // 2. Second run checks claim endpoint and reuses sandbox-1
      const run2 = createTestIo(dir);
      expect(await runCli(["dev", "--cloud", "--json"], { ...run2.io, fetch: mockFetch })).toBe(0);
      const parsed2 = JSON.parse(run2.out.join("\n"));
      expect(parsed2.reused).toBe(true);
      expect(parsed2.project.slug).toBe("sandbox-1");
      expect(provisionCount).toBe(1);

      // 3. `andromedus claim` inspects cached token without needing an argument
      const claim1 = createTestIo(dir);
      expect(await runCli(["claim", "--json"], { ...claim1.io, fetch: mockFetch })).toBe(0);
      const claimParsed = JSON.parse(claim1.out.join("\n"));
      expect(claimParsed.status).toBe("claimable");
      expect(claimParsed.token).toBe("clm_tok_1");
      expect(claimParsed.projectSlug).toBe("sandbox-1");

      // 4. `--new` forces provisioning sandbox-2
      const run3 = createTestIo(dir);
      expect(await runCli(["dev", "--cloud", "--new", "--json"], { ...run3.io, fetch: mockFetch })).toBe(0);
      const parsed3 = JSON.parse(run3.out.join("\n"));
      expect(parsed3.reused).toBe(false);
      expect(parsed3.project.slug).toBe("sandbox-2");
      expect(provisionCount).toBe(2);
      expect(readFileSync(join(dir, ".env.local"), "utf8")).toContain("ANDROMEDUS_SECRET_KEY=dl_sec_sb_2");

      // 5. Explicit token arg with `andromedus claim <token>` when claimed
      claimStatus = "claimed";
      const claim2 = createTestIo(dir);
      expect(await runCli(["claim", "clm_tok_2", "--json"], { ...claim2.io, fetch: mockFetch })).toBe(0);
      const claimParsed2 = JSON.parse(claim2.out.join("\n"));
      expect(claimParsed2.status).toBe("claimed");
      expect(claimParsed2.token).toBe("clm_tok_2");
      const afterClaim = createTestIo(dir);
      expect(await runCli(["dev", "--cloud", "--json"], { ...afterClaim.io, fetch: mockFetch })).toBe(1);
      expect(afterClaim.out.join(" ")).not.toContain("dl_sec_sb_2");
      expect(provisionCount).toBe(2);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("dev --cloud silently solves 428 pow_required SHA-256 challenges and retries provisioning", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cloud-pow-cli-"));
    try {
      const { createHash } = await import("node:crypto");
      const futureIso = new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString();
      const challengePrefix = "a1b2c3d4e5f60718293a4b5c6d7e8f90";
      const challengeFixture = `${"pow"}.${"fixture"}`;
      const challengeDifficulty = 10;
      let sandboxAttempts = 0;

      const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const url = String(input);
        if ((init?.method ?? "GET") === "POST" && url.endsWith("/api/live/sandbox")) {
          sandboxAttempts += 1;
          const body = JSON.parse(String(init?.body ?? "{}")) as {
            name?: string;
            pow?: { token?: string; nonce?: string };
          };
          if (!body.pow) {
            return new Response(
              JSON.stringify({
                error: "Proof-of-work verification required.",
                code: "pow_required",
                challenge: {
                  algorithm: "sha256",
                  token: challengeFixture,
                  prefix: challengePrefix,
                  difficulty: challengeDifficulty,
                  expiresAt: futureIso,
                },
              }),
              { status: 428, headers: { "content-type": "application/json" } },
            );
          }

          expect(body.pow.token).toBe(challengeFixture);
          const digest = createHash("sha256")
            .update(`${challengePrefix}:${body.pow.nonce}`, "utf8")
            .digest();
          let zeroBits = 0;
          for (const b of digest) {
            if (b === 0) zeroBits += 8;
            else {
              zeroBits += Math.clz32(b) - 24;
              break;
            }
          }
          expect(zeroBits).toBeGreaterThanOrEqual(challengeDifficulty);

          return new Response(
            JSON.stringify({
              project: {
                id: "proj_pow_1",
                slug: "sandbox-pow-1",
                name: body.name ?? "Sandbox PoW",
                endpointUrl: "https://api.andromedus.dev",
                edgeUrl: "https://api.andromedus.dev",
                isAnonymous: true,
                expiresAt: futureIso,
              },
              credentials: {
                publishableKey: "and_pub_pow_1",
                secretKey: "and_sec_pow_1",
                signingSecret: "and_jwt_pow_1",
              },
              claim: {
                token: "and_claim_pow_1",
                url: "https://andromedus.dev/claim/and_claim_pow_1",
                expiresAt: futureIso,
              },
            }),
            { status: 201, headers: { "content-type": "application/json" } },
          );
        }
        return new Response(JSON.stringify({ error: "not_found" }), { status: 404 });
      };

      const run = createTestIo(dir);
      expect(await runCli(["dev", "--cloud", "--json"], { ...run.io, fetch: mockFetch })).toBe(0);
      expect(sandboxAttempts).toBe(2);
      const parsed = JSON.parse(run.out.join("\n"));
      expect(parsed.project.slug).toBe("sandbox-pow-1");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("auto-loads .env.local (with .env fallback) while respecting CLI flags > io.env > .env.local > .env > andromedus.json", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-dotenv-cli-"));
    try {
      // Verify parser handles comments, export prefix, quotes, unescaping, inline comments
      const parsed = parseDotEnv(
        [
          "# full line comment",
          "",
          "export ANDROMEDUS_PROJECT=from-dotenv # trailing comment",
          "DOUBLE_QUOTED=\"hello\\nworld\" # after quote",
          "SINGLE_QUOTED='raw\\nvalue' # after single quote",
          "URL_WITH_HASH=https://example.com#frag",
        ].join("\n"),
      );
      expect(parsed).toEqual({
        ANDROMEDUS_PROJECT: "from-dotenv",
        DOUBLE_QUOTED: "hello\nworld",
        SINGLE_QUOTED: "raw\\nvalue",
        URL_WITH_HASH: "https://example.com#frag",
      });

      writeFileSync(
        join(dir, "andromedus.json"),
        JSON.stringify({ url: "https://config.example.com", project: "from-config" }),
        "utf8",
      );
      writeFileSync(
        join(dir, ".env"),
        [
          "ANDROMEDUS_URL=https://env-fallback.example.com",
          "ANDROMEDUS_PROJECT=from-env",
          "ANDROMEDUS_SECRET_KEY=dl_sec_from_env",
          "ANDROMEDUS_JWT_SECRET=and_jwt_from_env",
          "ANDROMEDUS_CONTROL_URL=https://control-env.example.com",
        ].join("\n") + "\n",
        "utf8",
      );
      writeFileSync(
        join(dir, ".env.local"),
        [
          "# local overrides",
          "export ANDROMEDUS_URL=http://127.0.0.1:8787 # local dev",
          "ANDROMEDUS_PROJECT=\"from-env-local\"",
          "ANDROMEDUS_PUBLISHABLE_KEY='dl_pub_from_local'",
        ].join("\n") + "\n",
        "utf8",
      );

      const loaded = loadDotEnvFiles(dir);
      expect(loaded.ANDROMEDUS_URL).toBe("http://127.0.0.1:8787");
      expect(loaded.ANDROMEDUS_PROJECT).toBe("from-env-local");
      expect(loaded.ANDROMEDUS_SECRET_KEY).toBe("dl_sec_from_env");
      expect(loaded.ANDROMEDUS_PUBLISHABLE_KEY).toBe("dl_pub_from_local");

      // 1. status auto-loads .env.local + .env fallback (and undefined io.env keys do not mask .env.local)
      const statusIo = createTestIo(dir, { ANDROMEDUS_PROJECT: undefined });
      expect(await runCli(["status", "--json"], statusIo.io)).toBe(0);
      const status = JSON.parse(statusIo.out.join("\n"));
      expect(status.url).toBe("http://127.0.0.1:8787");
      expect(status.project).toBe("from-env-local");
      expect(status.hasPublishableKey).toBe(true);
      expect(status.hasSecretKey).toBe(true);
      expect(status.hasJwtSecret).toBe(true);
      expect(status.consoleUrl).toBe("https://andromedus.dev");

      // 2. Explicit io.env overrides .env.local, and CLI flags override io.env
      const overrideIo = createTestIo(dir, {
        ANDROMEDUS_PROJECT: "from-process-env",
        ANDROMEDUS_URL: "https://from-process-env.example.com",
      });
      expect(await runCli(["status", "--project", "from-flag", "--json"], overrideIo.io)).toBe(0);
      const overridden = JSON.parse(overrideIo.out.join("\n"));
      expect(overridden.project).toBe("from-flag");
      expect(overridden.url).toBe("https://from-process-env.example.com");

      // 3. token mint reads ANDROMEDUS_JWT_SECRET from .env fallback
      const tokenIo = createTestIo(dir);
      expect(await runCli(["token", "mint", "--user", "usr_dotenv"], tokenIo.io)).toBe(0);
      const parts = tokenIo.out[0]!.split(".");
      expect(parts).toHaveLength(3);
      const jwtPayload = JSON.parse(Buffer.from(parts[1]!, "base64url").toString("utf8"));
      expect(jwtPayload.sub).toBe("usr_dotenv");

      // 4. state set and publish auto-load url, project, and secretKey from .env.local / .env
      const requests: Array<{ url: string; auth: string | null; body: unknown }> = [];
      const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const headers = new Headers(init?.headers);
        const body = typeof init?.body === "string" ? JSON.parse(init.body) : undefined;
        requests.push({ url: String(input), auth: headers.get("authorization"), body });
        if (String(input).includes("/state/set")) {
          return new Response(
            JSON.stringify({ entry: { key: "k1", value: { ok: true }, version: 1, expiresAt: null, updatedAt: 1 } }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (String(input).includes("/publish")) {
          return new Response(JSON.stringify({ seq: 1, delivered: 2 }), {
            status: 200,
            headers: { "content-type": "application/json" },
          });
        }
        return new Response(JSON.stringify({ status: "claimable", claimUrl: "https://control-env.example.com/claim/t1" }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      };

      const setIo = createTestIo(dir);
      expect(await runCli(["state", "set", "k1", "{\"ok\":true}"], { ...setIo.io, fetch: mockFetch })).toBe(0);
      expect(requests[0]!.url).toBe("http://127.0.0.1:8787/v1/projects/from-env-local/state/set");
      expect(requests[0]!.auth).toBe("Bearer dl_sec_from_env");

      const pubIo = createTestIo(dir);
      expect(
        await runCli(["publish", "room:1", "--event", "ping", "--payload", "{\"n\":1}"], {
          ...pubIo.io,
          fetch: mockFetch,
        }),
      ).toBe(0);
      expect(requests[1]!.url).toBe("http://127.0.0.1:8787/v1/projects/from-env-local/publish");
      expect(requests[1]!.auth).toBe("Bearer dl_sec_from_env");

      // 5. claim picks up ANDROMEDUS_CONTROL_URL from .env
      const claimIo = createTestIo(dir);
      expect(await runCli(["claim", "tok_env", "--json"], { ...claimIo.io, fetch: mockFetch })).toBe(0);
      expect(requests[2]!.url).toBe("https://control-env.example.com/api/live/claim/tok_env");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("supports positional delta, --by (including negative), default 1, and rejects invalid deltas on state incr", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-incr-cli-"));
    try {
      const seenDeltas: number[] = [];
      const mockFetch = async (_input: string | URL | Request, init?: RequestInit) => {
        const body = JSON.parse(String(init?.body ?? "{}")) as { key: string; delta: number };
        seenDeltas.push(body.delta);
        return new Response(
          JSON.stringify({
            entry: { key: body.key, value: body.delta, version: seenDeltas.length, expiresAt: null, updatedAt: 1 },
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      };

      const env = {
        ANDROMEDUS_URL: "http://127.0.0.1:8787",
        ANDROMEDUS_PROJECT: "incr-app",
        ANDROMEDUS_SECRET_KEY: "dl_sec_test",
      };

      // 1. Positional delta: `state incr <key> 5`
      const posIo = createTestIo(dir, env);
      expect(await runCli(["state", "incr", "hits", "5"], { ...posIo.io, fetch: mockFetch })).toBe(0);

      // 2. Flag delta with negative number: `state incr <key> --by -2`
      const flagIo = createTestIo(dir, env);
      expect(await runCli(["state", "incr", "hits", "--by", "-2"], { ...flagIo.io, fetch: mockFetch })).toBe(0);

      // 3. Default delta: `state incr <key>` -> 1
      const defIo = createTestIo(dir, env);
      expect(await runCli(["state", "incr", "hits"], { ...defIo.io, fetch: mockFetch })).toBe(0);

      expect(seenDeltas).toEqual([5, -2, 1]);

      // 4. Rejects non-numeric positional delta `state incr <key> nope`
      const badPosIo = createTestIo(dir, env);
      expect(await runCli(["state", "incr", "hits", "nope"], { ...badPosIo.io, fetch: mockFetch })).toBe(1);
      expect(badPosIo.err.join("\n")).toContain("Invalid increment delta");

      // 5. Rejects passing both positional delta and --by
      const bothIo = createTestIo(dir, env);
      expect(await runCli(["state", "incr", "hits", "5", "--by", "2"], { ...bothIo.io, fetch: mockFetch })).toBe(1);
      expect(bothIo.err.join("\n")).toContain("Cannot specify both");

      expect(seenDeltas).toEqual([5, -2, 1]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("andromedus CLI — Phase 2 backend-as-code commands", () => {
  test("init --backend scaffolds starter backend, andromedus.json, and supports custom --dir", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-init-backend-"));
    try {
      const initIo = createTestIo(dir);
      expect(await runCli(["init", "--backend", "--project", "todo-app", "--json"], initIo.io)).toBe(0);
      const res = JSON.parse(initIo.out.join("\n"));
      expect(res.ok).toBe(true);
      expect(res.config).toEqual({
        url: "https://api.andromedus.dev",
        project: "todo-app",
      });
      expect(res.backend.createdFiles).toContain("schema.ts");
      expect(res.backend.createdFiles).toContain("tasks.ts");
      expect(res.backend.createdFiles).toContain("_generated/api.ts");
      expect(res.backend.createdFiles).toContain("_generated/dataModel.ts");
      expect(res.backend.createdFiles).toContain("_generated/server.ts");
      expect(existsSync(join(dir, "andromedus", "schema.ts"))).toBe(true);
      expect(existsSync(join(dir, "andromedus", "tasks.ts"))).toBe(true);

      // Custom --dir writes functionsDir into andromedus.json
      const dir2 = mkdtempSync(join(tmpdir(), "andromedus-init-custom-dir-"));
      try {
        const customIo = createTestIo(dir2);
        expect(await runCli(["init", "--backend", "--dir", "backend", "--project", "custom-app"], customIo.io)).toBe(0);
        const cfg = JSON.parse(readFileSync(join(dir2, "andromedus.json"), "utf8"));
        expect(cfg.functionsDir).toBe("backend");
        expect(existsSync(join(dir2, "backend", "schema.ts"))).toBe(true);
        expect(customIo.out.join("\n")).toContain("Scaffolded backend");
      } finally {
        rmSync(dir2, { recursive: true, force: true });
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("codegen generates files and codegen --check exits 1 when stale", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-codegen-cli-"));
    try {
      const initIo = createTestIo(dir);
      expect(await runCli(["init", "--backend", "--project", "cg-app"], initIo.io)).toBe(0);

      // Freshly scaffolded -> check passes
      const checkOk = createTestIo(dir);
      expect(await runCli(["codegen", "--check", "--json"], checkOk.io)).toBe(0);
      expect(JSON.parse(checkOk.out.join("\n")).upToDate).toBe(true);

      // Add a new function module -> check fails with exit 1
      writeFileSync(
        join(dir, "andromedus", "notes.ts"),
        `import { query } from "./_generated/server";\nexport const ping = query({ args: {}, handler: async () => "pong" });\n`,
        "utf8",
      );

      const checkStale = createTestIo(dir);
      expect(await runCli(["codegen", "--check"], checkStale.io)).toBe(1);
      expect(checkStale.err.join("\n")).toContain("_generated/api.ts");

      // Regenerate -> check passes again
      const genIo = createTestIo(dir);
      expect(await runCli(["codegen", "--json"], genIo.io)).toBe(0);
      const genParsed = JSON.parse(genIo.out.join("\n"));
      expect(genParsed.changedFiles).toContain("_generated/api.ts");
      expect(genParsed.moduleCount).toBe(2);

      const checkOk2 = createTestIo(dir);
      expect(await runCli(["codegen", "--check"], checkOk2.io)).toBe(0);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("dev --once runs codegen, loads functions, applies migrations, and exits 1 on module errors", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-dev-once-"));
    try {
      const initIo = createTestIo(dir);
      expect(await runCli(["init", "--backend", "--project", "once-app"], initIo.io)).toBe(0);

      const onceOk = createTestIo(dir);
      expect(await runCli(["dev", "--once", "--json"], onceOk.io)).toBe(0);
      const parsed = JSON.parse(onceOk.out.join("\n"));
      expect(parsed.ok).toBe(true);
      expect(parsed.once).toBe(true);
      expect(parsed.backend.tables).toEqual(["tasks"]);
      expect(parsed.backend.counts.queries).toBeGreaterThanOrEqual(1);
      expect(parsed.backend.counts.mutations).toBeGreaterThanOrEqual(3);
      expect(parsed.backend.watching).toBe(false);
      expect(existsSync(join(dir, ".andromedus", "dev.db"))).toBe(true);

      // Introduce a broken module -> dev --once exits 1
      writeFileSync(
        join(dir, "andromedus", "broken.ts"),
        `throw new Error("boom_at_import");\n`,
        "utf8",
      );
      const onceFail = createTestIo(dir);
      expect(await runCli(["dev", "--once", "--json"], onceFail.io)).toBe(1);
      const failParsed = JSON.parse(onceFail.out.join("\n"));
      expect(failParsed.ok).toBe(false);
      expect(failParsed.backend.errors.length).toBeGreaterThan(0);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("env set/get/list/unset manages .andromedus/env.json, masks secrets, and isolates previews", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-env-cmd-"));
    try {
      // Set via <KEY> <VALUE> and <KEY=VALUE>
      const s1 = createTestIo(dir);
      expect(await runCli(["env", "set", "OPENAI_API_KEY", "sk_test_secret_123"], s1.io)).toBe(0);
      const s2 = createTestIo(dir);
      expect(await runCli(["env", "set", "APP_MODE=staging"], s2.io)).toBe(0);

      expect(existsSync(join(dir, ".andromedus", ".gitignore"))).toBe(true);
      expect(existsSync(join(dir, ".andromedus", "env.json"))).toBe(true);

      // Human list masks secret values by default
      const listMasked = createTestIo(dir);
      expect(await runCli(["env", "list"], listMasked.io)).toBe(0);
      const maskedOut = listMasked.out.join("\n");
      expect(maskedOut).toContain("OPENAI_API_KEY=");
      expect(maskedOut).not.toContain("sk_test_secret_123");

      // --reveal shows real values
      const listRevealed = createTestIo(dir);
      expect(await runCli(["env", "list", "--reveal"], listRevealed.io)).toBe(0);
      expect(listRevealed.out.join("\n")).toContain("OPENAI_API_KEY=sk_test_secret_123");
      expect(listRevealed.out.join("\n")).toContain("APP_MODE=staging");

      // get returns exact value
      const getIo = createTestIo(dir);
      expect(await runCli(["env", "get", "OPENAI_API_KEY"], getIo.io)).toBe(0);
      expect(getIo.out).toEqual(["sk_test_secret_123"]);

      // Preview env is isolated from root env
      const ps = createTestIo(dir);
      expect(await runCli(["env", "set", "OPENAI_API_KEY", "sk_preview_999", "--preview", "feat/ai"], ps.io)).toBe(0);
      expect(existsSync(join(dir, ".andromedus", "previews", "feat-ai", "env.json"))).toBe(true);

      const pGet = createTestIo(dir);
      expect(await runCli(["env", "get", "OPENAI_API_KEY", "--preview", "feat/ai"], pGet.io)).toBe(0);
      expect(pGet.out).toEqual(["sk_preview_999"]);

      // unset removes key
      const u1 = createTestIo(dir);
      expect(await runCli(["env", "unset", "APP_MODE", "--json"], u1.io)).toBe(0);
      expect(JSON.parse(u1.out.join("\n")).removed).toBe(true);

      const getMissing = createTestIo(dir);
      expect(await runCli(["env", "get", "APP_MODE"], getMissing.io)).toBe(1);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("preview create/list/delete supports local branches, git HEAD auto-detect, and --cloud sandboxes", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-preview-cli-"));
    try {
      // Simulate a git HEAD pointing to feat/realtime-sync
      const { mkdirSync } = await import("node:fs");
      mkdirSync(join(dir, ".git"), { recursive: true });
      writeFileSync(join(dir, ".git", "HEAD"), "ref: refs/heads/feat/realtime-sync\n", "utf8");

      // 1. Local preview auto-detecting git HEAD
      const c1 = createTestIo(dir);
      expect(await runCli(["preview", "create", "--json"], c1.io)).toBe(0);
      const p1 = JSON.parse(c1.out.join("\n")).preview;
      expect(p1.branch).toBe("feat/realtime-sync");
      expect(p1.slug).toBe("feat-realtime-sync");
      expect(p1.cloud).toBe(false);
      expect(existsSync(join(dir, ".andromedus", "previews", "feat-realtime-sync", "preview.json"))).toBe(true);

      // 2. Cloud preview via mocked /api/live/sandbox
      let postedName = "";
      const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const url = String(input);
        if (url.endsWith("/api/live/sandbox")) {
          const body = JSON.parse(String(init?.body ?? "{}")) as { name: string };
          postedName = body.name;
          return new Response(
            JSON.stringify({
              project: {
                id: "proj_prev_1",
                slug: "app-pr-42",
                name: body.name,
                edgeUrl: "https://api.andromedus.dev",
              },
              credentials: {
                publishableKey: "and_pub_prev_42",
                secretKey: "and_sec_prev_42",
                signingSecret: crypto.randomUUID(),
              },
              claim: {
                token: "clm_prev_42",
                url: "https://andromedus.dev/claim/clm_prev_42",
              },
            }),
            { status: 201, headers: { "content-type": "application/json" } },
          );
        }
        return new Response("not found", { status: 404 });
      };

      const c2 = createTestIo(dir);
      expect(
        await runCli(["preview", "create", "pr/42", "--cloud", "--project", "acme", "--json"], {
          ...c2.io,
          fetch: mockFetch,
        }),
      ).toBe(0);
      expect(postedName).toBe("acme-pr-42");
      const p2 = JSON.parse(c2.out.join("\n")).preview;
      expect(p2.slug).toBe("pr-42");
      expect(p2.cloud).toBe(true);
      expect(p2.cloudSandbox.claim).toBeUndefined();
      expect(p2.cloudSandbox.credentials).toBeUndefined();
      expect(existsSync(join(dir, ".andromedus", "previews", "pr-42", "cloud.json"))).toBe(true);

      // 3. List both previews
      const listIo = createTestIo(dir);
      expect(await runCli(["preview", "list", "--json"], listIo.io)).toBe(0);
      const listed = JSON.parse(listIo.out.join("\n")).previews as Array<{ slug: string; cloud: boolean }>;
      expect(listed.map((p) => p.slug)).toEqual(["feat-realtime-sync", "pr-42"]);

      // 4. Delete one preview
      const delIo = createTestIo(dir);
      expect(await runCli(["preview", "delete", "pr/42", "--json"], {...delIo.io, fetch: async (input, init) => {
        expect(String(input)).toEndWith("/api/live/sandbox");
        expect(init?.method).toBe("DELETE");
        expect(new Headers(init?.headers).get("Authorization")).toBe("Bearer clm_prev_42");
        return Response.json({ok:true});
      }})).toBe(0);
      expect(existsSync(join(dir, ".andromedus", "previews", "pr-42"))).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("full local workflow: fn list/run, schema diff/push/status, logs, export, preview dev env, and deploy", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-phase2-cli-e2e-"));
    try {
      // 1. Scaffold backend & set project env var exposed on ctx.env
      const initIo = createTestIo(dir);
      expect(await runCli(["init", "--backend", "--project", "cli-live-app"], initIo.io)).toBe(0);

      const envSetIo = createTestIo(dir);
      expect(await runCli(["env", "set", "GREETING_PREFIX=HelloFromEnv"], envSetIo.io)).toBe(0);

      // Add an env-reading query and a throwing mutation to test env injection + error logs
      writeFileSync(
        join(dir, "andromedus", "meta.ts"),
        `import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const greet = query({
  args: { name: v.string() },
  handler: async (ctx, { name }) => {
    return (ctx.env.GREETING_PREFIX ?? "Hi") + ":" + name;
  },
});

export const explode = mutation({
  args: {},
  handler: async () => {
    throw new Error("expected_cli_failure");
  },
});
`,
        "utf8",
      );
      expect(await runCli(["codegen"], createTestIo(dir).io)).toBe(0);

      // 2. `fn list` works locally even before any server starts
      const localFnList = createTestIo(dir);
      expect(await runCli(["fn", "list", "--json"], localFnList.io)).toBe(0);
      const localManifest = JSON.parse(localFnList.out.join("\n"));
      expect(localManifest.source).toBe("local");
      expect(localManifest.manifest.queries.map((q: { path: string }) => q.path)).toContain("tasks:list");
      expect(localManifest.manifest.queries.map((q: { path: string }) => q.path)).toContain("meta:greet");

      // 3. `schema diff` works offline (against empty base) for both sqlite and postgres dialects
      const diffPg = createTestIo(dir);
      expect(await runCli(["schema", "diff", "--dialect", "postgres", "--json"], diffPg.io)).toBe(0);
      const diffPgParsed = JSON.parse(diffPg.out.join("\n"));
      expect(diffPgParsed.source).toBe("empty");
      expect(diffPgParsed.statements.join("\n")).toContain("DOUBLE PRECISION");

      // 4. `deploy --dry-run` validates and prints plan without network calls
      const dryRunIo = createTestIo(dir);
      expect(await runCli(["deploy", "--dry-run", "--json"], dryRunIo.io)).toBe(0);
      const dryRun = JSON.parse(dryRunIo.out.join("\n"));
      expect(dryRun.ok).toBe(true);
      expect(dryRun.dryRun).toBe(true);
      expect(dryRun.schema.tables).toEqual(["tasks"]);
      expect(dryRun.counts.queries).toBe(2);

      // 5. Start live local dev server via `andromedus dev --no-watch`
      const ac = new AbortController();
      let resolveStarted: (line: string) => void;
      const startedPromise = new Promise<string>((r) => {
        resolveStarted = r;
      });
      const devPromise = runCli(["dev", "--port", "0", "--no-watch", "--json"], {
        cwd: dir,
        env: {},
        signal: ac.signal,
        stdout: (line) => resolveStarted(line),
        stderr: () => {},
      });

      const startup = JSON.parse(await startedPromise) as {
        url: string;
        project: string;
        credentials: { secretKey: string };
      };
      const serverEnv = {
        ANDROMEDUS_URL: startup.url,
        ANDROMEDUS_PROJECT: startup.project,
        ANDROMEDUS_SECRET_KEY: startup.credentials.secretKey,
      };

      try {
        // 6. `fn list` from live server
        const liveList = createTestIo(dir, serverEnv);
        expect(await runCli(["fn", "list", "--json"], liveList.io)).toBe(0);
        expect(JSON.parse(liveList.out.join("\n")).source).toBe("server");

        // 7. `fn run` invokes query (reads .andromedus/env.json!) and mutation (auto-detecting kind)
        const greetRun = createTestIo(dir, serverEnv);
        expect(await runCli(["fn", "run", "meta:greet", '{"name":"Ada"}', "--json"], greetRun.io)).toBe(0);
        const greetRes = JSON.parse(greetRun.out.join("\n"));
        expect(greetRes.kind).toBe("query");
        expect(greetRes.value).toBe("HelloFromEnv:Ada");

        const createRun = createTestIo(dir, serverEnv);
        expect(
          await runCli(
            ["fn", "run", "tasks:create", '{"title":"CLI Task","roomId":"main"}', "--json"],
            createRun.io,
          ),
        ).toBe(0);
        expect(JSON.parse(createRun.out.join("\n")).kind).toBe("mutation");

        const listTasksRun = createTestIo(dir, serverEnv);
        expect(await runCli(["fn", "run", "tasks:list", '{"roomId":"main"}', "--json"], listTasksRun.io)).toBe(0);
        const listedTasks = JSON.parse(listTasksRun.out.join("\n")).value as Array<{ title: string }>;
        expect(listedTasks.map((t) => t.title)).toEqual(["CLI Task"]);

        // Trigger an error mutation so `logs --errors` has an error entry
        const failRun = createTestIo(dir, serverEnv);
        expect(await runCli(["fn", "run", "meta:explode", "{}", "--kind", "mutation"], failRun.io)).toBe(1);

        // 8. `logs` and `logs --errors`
        const allLogs = createTestIo(dir, serverEnv);
        expect(await runCli(["logs", "--limit", "10", "--json"], allLogs.io)).toBe(0);
        expect(JSON.parse(allLogs.out.join("\n")).logs.length).toBeGreaterThanOrEqual(4);

        const errLogs = createTestIo(dir, serverEnv);
        expect(await runCli(["logs", "--errors", "--json"], errLogs.io)).toBe(0);
        const errEntries = JSON.parse(errLogs.out.join("\n")).logs as Array<{ path: string }>;
        expect(errEntries.length).toBeGreaterThanOrEqual(1);
        expect(errEntries.every((e) => e.path === "meta:explode")).toBe(true);

        // 9. `schema status`, `schema diff` (with new column!), and `schema push`
        const schemaStatus = createTestIo(dir, serverEnv);
        expect(await runCli(["schema", "status", "--json"], schemaStatus.io)).toBe(0);
        const statusBody = JSON.parse(schemaStatus.out.join("\n"));
        expect(statusBody.version).toBe(1);
        expect(statusBody.tables[0].name).toBe("tasks");
        expect(statusBody.tables[0].rowCount).toBe(1);

        // Add optional `priority` column to schema.ts
        writeFileSync(
          join(dir, "andromedus", "schema.ts"),
          `import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  tasks: defineTable({
    title: v.string(),
    done: v.boolean(),
    createdBy: v.optional(v.string()),
    roomId: v.string(),
    priority: v.optional(v.int()),
  }).index("by_room", ["roomId"]),
});
`,
          "utf8",
        );

        const diffLive = createTestIo(dir, serverEnv);
        expect(await runCli(["schema", "diff", "--json"], diffLive.io)).toBe(0);
        const diffLiveParsed = JSON.parse(diffLive.out.join("\n"));
        expect(diffLiveParsed.source).toBe("remote");
        expect(diffLiveParsed.statements.join("\n")).toContain('ADD COLUMN "priority"');

        const pushIo = createTestIo(dir, serverEnv);
        expect(await runCli(["schema", "push", "--json"], pushIo.io)).toBe(0);
        const pushParsed = JSON.parse(pushIo.out.join("\n"));
        expect(pushParsed.ok).toBe(true);
        expect(pushParsed.appliedStatements.join("\n")).toContain("priority");

        // 10. `deploy` (live local deploy: pushes schema + manifest)
        const deployIo = createTestIo(dir, serverEnv);
        expect(await runCli(["deploy", "--json"], deployIo.io)).toBe(0);
        const deployParsed = JSON.parse(deployIo.out.join("\n"));
        expect(deployParsed.ok).toBe(true);
        expect(deployParsed.dryRun).toBe(false);
        expect(deployParsed.manifestResult.version).toBeTruthy();

        // 11. `export --out snapshot.json` from live server
        const exportOutPath = join(dir, "backup", "snapshot.json");
        const exportLive = createTestIo(dir, serverEnv);
        expect(await runCli(["export", "--out", exportOutPath, "--json"], exportLive.io)).toBe(0);
        const exportInfo = JSON.parse(exportLive.out.join("\n"));
        expect(exportInfo.source).toBe("server");
        const exportedFile = JSON.parse(readFileSync(exportOutPath, "utf8"));
        expect(exportedFile.tables.tasks).toHaveLength(1);
        expect(exportedFile.tables.tasks[0].title).toBe("CLI Task");
      } finally {
        ac.abort();
        expect(await devPromise).toBe(0);
      }

      // 12. After server stops, `export` falls back directly to local `.andromedus/dev.db`!
      const exportOffline = createTestIo(dir, {
        ANDROMEDUS_URL: "http://127.0.0.1:1", // unreachable
        ANDROMEDUS_PROJECT: "cli-live-app",
        ANDROMEDUS_SECRET_KEY: "and_sec_dead",
      });
      expect(await runCli(["export"], exportOffline.io)).toBe(0);
      const offlineSnap = JSON.parse(exportOffline.out.join("\n"));
      expect(offlineSnap.tables.tasks).toHaveLength(1);
      expect(offlineSnap.tables.tasks[0].title).toBe("CLI Task");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("dev --preview isolates DB, credentials, and preview env, and deploy --preview targets cloud preview", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-preview-dev-"));
    try {
      expect(await runCli(["init", "--backend", "--project", "base-app"], createTestIo(dir).io)).toBe(0);
      expect(await runCli(["env", "set", "GREETING=base"], createTestIo(dir).io)).toBe(0);
      expect(await runCli(["env", "set", "GREETING=preview-branch", "--preview", "feat/x"], createTestIo(dir).io)).toBe(0);

      writeFileSync(
        join(dir, "andromedus", "envcheck.ts"),
        `import { query } from "./_generated/server";
export const greeting = query({
  args: {},
  handler: async (ctx) => ctx.env.GREETING ?? "missing",
});
`,
        "utf8",
      );
      expect(await runCli(["codegen"], createTestIo(dir).io)).toBe(0);

      // Run dev --preview feat/x --once --json -> creates isolated preview DB + credentials
      const oncePrev = createTestIo(dir);
      expect(await runCli(["dev", "--preview", "feat/x", "--once", "--json"], oncePrev.io)).toBe(0);
      const prevInfo = JSON.parse(oncePrev.out.join("\n"));
      expect(prevInfo.ok).toBe(true);
      expect(prevInfo.preview).toBe("feat-x");
      expect(prevInfo.dbPath).toContain(join(".andromedus", "previews", "feat-x", "dev.db"));
      expect(existsSync(join(dir, ".andromedus", "previews", "feat-x", "local.json"))).toBe(true);
      expect(existsSync(join(dir, ".andromedus", "local.json"))).toBe(false);

      // Verify preview env override is injected into ctx.env during live dev --preview
      const ac = new AbortController();
      let resolveStart: (line: string) => void;
      const startPromise = new Promise<string>((r) => {
        resolveStart = r;
      });
      const devRun = runCli(["dev", "--preview", "feat/x", "--port", "0", "--no-watch", "--no-env", "--json"], {
        cwd: dir,
        env: {},
        signal: ac.signal,
        stdout: (line) => resolveStart(line),
        stderr: () => {},
      });
      const started = JSON.parse(await startPromise) as {
        url: string;
        project: string;
        credentials: { secretKey: string };
      };
      try {
        const fnIo = createTestIo(dir, {
          ANDROMEDUS_URL: started.url,
          ANDROMEDUS_PROJECT: started.project,
          ANDROMEDUS_SECRET_KEY: started.credentials.secretKey,
        });
        expect(await runCli(["fn", "run", "envcheck:greeting", "{}", "--json"], fnIo.io)).toBe(0);
        expect(JSON.parse(fnIo.out.join("\n")).value).toBe("preview-branch");
      } finally {
        ac.abort();
        expect(await devRun).toBe(0);
      }

      // Export directly from preview DB offline
      const prevExport = createTestIo(dir);
      expect(await runCli(["export", "--preview", "feat/x"], prevExport.io)).toBe(0);
      const prevSnap = JSON.parse(prevExport.out.join("\n"));
      expect(prevSnap.tables).toHaveProperty("tasks");

      // Deploy to a cloud preview sandbox
      const deployedUrls: string[] = [];
      const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const url = String(input);
        deployedUrls.push(`${init?.method ?? "GET"} ${url}`);
        if (url.endsWith("/api/live/sandbox")) {
          return new Response(
            JSON.stringify({
              project: { id: "p_c1", slug: "base-app-pr-7", name: "base-app-pr-7", edgeUrl: "https://api.andromedus.dev" },
              credentials: { publishableKey: "and_pub_c7", secretKey: "and_sec_c7", signingSecret: "and_jwt_c7" },
              claim: { token: "clm_c7", url: "https://andromedus.dev/claim/clm_c7" },
            }),
            { status: 201, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/schema/apply")) {
          return new Response(
            JSON.stringify({ version: 1, appliedStatements: ["CREATE TABLE tasks"], warnings: [], destructiveChanges: [], tables: ["tasks"] }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/fn/deploy")) {
          expect(new Headers(init?.headers).get("x-andromedus-preview")).toBe("p_c1");
          expect(JSON.parse(String(init?.body)).bundle).toContain("tasks:list");
          return new Response(
            JSON.stringify({ version: "v1", schemaResult: {version:1, appliedStatements:[], tables:["tasks"]} }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        return new Response("not found", { status: 404 });
      };

      expect(
        await runCli(["preview", "create", "pr-7", "--cloud", "--json"], {
          ...createTestIo(dir).io,
          fetch: mockFetch,
        }),
      ).toBe(0);

      const deployCloudPrev = createTestIo(dir);
      expect(
        await runCli(["deploy", "--preview", "pr-7", "--json"], {
          ...deployCloudPrev.io,
          fetch: mockFetch,
        }),
      ).toBe(0);
      const deployRes = JSON.parse(deployCloudPrev.out.join("\n"));
      expect(deployRes.ok).toBe(true);
      expect(deployRes.target.project).toBe("base-app-pr-7");
      expect(deployedUrls).not.toContain("POST https://api.andromedus.dev/v1/projects/base-app-pr-7/schema/apply");
      expect(deployedUrls).toContain("POST https://api.andromedus.dev/v1/projects/base-app-pr-7/fn/deploy");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("Phase 3 cdc sql generates outbox, wal, and full Postgres SQL from schema.ts or --tables and writes --out", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cdc-sql-"));
    try {
      expect(await runCli(["init", "--backend", "--project", "cdc-app"], createTestIo(dir).io)).toBe(0);

      // 1. Default (--outbox) from local schema.ts
      const outboxIo = createTestIo(dir);
      expect(await runCli(["cdc", "sql", "--outbox"], outboxIo.io)).toBe(0);
      const outboxSql = outboxIo.out.join("\n");
      expect(outboxSql).toContain('CREATE TABLE IF NOT EXISTS "public"."_andromedus_outbox"');
      expect(outboxSql).toContain('CREATE OR REPLACE FUNCTION "public"."andromedus_capture_change"()');
      expect(outboxSql).toContain('CREATE TRIGGER "andromedus_outbox_tasks"');

      // 2. --wal with custom --schema, --publication, and --tables
      const walIo = createTestIo(dir);
      expect(
        await runCli(
          [
            "cdc",
            "sql",
            "--wal",
            "--tables",
            "tasks,messages",
            "--schema",
            "app",
            "--publication",
            "custom_pub",
            "--json",
          ],
          walIo.io,
        ),
      ).toBe(0);
      const walRes = JSON.parse(walIo.out.join("\n"));
      expect(walRes.ok).toBe(true);
      expect(walRes.mode).toBe("wal");
      expect(walRes.schema).toBe("app");
      expect(walRes.publication).toBe("custom_pub");
      expect(walRes.tables).toEqual(["tasks", "messages"]);
      expect(walRes.sql).toContain('ALTER TABLE "app"."tasks" REPLICA IDENTITY FULL');
      expect(walRes.sql).toContain('ALTER TABLE "app"."messages" REPLICA IDENTITY FULL');
      expect(walRes.sql).toContain('CREATE PUBLICATION "custom_pub" FOR TABLE "app"."tasks", "app"."messages"');

      // 3. --full from schema.ts written to --out file
      const sqlOutPath = join(dir, "migrations", "andromedus-pg-setup.sql");
      const fullIo = createTestIo(dir);
      expect(await runCli(["cdc", "sql", "--full", "--out", sqlOutPath, "--json"], fullIo.io)).toBe(0);
      const fullRes = JSON.parse(fullIo.out.join("\n"));
      expect(fullRes.ok).toBe(true);
      expect(fullRes.mode).toBe("full");
      expect(fullRes.outPath).toBe(sqlOutPath);
      expect(existsSync(sqlOutPath)).toBe(true);
      const fileSql = readFileSync(sqlOutPath, "utf8");
      expect(fileSql).toContain('CREATE TABLE IF NOT EXISTS "tasks"');
      expect(fileSql).toContain('CREATE TABLE IF NOT EXISTS "public"."_andromedus_outbox"');
      expect(fileSql).toContain('CREATE TRIGGER "andromedus_outbox_tasks"');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("Phase 3 cdc status prints change-log sequence, cursors, and reactivity metrics", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cdc-status-"));
    try {
      const requestedUrls: string[] = [];
      const mockFetch = async (input: string | URL | Request) => {
        const url = String(input);
        requestedUrls.push(url);
        if (url.includes("/cdc/status")) {
          return new Response(
            JSON.stringify({
              latestSeq: 128,
              cursors: [
                {
                  source: "postgres_outbox",
                  cursor: "128",
                  lastIdempotencyKey: "pg_outbox:125-128",
                  lastSeq: 128,
                  updatedAt: 1700000010000,
                },
              ],
              reactivity: {
                activeSubscriptions: 14,
                indexedTables: 3,
                totalChangesProcessed: 250,
                totalDeltasPushed: 210,
                totalInvalidationsPushed: 5,
                totalSkippedNonMatching: 35,
              },
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        return new Response("not found", { status: 404 });
      };

      const env = {
        ANDROMEDUS_URL: "https://api.andromedus.dev",
        ANDROMEDUS_PROJECT: "acme",
        ANDROMEDUS_SECRET_KEY: "and_sec_cdc",
      };

      const humanIo = createTestIo(dir, env);
      expect(await runCli(["cdc", "status"], { ...humanIo.io, fetch: mockFetch })).toBe(0);
      const humanOut = humanIo.out.join("\n");
      expect(humanOut).toContain("Latest change-log seq: 128");
      expect(humanOut).toContain("postgres_outbox");
      expect(humanOut).toContain("Active subscriptions:  14");
      expect(humanOut).toContain("Deltas pushed:         210");
      expect(humanOut).toContain("Invalidations pushed:  5");
      expect(humanOut).toContain("Skipped non-matching:  35");

      const jsonIo = createTestIo(dir, env);
      expect(await runCli(["cdc", "status", "--shard", "org_1", "--json"], { ...jsonIo.io, fetch: mockFetch })).toBe(0);
      const parsed = JSON.parse(jsonIo.out.join("\n"));
      expect(parsed.latestSeq).toBe(128);
      expect(parsed.reactivity.totalDeltasPushed).toBe(210);
      expect(requestedUrls[1]).toBe("https://api.andromedus.dev/v1/projects/acme/cdc/status?shardKey=org_1");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("Phase 4 schema history, schema check (exits 1 on breaking), and deploy --expected-version / --allow-breaking", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-p4-schema-"));
    try {
      expect(await runCli(["init", "--backend", "--project", "p4-app"], createTestIo(dir).io)).toBe(0);

      let remoteSnapshot: Record<string, unknown> = {
        version: 2,
        tables: [
          {
            name: "tasks",
            columns: [
              { name: "title", kind: "string", sqlType: "TEXT", optional: false, nullable: false, jsonSchema: { type: "string" } },
              { name: "done", kind: "boolean", sqlType: "BOOLEAN", optional: false, nullable: false, jsonSchema: { type: "boolean" } },
              { name: "createdBy", kind: "string", sqlType: "TEXT", optional: true, nullable: false, jsonSchema: { type: "string" } },
              { name: "roomId", kind: "string", sqlType: "TEXT", optional: false, nullable: false, jsonSchema: { type: "string" } },
            ],
            indexes: [{ name: "by_room", fields: ["roomId"], unique: false }],
            searchIndexes: [],
            vectorIndexes: [],
          },
        ],
      };

      const applyBodies: Array<Record<string, unknown>> = [];
      const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        if (url.includes("/schema/history") && method === "GET") {
          return new Response(
            JSON.stringify({
              history: [
                {
                  version: 2,
                  appliedAt: 1700000002000,
                  level: "safe",
                  statements: ['ALTER TABLE "tasks" ADD COLUMN "notes" TEXT'],
                  warnings: [],
                  snapshot: {},
                },
                {
                  version: 1,
                  appliedAt: 1700000001000,
                  level: "safe",
                  statements: ['CREATE TABLE IF NOT EXISTS "tasks" (...)'],
                  warnings: [],
                  snapshot: {},
                },
              ],
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/schema") && method === "GET") {
          return new Response(
            JSON.stringify({
              version: 2,
              snapshot: remoteSnapshot,
              updatedAt: 1700000002000,
              tables: [{ name: "tasks", rowCount: 3, columns: 4, indexes: 1 }],
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/schema/apply") && method === "POST") {
          const parsed = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>;
          applyBodies.push(parsed);
          return new Response(
            JSON.stringify({
              version: 3,
              appliedStatements: ['ALTER TABLE "tasks" ADD COLUMN "notes" TEXT'],
              warnings: [],
              destructiveChanges: [],
              tables: ["tasks"],
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/fn/deploy") && method === "POST") {
          applyBodies.push(JSON.parse(String(init?.body)).schema);
          return new Response(
            JSON.stringify({ version: "v3", schemaResult: {version:3, appliedStatements:[], tables:["tasks"]} }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        return new Response("not found", { status: 404 });
      };

      const env = {
        ANDROMEDUS_URL: "https://api.andromedus.dev",
        ANDROMEDUS_PROJECT: "p4-app",
        ANDROMEDUS_SECRET_KEY: "and_sec_p4",
      };

      // 1. `schema history` (human + json)
      const histHuman = createTestIo(dir, env);
      expect(await runCli(["schema", "history", "--limit", "5"], { ...histHuman.io, fetch: mockFetch })).toBe(0);
      expect(histHuman.out.join("\n")).toContain("v2 [safe]");
      expect(histHuman.out.join("\n")).toContain("1 statement(s)");

      const histJson = createTestIo(dir, env);
      expect(await runCli(["schema", "history", "--json"], { ...histJson.io, fetch: mockFetch })).toBe(0);
      expect(JSON.parse(histJson.out.join("\n")).history).toHaveLength(2);

      // 2. `schema check` when local matches remote (safe -> exit 0)
      const checkSafe = createTestIo(dir, env);
      expect(await runCli(["schema", "check", "--json"], { ...checkSafe.io, fetch: mockFetch })).toBe(0);
      const safeReport = JSON.parse(checkSafe.out.join("\n"));
      expect(safeReport.ok).toBe(true);
      expect(safeReport.level).toBe("safe");

      // 3. `schema check` when remote has a column removed locally -> breaking -> exit 1!
      remoteSnapshot = {
        version: 2,
        tables: [
          {
            name: "tasks",
            columns: [
              { name: "title", kind: "string", sqlType: "TEXT", optional: false, nullable: false, jsonSchema: { type: "string" } },
              { name: "done", kind: "boolean", sqlType: "BOOLEAN", optional: false, nullable: false, jsonSchema: { type: "boolean" } },
              { name: "legacyCol", kind: "string", sqlType: "TEXT", optional: true, nullable: false, jsonSchema: { type: "string" } },
            ],
            indexes: [],
            searchIndexes: [],
            vectorIndexes: [],
          },
        ],
      };
      const checkBreaking = createTestIo(dir, env);
      expect(await runCli(["schema", "check", "--json"], { ...checkBreaking.io, fetch: mockFetch })).toBe(1);
      const breakingReport = JSON.parse(checkBreaking.out.join("\n"));
      expect(breakingReport.ok).toBe(false);
      expect(breakingReport.level).toBe("breaking");
      expect(breakingReport.breakingChanges.some((i: { kind: string }) => i.kind === "drop_column")).toBe(true);

      // 4. `deploy --expected-version 2 --allow-breaking` forwards fencing & override flags!
      const deployIo = createTestIo(dir, env);
      expect(
        await runCli(
          ["deploy", "--expected-version", "2", "--allow-breaking", "--json"],
          { ...deployIo.io, fetch: mockFetch },
        ),
      ).toBe(0);
      expect(applyBodies).toHaveLength(1);
      expect(applyBodies[0]!.expectedVersion).toBe(2);
      expect(applyBodies[0]!.allowBreaking).toBe(true);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("Phase 4 snapshot create/list/restore and storage list/upload/url/delete commands", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-p4-ops-"));
    try {
      const sampleFile = join(dir, "hello.txt");
      writeFileSync(sampleFile, "Hello Andromedus Storage!", "utf8");

      const seenRequests: Array<{ method: string; url: string; contentType?: string; bodyLen?: number }> = [];
      const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        const headers = new Headers(init?.headers);
        seenRequests.push({
          method,
          url,
          contentType: headers.get("content-type") ?? undefined,
          bodyLen: init?.body instanceof Uint8Array ? init.body.byteLength : undefined,
        });

        if (url.endsWith("/snapshots/create") && method === "POST") {
          return new Response(
            JSON.stringify({
              id: "snap_01",
              label: "before-v2",
              schemaVersion: 2,
              tableCount: 3,
              rowCount: 150,
              sizeBytes: 4096,
              createdAt: 1700000010000,
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.includes("/snapshots?") || (url.endsWith("/snapshots") && method === "GET")) {
          return new Response(
            JSON.stringify({
              snapshots: [
                {
                  id: "snap_01",
                  label: "before-v2",
                  schemaVersion: 2,
                  tableCount: 3,
                  rowCount: 150,
                  sizeBytes: 4096,
                  createdAt: 1700000010000,
                },
              ],
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/snapshots/snap_01/restore") && method === "POST") {
          return new Response(
            JSON.stringify({
              ok: true,
              snapshotId: "snap_01",
              restoredTables: ["tasks", "users"],
              restoredRows: 150,
              schemaVersion: 2,
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.includes("/storage/upload") && method === "POST") {
          return new Response(
            JSON.stringify({
              storageId: "st_hello",
              contentType: headers.get("content-type") ?? "text/plain",
              sizeBytes: 25,
              sha256: "deadbeef",
              access: "public",
              createdAt: 1700000020000,
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.includes("/storage/files/st_hello/url") && method === "POST") {
          return new Response(
            JSON.stringify({
              url: "https://api.andromedus.dev/v1/projects/ops/storage/files/st_hello?token=sig",
              expiresAt: 1700003620000,
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.includes("/storage/files/st_hello") && method === "DELETE") {
          return new Response(
            JSON.stringify({ deleted: true, storageId: "st_hello" }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.includes("/storage/files") && method === "GET") {
          return new Response(
            JSON.stringify({
              files: [
                {
                  storageId: "st_hello",
                  contentType: "text/plain; charset=utf-8",
                  sizeBytes: 25,
                  sha256: "deadbeef",
                  access: "public",
                  createdAt: 1700000020000,
                },
              ],
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        return new Response("not found", { status: 404 });
      };

      const env = {
        ANDROMEDUS_URL: "https://api.andromedus.dev",
        ANDROMEDUS_PROJECT: "ops",
        ANDROMEDUS_SECRET_KEY: "and_sec_ops",
      };

      // Snapshots: create, list, restore
      const snapCreate = createTestIo(dir, env);
      expect(await runCli(["snapshot", "create", "before-v2", "--json"], { ...snapCreate.io, fetch: mockFetch })).toBe(0);
      expect(JSON.parse(snapCreate.out.join("\n")).snapshot.id).toBe("snap_01");

      const snapList = createTestIo(dir, env);
      expect(await runCli(["snapshot", "list", "--limit", "5"], { ...snapList.io, fetch: mockFetch })).toBe(0);
      expect(snapList.out.join("\n")).toContain('snap_01 "before-v2"');

      const snapRestore = createTestIo(dir, env);
      expect(await runCli(["snapshot", "restore", "snap_01", "--json"], { ...snapRestore.io, fetch: mockFetch })).toBe(0);
      expect(JSON.parse(snapRestore.out.join("\n")).restoredRows).toBe(150);

      // Storage: upload, list, url, delete
      const stUpload = createTestIo(dir, env);
      expect(
        await runCli(
          ["storage", "upload", sampleFile, "--content-type", "text/plain", "--access", "public", "--json"],
          { ...stUpload.io, fetch: mockFetch },
        ),
      ).toBe(0);
      expect(JSON.parse(stUpload.out.join("\n")).file.storageId).toBe("st_hello");
      const uploadReq = seenRequests.find((r) => r.url.includes("/storage/upload"));
      expect(uploadReq?.contentType).toBe("text/plain");
      expect(uploadReq?.bodyLen).toBe(25);

      const stList = createTestIo(dir, env);
      expect(await runCli(["storage", "list", "--limit", "10", "--prefix", "st_"], { ...stList.io, fetch: mockFetch })).toBe(0);
      expect(stList.out.join("\n")).toContain("st_hello");

      const stUrl = createTestIo(dir, env);
      expect(await runCli(["storage", "url", "st_hello", "--expires", "300"], { ...stUrl.io, fetch: mockFetch })).toBe(0);
      expect(stUrl.out[0]).toContain("storage/files/st_hello?token=sig");

      const stDelete = createTestIo(dir, env);
      expect(await runCli(["storage", "delete", "st_hello", "--json"], { ...stDelete.io, fetch: mockFetch })).toBe(0);
      expect(JSON.parse(stDelete.out.join("\n")).deleted).toBe(true);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("deploy uploads function bundle to self-hosted loopback edge workers and only skips bundling for `andromedus dev`", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-loopback-push-"));
    try {
      expect(await runCli(["init", "--backend", "--project", "self-hosted-app"], createTestIo(dir).io)).toBe(0);

      // 1. Target is a local workerd / self-hosted edge runtime on 127.0.0.1 -> MUST upload bundle to /fn/deploy!
      const edgeCalls: Array<{ method: string; url: string; body?: Record<string, unknown> }> = [];
      const edgeMockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        const body = typeof init?.body === "string" ? (JSON.parse(init.body) as Record<string, unknown>) : undefined;
        edgeCalls.push({ method, url, body });

        if (url === "http://127.0.0.1:8787/healthz" && method === "GET") {
          return new Response(
            JSON.stringify({ ok: true, service: "durango-live", ts: Date.now() }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/fn/deploy") && method === "POST") {
          return new Response(
            JSON.stringify({
              version: "v_edge_1",
              schemaResult: { version: 1, appliedStatements: [], warnings: [], destructiveChanges: [], tables: ["tasks"] },
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        return new Response("not found", { status: 404 });
      };

      const edgeIo = createTestIo(dir, {
        ANDROMEDUS_URL: "http://127.0.0.1:8787",
        ANDROMEDUS_PROJECT: "self-hosted-app",
        ANDROMEDUS_SECRET_KEY: "and_sec_edge",
      });
      expect(await runCli(["deploy", "--json"], { ...edgeIo.io, fetch: edgeMockFetch })).toBe(0);
      const edgeOut = JSON.parse(edgeIo.out.join("\n"));
      expect(edgeOut.ok).toBe(true);
      expect(edgeOut.manifestResult.version).toBe("v_edge_1");
      const deployCall = edgeCalls.find((c) => c.url.endsWith("/fn/deploy"));
      expect(deployCall).toBeDefined();
      expect(typeof deployCall!.body?.bundle).toBe("string");
      expect(String(deployCall!.body?.bundle)).toContain("tasks:list");
      expect(edgeCalls.some((c) => c.url.endsWith("/manifest"))).toBe(false);

      // 2. Target is actual `andromedus dev` on 127.0.0.1 -> skips bundle upload and pushes schema + manifest
      const devCalls: Array<{ method: string; url: string }> = [];
      const devMockFetch = async (input: string | URL | Request, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? "GET";
        devCalls.push({ method, url });

        if (url === "http://127.0.0.1:8788/healthz" && method === "GET") {
          return new Response(
            JSON.stringify({ ok: true, service: "andromedus-dev", mode: "local", project: "self-hosted-app", ts: Date.now() }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/schema/apply") && method === "POST") {
          return new Response(
            JSON.stringify({ version: 1, appliedStatements: [], warnings: [], destructiveChanges: [], tables: ["tasks"] }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        if (url.endsWith("/manifest") && method === "POST") {
          return new Response(
            JSON.stringify({ version: "v_dev_1" }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
        return new Response("not found", { status: 404 });
      };

      const devIo = createTestIo(dir, {
        ANDROMEDUS_URL: "http://127.0.0.1:8788",
        ANDROMEDUS_PROJECT: "self-hosted-app",
        ANDROMEDUS_SECRET_KEY: "and_sec_dev",
      });
      expect(await runCli(["deploy", "--json"], { ...devIo.io, fetch: devMockFetch })).toBe(0);
      expect(devCalls.some((c) => c.url.endsWith("/fn/deploy"))).toBe(false);
      expect(devCalls.some((c) => c.url.endsWith("/schema/apply"))).toBe(true);
      expect(devCalls.some((c) => c.url.endsWith("/manifest"))).toBe(true);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

test("postgres scaffold produces reviewable scoped files offline and refuses overwrite", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "scoped-starter-"));
  try {
    const args = ["postgres", "scaffold", "--table", "notes", "--tenant-column", "team_id", "--schema", "app"];
    const { io } = createTestIo(cwd, { DIRECT_DATABASE_URL: "never-copy-this" });
    expect(await runCli([...args, "--apply"], io)).toBe(1);
    expect(await runCli(args, io)).toBe(0);
    const path = (file: string) => join(cwd, "andromedus-relay", file);
    expect(readFileSync(path("migration.sql"), "utf8")).toContain('ON "app"."notes"');
    const relay = readFileSync(path("relay.mjs"), "utf8");
    expect(relay).toContain('const schema = "app"');
    expect(relay).not.toContain("never-copy-this");
    writeFileSync(path("migration.sql"), "edited");
    expect(await runCli(args, io)).toBe(1);
    expect(readFileSync(path("migration.sql"), "utf8")).toBe("edited");
  } finally { rmSync(cwd, { recursive: true, force: true }); }
});
