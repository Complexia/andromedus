import { describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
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

  test("prints help and version cleanly", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cli-"));
    try {
      const h = createTestIo(dir);
      expect(await runCli(["--help"], h.io)).toBe(0);
      const helpText = h.out.join("\n");
      expect(helpText).toContain("andromedus v0.2.2");
      expect(helpText).toContain("dev --cloud");
      expect(helpText).toContain("claim [token]");
      expect(helpText).toContain("state incr <key> [delta] [--by <n>] [--shard <key>]");
      expect(helpText).toContain("Console & API keys: https://andromedus.dev");

      const v = createTestIo(dir);
      expect(await runCli(["-v"], v.io)).toBe(0);
      expect(v.out).toEqual(["0.2.2"]);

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
