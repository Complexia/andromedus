import { describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs, runCli } from "./cli.js";

function createTestIo(cwd: string, env: Record<string, string | undefined> = {}) {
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
    },
  };
}

describe("andromedus CLI", () => {
  test("parses positional arguments and flags", () => {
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
  });

  test("prints help and version cleanly", async () => {
    const dir = mkdtempSync(join(tmpdir(), "andromedus-cli-"));
    try {
      const h = createTestIo(dir);
      expect(await runCli(["--help"], h.io)).toBe(0);
      expect(h.out.join("\n")).toContain("andromedus v0.1.1");

      const v = createTestIo(dir);
      expect(await runCli(["-v"], v.io)).toBe(0);
      expect(v.out).toEqual(["0.1.1"]);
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
});
