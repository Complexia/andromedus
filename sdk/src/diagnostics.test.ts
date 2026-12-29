import { test, expect } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCli } from "./cli.js";
import { diagnosticsReport } from "./diagnostics.js";
import { createMcpSession } from "./mcp.js";

const data = {
  ok: true,
  project: "demo",
  token: "PRIVATE",
  logs: [{ id: 3, ok: false, ts: 21, durationMs: 1250, status: 403, kind: "PRIVATE", detail: "PRIVATE" }],
  forecast: { alert: "near", operationCents: 81, limitCents: 100, customer: "PRIVATE" },
};
test("diagnostic MCP access never enables production mutations or returns arbitrary log fields", async () => {
  const calls: string[][] = [];
  const session = createMcpSession(
    false,
    async (argv) => {
      calls.push(argv);
      return data;
    },
    undefined,
    false,
    false,
    true,
  );
  const send = (method: string, params: object = {}) =>
    session(JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }));
  await send("initialize");
  const tools = JSON.stringify(await send("tools/list"));
  expect(tools).toContain("diagnose_production");
  expect(tools).not.toContain("deploy_application");
  for (const name of ["rollback_release", "request_owner_approval", "deploy_application"])
    expect(await send("tools/call", { name, arguments: {} })).toHaveProperty("error");
  const reply = JSON.stringify(await send("tools/call", { name: "diagnose_production", arguments: {} }));
  expect(reply).toContain("membership");
  expect(reply).toContain("operations limit");
  expect(reply).not.toContain("PRIVATE");
  expect(calls).toEqual([["diagnostics", "--production"]]);
  expect(diagnosticsReport({ logs: [] }).ok).toBe(false);
  expect(diagnosticsReport({ forecast: data.forecast }).failed).toBeNull();
});
test("diagnostics verify the project binding and never include raw log data", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "diagnostics-"));
  try {
    const projectId = randomUUID();
    const env = { ANDROMEDUS_DEPLOY_TOKEN: "and_cli_" + "a".repeat(43) };
    const auth = {
      projectId,
      ownerId: "owner",
      mode: "production",
      url: "https://api.andromedus.dev",
      project: "demo",
      hostedOrigin: "https://demo.durango.run",
      access: "private",
      providers: ["email"],
      secretKey: "and_dp_" + "0".repeat(64),
      publishableKey: "and_pub_" + "1".repeat(32),
      expiresAt: new Date(Date.now() + 60000).toISOString(),
    };
    for (const match of [true, false]) {
      let output = "";
      const result = await runCli(["diagnostics", "--production", "--json"], {
        cwd,
        env,
        stdout: (line) => {
          output = line;
        },
        fetch: async (url) =>
          Response.json(
            String(url).endsWith("/session") ? auth : { ...data, projectId: match ? projectId : randomUUID() },
          ),
      });
      expect(result).toBe(match ? 0 : 1);
      expect(JSON.parse(output)).toMatchObject(
        match ? { failed: 1, ok: true } : { ok: false, code: "WRONG_TARGET" },
      );
      expect(output).not.toContain("PRIVATE");
    }
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});
test("configured schema comparisons refuse unavailable or absent remote baselines", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "baseline-"));
  try {
    const stdout = () => {};
    const stderr = () => {};
    await runCli(["init", "--backend", "--project", "demo"], { cwd, stdout, stderr, env: {} });
    for (const command of ["check", "diff"]) {
      for (const status of [200, 403]) {
        let calls = 0;
        const exit = await runCli(["schema", command, "--json"], {
          cwd,
          stdout,
          stderr,
          env: { ANDROMEDUS_PROJECT: "demo", ANDROMEDUS_SECRET_KEY: "and_sec_test" },
          fetch: async () => {
            calls++;
            return Response.json({ version: 4, snapshot: null }, { status });
          },
        });
        expect(calls).toBe(1);
        expect(exit).toBe(1);
      }
    }
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});
