import { test, expect } from "bun:test";
import { mkdtempSync, rmSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { scaffoldBackendProject } from "./codegen.js";
import { startLocalDevServer, writeAndromedusEnvFile } from "./dev-server.js";
import { connectLocal, snapshot } from "./studio-data.js";
import { startStudio } from "./studio.js";
import { createLiveClient } from "./client.js";
import { LocalSession } from "./mcp-local.js";
import { createMcpSession } from "./mcp.js";

test("Studio reads a local backend through a private, read-only session", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "andromedus-studio-"));
  try {
    scaffoldBackendProject(cwd, { access: "organization" });
    const dev = await startLocalDevServer({
      cwd,
      port: 0,
      dbPath: ":memory:",
      persistCredentials: true,
      tickIntervalMs: 0,
    });
    try {
      const { publishableKey, secretKey, signingSecret } = dev.credentials;
      writeAndromedusEnvFile({
        cwd,
        url: dev.url,
        project: dev.project,
        publishableKey,
        secretKey,
        signingSecret,
        mode: "local",
      });
      const local = connectLocal(cwd, dev.url);
      expect(() => connectLocal(cwd, "http://127.0.0.1:1")).toThrow();
      const info = await snapshot(local);
      expect(info.functions).toContainEqual(
        expect.objectContaining({ path: "tasks:list", visibility: "public" }),
      );
      expect(info.schema.tables[0]?.columns.map((c) => c.name)).toContain(
        "title",
      );
      const studio = await startStudio(cwd);
      try {
        const { hash, origin } = new URL(studio.url);
        const token = hash.slice(1);
        const headers = { Authorization: "Bearer " + token };
        const root = await fetch(origin);
        expect(root.headers.get("content-security-policy")).toContain(
          "frame-ancestors 'none'",
        );
        const html = await root.text();
        expect(html).not.toContain(token);
        expect(html).not.toContain(secretKey);
        const url = origin + "/api/overview";
        expect((await fetch(url)).status).toBe(403);
        expect(
          (
            await fetch(url, {
              headers: { ...headers, Origin: "https://example.org" },
            })
          ).status,
        ).toBe(403);
        expect((await fetch(url, { headers, method: "POST" })).status).toBe(
          405,
        );
        const client = createLiveClient({
          url: dev.url,
          project: dev.project,
          publishableKey,
          pingIntervalMs: 0,
        });
        try {
          await new Promise<void>((resolve, reject) => {
            const timeout = setTimeout(
              () => reject(new Error("No local presence")),
              3000,
            );
            client.subscribe("board:1", { onEvent: () => {} });
            client.joinPresence(
              "board:1",
              { private: "Never surface this" },
              (peers) => {
                if (peers.length) {
                  clearTimeout(timeout);
                  resolve();
                }
              },
            );
          });
          const current = await snapshot(local);
          expect(current.subscriptions).toBeGreaterThan(0);
          const topic = current.topics.find((t) => t.topic === "board:1")!;
          const presence = await (
            await fetch(origin + "/api/presence?key=" + topic.key, { headers })
          ).text();
          expect(JSON.parse(presence).sessions).toHaveLength(1);
          expect(presence).not.toContain("Never surface this");
        } finally {
          client.disconnect();
        }
        const send = createMcpSession(
          false,
          async () => ({}),
          new (class extends LocalSession {
            override connection() {
              return local;
            }
          })(cwd),
          true,
        );
        await send(
          JSON.stringify({ id: 1, method: "initialize", jsonrpc: "2.0" }),
        );
        const call = async (name: string, args = {}) =>
          JSON.stringify(
            await send(
              JSON.stringify({
                id: 1,
                method: "tools/call",
                jsonrpc: "2.0",
                params: { name, arguments: args },
              }),
            ),
          );
        const input = { title: "Confidential", roomId: "room" };
        const create = { identity: "alice", path: "tasks:create", input };
        expect(await call("run_query", create)).toContain("isError");
        expect(await call("run_mutation", create)).toContain("resultKind");
        expect(await call("run_mutation", { ...create, input: {} })).toContain(
          "isError",
        );
        const list = (identity: string) =>
          call("run_query", {
            path: "tasks:list",
            identity,
            input: { roomId: "room" },
          });
        const result = await list("alex");
        expect(
          JSON.parse(JSON.parse(result).result.content[0].text).itemCount,
        ).toBe(1);
        expect(result).not.toContain("Confidential");
        expect(
          JSON.parse(JSON.parse(await list("bob")).result.content[0].text)
            .itemCount,
        ).toBe(0);
        for (const identity of ["anonymous", "guest"]) {
          expect(await list(identity)).toContain("isError");
          expect(await call("run_mutation", { ...create, identity })).toContain(
            "isError",
          );
        }
        const overview = await (await fetch(url, { headers })).text();
        expect(overview).not.toContain("Confidential");
        expect(overview).not.toContain(secretKey);
        const failure = JSON.parse(overview).calls.find(
          (c: { status: string }) => c.status === "error",
        );
        expect(failure?.id).toBeTruthy();
        expect(await call("explain_failure", { id: failure.id })).toContain(
          "suggestedFix",
        );
        for (const name of [
          "inspect_project",
          "inspect_permissions",
          "diagnose_local",
          "inspect_usage",
          "get_schema",
          "list_functions",
          "get_local_errors",
        ]) {
          const res = await call(name);
          expect(res).not.toContain("isError");
          expect(res).not.toContain(secretKey);
          expect(res).not.toContain("Confidential");
          expect(res).not.toContain("alice");
        }
        const rows = origin + "/api/rows?table=";
        expect((await fetch(rows + "unknown", { headers })).ok).toBe(false);
        expect(
          await (await fetch(rows + "tasks", { headers })).text(),
        ).toContain("Confidential");
        expect(
          await call("run_mutation", {
            ...create,
            input: { ...input, title: "Bearer private" },
          }),
        ).toContain("resultKind");
        const redacted = await (
          await fetch(rows + "tasks", { headers })
        ).text();
        expect(redacted).toContain("[hidden]");
        expect(redacted).not.toContain("Bearer private");
      } finally {
        await studio.close();
      }
      const env = join(cwd, ".env.local");
      writeFileSync(
        env,
        readFileSync(env, "utf8").replaceAll(dev.url, "https://example.org"),
      );
      expect(() => connectLocal(cwd)).toThrow();
    } finally {
      await dev.close();
    }
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}, 15000);

test("MCP verification returns actionable checks even when verification fails", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "andromedus-verify-"));
  try {
    writeFileSync(
      join(cwd, "package.json"),
      JSON.stringify({ scripts: { "private-script": "secret" } }),
    );
    const send = createMcpSession(
      false,
      async () => ({}),
      new LocalSession(cwd),
      true,
    );
    await send(JSON.stringify({ id: 1, jsonrpc: "2.0", method: "initialize" }));
    const result = JSON.stringify(
      await send(
        JSON.stringify({
          id: 2,
          jsonrpc: "2.0",
          method: "tools/call",
          params: { name: "verify_application", arguments: {} },
        }),
      ),
    );
    expect(result).toContain("BACKEND_MISSING");
    expect(result).not.toContain("private-script");
    expect(result).not.toContain(cwd);
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}, 10000);
