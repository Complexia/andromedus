import { test, expect } from "bun:test";
import { mkdtempSync, rmSync, existsSync, symlinkSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createDevStorage } from "./dev-storage.js";
import { runRecovery } from "./recovery.js";
import { createLiveServer } from "./server.js";

test("recovery requires a matched slug and never prints row values or overwrites a branch", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "recovery-"));
  try {
    const output: string[] = [],
      requests: unknown[] = [];
    const io = { cwd, env: {}, stdout: (line: string) => output.push(line), stderr: () => {} };
    const server = createLiveServer({
      url: "https://example.invalid",
      project: "acme",
      secretKey: "test",
      fetch: async (url, init) => {
        expect(String(url)).toEndWith("/v1/projects/acme/recovery");
        const body = JSON.parse(String(init?.body));
        requests.push(body);
        const plan = {
          project: "acme",
          schemaVersion: 1,
          rows: { tasks: 1 },
          point: 2,
          capturedAt: 1000,
          applied: 1,
        };
        if (body.action === "plan") return Response.json(plan);
        return Response.json({
          ...plan,
          schema: {
            version: 1,
            tables: [
              {
                name: "tasks",
                indexes: [],
                columns: [
                  { name: "content", sqlType: "JSON", optional: false, nullable: false },
                  { name: "done", sqlType: "BOOLEAN", optional: false, nullable: false },
                ],
              },
            ],
          },
          tables: { tasks: [{ _id: "a", _creationTime: 1, content: '{"data":"private"}', done: 1 }] },
        });
      },
    });
    const run = (flags: Record<string, string>) => runRecovery("branch", flags, io, server, true);
    const base = { name: "copy", at: "2026-12-20T15:02:01Z" };
    await expect(run({ ...base, confirm: "other" })).rejects.toThrow();
    await expect(run({ ...base, confirm: "acme", name: "../tmp" })).rejects.toThrow();
    await expect(run({ ...base, at: "2026-02-31T00:00:00Z" })).rejects.toThrow();
    expect(requests).toHaveLength(0);
    await run(base);
    expect(requests).toEqual([{ action: "plan", at: Date.parse(base.at) }]);
    const target = join(cwd, ".andromedus/recovery/copy/dev.db");
    expect(existsSync(target)).toBe(false);
    await run({ name: "copy", point: "2", confirm: "acme" });
    expect(output.join("")).not.toContain("private");
    if (process.platform !== "win32") expect(statSync(target).mode & 0o077).toBe(0);
    await expect(run({ ...base, confirm: "acme" })).rejects.toThrow();
    const db = await createDevStorage({ dbPath: target, backend: "sqlite" });
    try {
      expect(db.appGet("tasks", "a")).toEqual({
        _id: "a",
        _creationTime: 1,
        content: { data: "private" },
        done: true,
      });
    } finally {
      db.close();
    }
    if (process.platform !== "win32") {
      rmSync(join(cwd, ".andromedus"), { recursive: true });
      symlinkSync(cwd, join(cwd, ".andromedus"));
      await expect(run({ ...base, confirm: "acme" })).rejects.toThrow("symlink");
    }
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});

test("encrypted archives restore offline and reject corruption, unrelated projects and wrong keys", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "archive-"));
  const { randomBytes } = await import("node:crypto");
  const { readFileSync, writeFileSync } = await import("node:fs");
  const { runCli } = await import("./cli.js");
  try {
    const output: string[] = [],
      errors: string[] = [];
    const key = randomBytes(32).toString("hex");
    const options = { cwd, stdout: (s: string) => output.push(s), stderr: (s: string) => errors.push(s) };
    const archive = async (name: string) => {
      const code = await runCli(
        ["recovery", "archive", "--json", "--point", "5", "--confirm", "acme", "--name", name],
        {
          ...options,
          env: {
            ANDROMEDUS_PROJECT: "acme",
            ANDROMEDUS_SECRET_KEY: randomBytes(32).toString("hex"),
            ANDROMEDUS_BACKUP_KEY: key,
          },
          fetch: async (_, init) => {
            expect(JSON.parse(String(init?.body))).toMatchObject({ action: "branch", point: 5, confirm: "acme" });
            return Response.json({
              project: "acme",
              point: 5,
              capturedAt: 2000,
              applied: 0,
              rows: { tasks: 1 },
              schemaVersion: 2,
              schema: {
                version: 2,
                tables: [
                  {
                    name: "tasks",
                    indexes: [],
                    columns: [{ name: "title", sqlType: "TEXT", optional: false, nullable: false }],
                  },
                ],
              },
              tables: { tasks: [{ _id: "a", _creationTime: 1, title: "confidential contents" }] },
            });
          },
        },
      );
      expect(code).toBe(0);
      return join(cwd, JSON.parse(output.at(-1)!).archive);
    };
    const path = await archive("first");
    const bytes = readFileSync(path);
    expect(bytes.includes("confidential contents")).toBe(false);
    expect(readFileSync(await archive("second")).equals(bytes)).toBe(false);
    let calls = 0;
    const restore = (secret: string, project = "acme") =>
      runCli(["recovery", "restore", "--json", "--archive", path, "--confirm", project, "--name", "recovered"], {
        ...options,
        env: { ANDROMEDUS_BACKUP_KEY: secret },
        fetch: async () => {
          calls++;
          throw new Error();
        },
      });
    expect(await restore("")).not.toBe(0);
    expect(await restore(key, "other")).not.toBe(0);
    expect(await restore(randomBytes(32).toString("hex"))).not.toBe(0);
    writeFileSync(path, bytes.subarray(0, -1));
    expect(await restore(key)).not.toBe(0);
    expect(existsSync(join(cwd, ".andromedus/recovery/recovered"))).toBe(false);
    writeFileSync(path, bytes);
    expect(await restore(key)).toBe(0);
    expect(calls).toBe(0);
    const db = await createDevStorage({ dbPath: join(cwd, JSON.parse(output.at(-1)!).db), backend: "sqlite" });
    try {
      expect(db.appGet("tasks", "a")?.title).toBe("confidential contents");
    } finally {
      db.close();
    }
    const logs = output.concat(errors).join("");
    expect(logs).not.toContain(key);
    expect(logs).not.toContain("confidential contents");
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});
