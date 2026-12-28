import { afterEach, expect, test } from "bun:test";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runCli } from "./cli.js";
import { detectProject } from "./project.js";

const cleanup: string[] = [];
afterEach(() => {
  for (const dir of cleanup.splice(0))
    rmSync(dir, { recursive: true, force: true });
});

function setup() {
  const cwd = mkdtempSync(join(tmpdir(), "andromedus-existing-"));
  cleanup.push(cwd);
  const file = (name: string) => join(cwd, name);
  const read = (name: string) => readFileSync(file(name), "utf8");
  const save = (name: string, content: string) =>
    writeFileSync(file(name), content);
  const cli = async (...args: string[]) => {
    let output = "",
      error = "";
    const status = await runCli([...args, "--json"], {
      cwd,
      env: {},
      stdout: (value) => (output += value),
      stderr: (value) => (error += value),
    });
    return {
      status,
      error,
      output,
      data: output ? JSON.parse(output) : undefined,
    };
  };
  save(
    "package.json",
    JSON.stringify({
      dependencies: { next: "15", react: "19", pg: "8", "next-auth": "4" },
      scripts: { dev: "do-not-run" },
    }),
  );
  return { cwd, file, save, read, cli };
}

test("detection and dry runs preserve an existing app and keep its provider", async () => {
  const { cwd, cli, save, read } = setup();
  const original = read("package.json");
  save("pnpm-lock.yaml", "");
  const result = await cli("init", "--detect");
  expect(result.status).toBe(0);
  expect(result.data.project).toMatchObject({
    frameworks: ["Next.js", "React"],
    manager: "pnpm",
    db: ["pg"],
    auth: ["next-auth"],
  });
  expect((await cli("add", "database", "--dry-run")).data.files).toContain(
    "andromedus/schema.ts",
  );
  expect((await cli("add", "realtime", "--dry-run")).status).toBe(0);
  expect(readdirSync(cwd).sort()).toEqual(["package.json", "pnpm-lock.yaml"]);
  for (const item of ["database", "auth", "realtime", "storage"]) {
    expect((await cli("add", item)).status).toBe(0);
    expect((await cli("add", item)).status).toBe(1);
  }
  expect(read("andromedus-realtime.mjs")).toContain(
    "process.env.NEXT_PUBLIC_ANDROMEDUS_URL",
  );
  expect(read("andromedus/tasks.ts")).toContain(
    'requireAccess(ctx, "private")',
  );
  expect(read("andromedus/exports.ts")).toContain('access:"signed"');
  expect(read("tests/andromedus.test.mjs")).toContain("assert.rejects");
  expect(read("package.json")).toEqual(original);
});

test("add rejects path traversal and linked directories before scaffolding", async () => {
  const { file, save, cli } = setup();
  save("andromedus.json", '{"functionsDir":"../outside"}');
  expect((await cli("add", "storage")).status).toBe(1);
  rmSync(file("andromedus.json"));
  mkdirSync(file("other"));
  symlinkSync(file("other"), file("tests"), "dir");
  expect((await cli("add", "database")).status).toBe(1);
  expect(existsSync(file("andromedus"))).toBe(false);
  expect(readdirSync(file("other"))).toEqual([]);
});

test("template choices, mobile detection and handoff avoid credentials", async () => {
  const { cwd, cli, save, file } = setup();
  save(
    "package.json",
    '{"dependencies":{"expo":"1","react":"19"},"scripts":{"dev":"do-not-share"}}',
  );
  expect(detectProject(cwd).frameworks).toContain("Expo");
  expect((await cli("add", "auth")).status).toBe(1);
  expect((await cli("templates")).data.templates).toHaveLength(10);
  expect(
    (await cli("create", "sample", "--template", "saas", "--access", "public"))
      .status,
  ).toBe(1);
  expect(existsSync(file("sample"))).toBe(false);
  save(".env.local", "ANDROMEDUS_SECRET_KEY=do-not-share");
  await cli("add", "database");
  const result = await cli("handoff");
  expect(result.data.access).toBe("private");
  expect(result.output).not.toContain("do-not-share");
  expect(result.output).not.toContain(cwd);
});

test("doctor can only regenerate types explicitly, verify reports failures and schema changes", async () => {
  const { cli, save, file, read } = setup();
  await cli("add", "database");
  mkdirSync(file("node_modules/andromedus"), { recursive: true });
  save("node_modules/andromedus/package.json", "{}");
  const api = "andromedus/_generated/api.ts";
  const original = read(api);
  save(api, "// stale");
  const first = await cli("doctor", "--local");
  expect(first.status).toBe(1);
  expect(first.data.findings[0].code).toBe("STALE_GENERATED_API");
  expect(read(api)).toBe("// stale");
  const fix = await cli("doctor", "--local", "--fix");
  expect(fix.data.fixed).toContain("_generated/api.ts");
  expect(read(api)).toEqual(original);
  const inspect = await cli("inspect");
  expect(inspect.data.schema.tables.tasks).toBeDefined();
  expect((await cli("explain", "tasks:toggle")).data.function.kind).toBe(
    "mutation",
  );
  expect((await cli("explain", "missing:fn")).status).toBe(1);
  const prior = inspect.data.schema;
  prior.tables.removed = { ...prior.tables.tasks, name: "removed" };
  save("baseline.json", JSON.stringify(prior));
  rmSync(file("tests"), { recursive: true });
  const verify = await cli("verify", "--baseline", "baseline.json");
  expect(verify.status).toBe(1);
  expect(
    verify.data.findings.map((item: { code: string }) => item.code),
  ).toEqual(expect.arrayContaining(["SCHEMA_CHANGE", "NO_TESTS"]));
});
