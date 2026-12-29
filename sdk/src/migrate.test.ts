import { test, expect } from "bun:test";
import {
  mkdtempSync,
  writeFileSync,
  readFileSync,
  rmSync,
  statSync,
} from "node:fs";
import { join } from "node:path";
import { runMigration } from "./migrate.js";
import { migrationPlan } from "./migration-plan.js";

const row = {
  _id: "row1",
  scopeId: "user:local",
  createdBy: "local",
  title: "Personal",
  done: false,
};
const source = {
  tables: { tasks: [row], other: [{ password: "excluded" }] },
  kv: [{ value: "excluded" }],
};
test("migration is offline, maps starter identities and preserves row IDs", async () => {
  const cwd = mkdtempSync(join(process.cwd(), ".migration-"));
  const io = {
    cwd,
    env: {},
    stdout: (s: string) => (output = s),
    stderr: () => {},
  };
  let output = "";
  try {
    writeFileSync(join(cwd, "source.json"), JSON.stringify(source));
    writeFileSync(
      join(cwd, "map.json"),
      JSON.stringify({ "user:local": "destination" }),
    );
    const args = ["--from", "source.json", "--tables", "tasks"];
    await runMigration([...args, "--dry-run"], io);
    expect(JSON.parse(output)).toMatchObject({
      missing: ["user:local"],
      uploaded: false,
      rows: 1,
    });
    const prepare = () =>
      runMigration(
        [
          ...args,
          "--map",
          "map.json",
          "--out",
          "import.json",
          "--project",
          "my-project",
        ],
        io,
      );
    await prepare();
    await expect(prepare()).rejects.toThrow();
    const path = join(cwd, "import.json");
    const raw = readFileSync(path, "utf8");
    expect(raw).not.toContain("excluded");
    if (process.platform !== "win32")
      expect(statSync(path).mode & 0o077).toBe(0);
    const file = JSON.parse(raw);
    expect(migrationPlan(file, ["tasks"], file.mapping).rows.tasks).toEqual([
      { ...row, scopeId: "user:destination", createdBy: "destination" },
    ]);
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});
test("refuse ambiguous or unsafe imports", () => {
  for (const patch of [
    { scopeId: "admin" },
    { scopeId: undefined },
    { token: "key" },
    { title: "and_dp_secret" },
    { payload: { nested: 1 } },
    { 'name"': "" },
  ]) {
    expect(() =>
      migrationPlan(
        { tables: { tasks: [{ ...row, ...patch }] } },
        ["tasks"],
        {},
      ),
    ).toThrow();
  }
  expect(() =>
    migrationPlan({ tables: { tasks: Array(51).fill(row) } }, ["tasks"], {}),
  ).toThrow();
  expect(() =>
    migrationPlan({ tables: { sessions: [row] } }, ["sessions"], {}),
  ).toThrow();
});
