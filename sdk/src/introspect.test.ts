import { test, expect } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { runIntrospect } from "./introspect.js";
import type { CliIo } from "./cli.js";

const notes = [
  { relation: "notes", column_name: "note_id", data_type: "int4", pk: true, nullable: false },
  { relation: "notes", column_name: "body", data_type: "text", pk: false, nullable: true },
  { relation: "audit", column_name: "data", data_type: "jsonb", pk: false, nullable: true },
];

test("Postgres introspection emits validators and opt-in outbox SQL for single-key tables only", async () => {
  const cwd = mkdtempSync(join(tmpdir(), "andromedus-introspect-"));
  const url = "postgres://mock.invalid/db";
  const output: string[] = [];
  const io: CliIo = { cwd, env: { PG_URL: url }, stdout: text => output.push(text), stderr: () => {} };
  const options = { env: "PG_URL", tables: "notes,audit", schema: "app" };
  const read = async (connection: string, schema: string, names: string) => {
    expect([connection, schema, names]).toEqual([url, "app", "notes,audit"]);
    return notes;
  };
  try {
    await runIntrospect({ ...options, "dry-run": true }, io, true, read);
    expect(existsSync(join(cwd,"andromedus"))).toBe(false);
    await runIntrospect(options, io, true, read);
    const result = JSON.parse(output[1]!);
    expect(result.captured).toEqual(["notes"]);
    expect(result.warnings[0]).toContain("audit");
    const schema = readFileSync(result.files[0], "utf8");
    const sql = readFileSync(result.files[1], "utf8");
    expect(schema).toContain('"body": v.nullable(v.string())');
    expect(sql).toContain('ON "app"."notes"');
    expect(sql).toContain("v_after->>'note_id'");
    expect(sql).not.toContain('ON "app"."audit"');
    expect(schema + sql + output.join("")).not.toContain(url);
    await expect(runIntrospect(options, io, false, async () => notes.slice(1))).rejects.toThrow("overwrite");
    await expect(runIntrospect(options, io, false, async () => { throw new Error(url); })).rejects.not.toThrow(url);
    await expect(runIntrospect({ ...options, schema: "x;DROP" }, io, false, read)).rejects.toThrow("schema");
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});
