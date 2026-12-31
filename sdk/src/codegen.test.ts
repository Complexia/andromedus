import { describe, expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  DEFAULT_FUNCTIONS_DIR,
  canResolveProjectSdk,
  discoverFunctionFiles,
  generateCodegenFiles,
  resolveFunctionsDir,
  runCodegen,
  scaffoldBackendProject,
} from "./codegen.js";

function withTempDir<T>(fn: (dir: string) => T): T {
  const dir = mkdtempSync(join(tmpdir(), "andromedus-codegen-"));
  try {
    return fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

describe("andromedus codegen", () => {
  test("SDK lookup follows hoisted workspace links and checks required exports", () => {
    withTempDir((root) => {
      const cwd = join(root, "apps", "game");
      const sdk = join(root, "packages", "sdk");
      mkdirSync(cwd, { recursive: true });
      mkdirSync(sdk, { recursive: true });
      mkdirSync(join(root, "node_modules"));
      writeFileSync(join(sdk, "package.json"), JSON.stringify({
        name: "andromedus", exports: { ".": "./index.js", "./values": "./index.js" },
      }));
      writeFileSync(join(sdk, "index.js"), "export {};");
      symlinkSync(sdk, join(root, "node_modules", "andromedus"), "junction");
      expect(canResolveProjectSdk(cwd, ["andromedus", "andromedus/values"])).toBe(true);
      expect(canResolveProjectSdk(cwd, ["andromedus/values", "andromedus/server"])).toBe(false);
    });
  });

  test("resolveFunctionsDir auto-detects andromedus/, live/, and explicit configuredDir", () => {
    withTempDir((cwd) => {
      expect(DEFAULT_FUNCTIONS_DIR).toBe("andromedus");
      expect(resolveFunctionsDir(cwd)).toBeNull();

      // Empty `andromedus/` directory should NOT be treated as a backend dir
      mkdirSync(join(cwd, "andromedus"), { recursive: true });
      expect(resolveFunctionsDir(cwd)).toBeNull();

      // Fallback `live/` with a TS file is detected
      mkdirSync(join(cwd, "live"), { recursive: true });
      writeFileSync(join(cwd, "live", "tasks.ts"), "export const x = 1;\n");
      expect(resolveFunctionsDir(cwd)).toBe(join(cwd, "live"));

      // Once `andromedus/` has schema.ts, it takes precedence over `live/`
      writeFileSync(join(cwd, "andromedus", "schema.ts"), "export default {};\n");
      expect(resolveFunctionsDir(cwd)).toBe(join(cwd, "andromedus"));

      // Explicit configuredDir works
      mkdirSync(join(cwd, "custom-fn"), { recursive: true });
      expect(resolveFunctionsDir(cwd, "custom-fn")).toBe(join(cwd, "custom-fn"));
      expect(resolveFunctionsDir(cwd, "missing-dir")).toBeNull();
    });
  });

  test("discoverFunctionFiles skips ignored files/dirs and sorts modules deterministically", () => {
    withTempDir((cwd) => {
      const fnDir = join(cwd, "andromedus");
      mkdirSync(join(fnDir, "ai"), { recursive: true });
      mkdirSync(join(fnDir, "_generated"), { recursive: true });
      mkdirSync(join(fnDir, "node_modules", "pkg"), { recursive: true });
      mkdirSync(join(fnDir, ".hidden"), { recursive: true });

      writeFileSync(join(fnDir, "schema.ts"), "");
      writeFileSync(join(fnDir, "http.ts"), "");
      writeFileSync(join(fnDir, "crons.ts"), "");
      writeFileSync(join(fnDir, "tasks.ts"), "");
      writeFileSync(join(fnDir, "tasks.test.ts"), "");
      writeFileSync(join(fnDir, "tasks.spec.ts"), "");
      writeFileSync(join(fnDir, "types.d.ts"), "");
      writeFileSync(join(fnDir, "ai", "summarize.ts"), "");
      writeFileSync(join(fnDir, "ai", "123-chat.ts"), "");
      writeFileSync(join(fnDir, "_generated", "api.ts"), "");
      writeFileSync(join(fnDir, "node_modules", "pkg", "index.js"), "");
      writeFileSync(join(fnDir, ".hidden", "secret.ts"), "");

      const discovered = discoverFunctionFiles(fnDir);
      expect(discovered.schemaFile).toBe("schema.ts");
      expect(discovered.httpFile).toBe("http.ts");
      expect(discovered.cronsFile).toBe("crons.ts");
      expect(discovered.modules.map((m) => m.modulePath)).toEqual([
        "ai/123-chat",
        "ai/summarize",
        "tasks",
      ]);
      expect(discovered.modules.map((m) => m.relPath)).toEqual([
        "ai/123-chat.ts",
        "ai/summarize.ts",
        "tasks.ts",
      ]);
      expect(discovered.modules.map((m) => m.importIdent)).toEqual([
        "ai_123_chat",
        "ai_summarize",
        "tasks",
      ]);
    });
  });

  test("generateCodegenFiles produces deterministic dataModel, server, and api files with and without schema", () => {
    withTempDir((cwd) => {
      const fnDir = join(cwd, "andromedus");
      mkdirSync(join(fnDir, "ai"), { recursive: true });
      writeFileSync(join(fnDir, "tasks.ts"), "");
      writeFileSync(join(fnDir, "ai", "summarize.ts"), "");

      // Without schema.ts
      const noSchemaFiles = generateCodegenFiles(fnDir);
      expect(Object.keys(noSchemaFiles).sort()).toEqual([
        "_generated/api.ts",
        "_generated/dataModel.ts",
        "_generated/server.ts",
      ]);
      expect(noSchemaFiles["_generated/dataModel.ts"]).toContain("export type DataModel = GenericDataModel;");
      expect(noSchemaFiles["_generated/server.ts"]).toContain("createFunctionBuilders<DataModel>()");
      expect(noSchemaFiles["_generated/api.ts"]).toContain('import type * as ai_summarize from "../ai/summarize";');
      expect(noSchemaFiles["_generated/api.ts"]).toContain('"ai/summarize": typeof ai_summarize;');
      expect(noSchemaFiles["_generated/api.ts"]).toContain('export const api: FilterApi<typeof fullApi, "public"> = anyApi as any;');
      expect(noSchemaFiles["_generated/api.ts"]).toContain('export const internal: FilterApi<typeof fullApi, "internal"> = anyApi as any;');

      // With schema.ts and `.js` importExtension
      writeFileSync(join(fnDir, "schema.ts"), "");
      const withSchemaFiles = generateCodegenFiles(fnDir, { importExtension: ".js" });
      expect(withSchemaFiles["_generated/dataModel.ts"]).toContain('import type schema from "../schema.js";');
      expect(withSchemaFiles["_generated/dataModel.ts"]).toContain("export type DataModel = DataModelFromSchema<typeof schema>;");
      expect(withSchemaFiles["_generated/server.ts"]).toContain('import type { DataModel } from "./dataModel.js";');
      expect(withSchemaFiles["_generated/api.ts"]).toContain('import type * as tasks from "../tasks.js";');
    });
  });

  test("runCodegen supports check mode and skips unchanged writes", () => {
    withTempDir((cwd) => {
      const fnDir = join(cwd, "andromedus");
      mkdirSync(fnDir, { recursive: true });
      writeFileSync(join(fnDir, "schema.ts"), "export default {};\n");
      writeFileSync(join(fnDir, "tasks.ts"), "export const ok = true;\n");

      const checkBefore = runCodegen(fnDir, { check: true });
      expect(checkBefore.upToDate).toBe(false);
      expect(checkBefore.changedFiles).toHaveLength(3);
      expect(existsSync(join(fnDir, "_generated"))).toBe(false);

      const firstWrite = runCodegen(fnDir);
      expect(firstWrite.upToDate).toBe(false);
      expect(firstWrite.changedFiles).toHaveLength(3);
      expect(firstWrite.hasSchema).toBe(true);
      expect(firstWrite.moduleCount).toBe(1);

      const checkAfter = runCodegen(fnDir, { check: true });
      expect(checkAfter.upToDate).toBe(true);
      expect(checkAfter.changedFiles).toEqual([]);

      // Running again writes 0 files
      const secondWrite = runCodegen(fnDir);
      expect(secondWrite.upToDate).toBe(true);
      expect(secondWrite.changedFiles).toEqual([]);
    });
  });

  test("scaffoldBackendProject creates starter schema.ts, tasks.ts, and _generated/*", () => {
    withTempDir((cwd) => {
      const res = scaffoldBackendProject(cwd);
      expect(res.functionsDir).toBe(join(cwd, "andromedus"));
      expect(res.createdFiles).toContain("schema.ts");
      expect(res.createdFiles).toContain("tasks.ts");
      expect(res.createdFiles).toContain("_generated/api.ts");
      expect(res.createdFiles).toContain("_generated/dataModel.ts");
      expect(res.createdFiles).toContain("_generated/server.ts");
      expect(res.skippedFiles).toEqual([]);

      const schemaSrc = readFileSync(join(res.functionsDir, "schema.ts"), "utf8");
      expect(schemaSrc).toContain("defineSchema");
      expect(schemaSrc).toContain('index("by_room", ["roomId"])');

      const tasksSrc = readFileSync(join(res.functionsDir, "tasks.ts"), "utf8");
      expect(tasksSrc).toContain("./_generated/server");
      expect(tasksSrc).toContain("export const list = query(");
      expect(tasksSrc).toContain("export const create = mutation(");
      expect(tasksSrc).toContain("export const toggle = mutation(");
      expect(tasksSrc).toContain("export const remove = mutation(");

      // Second call without force skips existing files
      const res2 = scaffoldBackendProject(cwd);
      expect(res2.createdFiles).toEqual([]);
      expect(res2.skippedFiles).toContain("schema.ts");
      expect(res2.skippedFiles).toContain("tasks.ts");
    });
  });
});
