// Zero-dependency TypeScript codegen & project scaffolder for Andromedus backend functions.

import { existsSync, mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { isAbsolute, join, posix, resolve } from "node:path";
import type { AccessMode } from "./access.js";

export const DEFAULT_FUNCTIONS_DIR = "andromedus";

const SOURCE_EXTENSIONS = [".ts", ".tsx", ".js", ".mjs"] as const;
const SPECIAL_EXTENSIONS = [".ts", ".js", ".mjs"] as const;
const SKIP_DIRS = new Set(["_generated", "node_modules"]);

const JS_RESERVED_WORDS = new Set([
  "await",
  "break",
  "case",
  "catch",
  "class",
  "const",
  "continue",
  "debugger",
  "default",
  "delete",
  "do",
  "else",
  "enum",
  "export",
  "extends",
  "false",
  "finally",
  "for",
  "function",
  "if",
  "implements",
  "import",
  "in",
  "instanceof",
  "interface",
  "let",
  "new",
  "null",
  "package",
  "private",
  "protected",
  "public",
  "return",
  "static",
  "super",
  "switch",
  "this",
  "throw",
  "true",
  "try",
  "typeof",
  "var",
  "void",
  "while",
  "with",
  "yield",
  "api",
  "internal",
  "fullApi",
  "anyApi",
]);

export interface DiscoveredModule {
  /** POSIX-style path relative to `functionsDir`, e.g. `"ai/summarize.ts"`. */
  relPath: string;
  /** Extensionless POSIX module path, e.g. `"ai/summarize"`. */
  modulePath: string;
  /** Deterministic, valid TypeScript identifier for `import type * as <ident>`. */
  importIdent: string;
}

export interface DiscoveredFunctionFiles {
  schemaFile: string | null;
  httpFile: string | null;
  cronsFile: string | null;
  modules: DiscoveredModule[];
}

export interface CodegenOptions {
  /** When `true`, compares generated output against disk without writing. */
  check?: boolean;
  /** Import specifier extension in generated files (`""` default, or `".js"` for strict NodeNext). */
  importExtension?: "" | ".js";
}

export interface CodegenResult {
  dir: string;
  files: string[];
  changedFiles: string[];
  upToDate: boolean;
  moduleCount: number;
  hasSchema: boolean;
}

export interface ScaffoldBackendProjectOptions {
  /** Select a protected task partition. Explicit backend-only scaffolds default to the shared demo. */
  access?: AccessMode;
  /** Relative or absolute functions directory (default `"andromedus"`). */
  dir?: string;
  /** Overwrite existing starter files if present (default `false`). */
  force?: boolean;
}

export interface ScaffoldBackendProjectResult {
  functionsDir: string;
  createdFiles: string[];
  skippedFiles: string[];
}

function isDirectory(dirPath: string): boolean {
  try {
    return statSync(dirPath).isDirectory();
  } catch {
    return false;
  }
}

function isIgnoredSourceFile(fileName: string): boolean {
  if (fileName.startsWith(".")) return true;
  if (fileName.endsWith(".d.ts") || fileName.endsWith(".d.mts") || fileName.endsWith(".d.cts")) {
    return true;
  }
  if (/\.test\.[^.]+$/i.test(fileName) || /\.spec\.[^.]+$/i.test(fileName)) {
    return true;
  }
  return false;
}

function hasSourceExtension(fileName: string): boolean {
  return SOURCE_EXTENSIONS.some((ext) => fileName.endsWith(ext));
}

function stripSourceExtension(relPath: string): string {
  for (const ext of SOURCE_EXTENSIONS) {
    if (relPath.endsWith(ext)) {
      return relPath.slice(0, -ext.length);
    }
  }
  return relPath;
}

function directoryHasBackendSources(dir: string): boolean {
  if (!isDirectory(dir)) return false;
  const discovered = discoverFunctionFiles(dir);
  return (
    discovered.schemaFile !== null ||
    discovered.httpFile !== null ||
    discovered.cronsFile !== null ||
    discovered.modules.length > 0
  );
}

// Bun may resolve missing packages from its global cache, even when a
// Compute worker cannot import them. Check the project's lookup paths first
// so a hoisted or linked workspace install still takes precedence.
export function canResolveProjectSdk(cwd: string, imports: readonly string[]): boolean {
  try {
    const req = createRequire(resolve(cwd, "package.json"));
    if (process.versions.bun) {
      const paths = req.resolve.paths("andromedus");
      if (!paths?.some(dir => existsSync(join(dir, "andromedus", "package.json")))) return false;
    }
    for (const specifier of imports) req.resolve(specifier);
    return true;
  } catch {
    return false;
  }
}

/**
 * Resolve the project's Andromedus backend functions directory.
 *
 * - When `configuredDir` is provided, resolves it against `cwd` and returns it if it exists.
 * - Otherwise checks `<cwd>/andromedus`, then `<cwd>/live`, returning the first directory
 *   that exists and contains at least one `.ts`/`.tsx`/`.js`/`.mjs` source or `schema.ts`.
 */
export function resolveFunctionsDir(cwd: string, configuredDir?: string): string | null {
  const root = resolve(cwd);
  if (configuredDir !== undefined && configuredDir.trim().length > 0) {
    const candidate = isAbsolute(configuredDir)
      ? resolve(configuredDir)
      : resolve(root, configuredDir);
    return isDirectory(candidate) ? candidate : null;
  }

  for (const dirName of [DEFAULT_FUNCTIONS_DIR, "live"]) {
    const candidate = join(root, dirName);
    if (directoryHasBackendSources(candidate)) {
      return candidate;
    }
  }
  return null;
}

function toImportIdent(modulePath: string, used: Set<string>): string {
  let ident = modulePath.replace(/[^A-Za-z0-9_$]+/g, "_").replace(/^_+|_+$/g, "");
  if (!ident) ident = "mod";
  if (/^[0-9]/.test(ident) || JS_RESERVED_WORDS.has(ident)) {
    ident = `_${ident}`;
  }
  let candidate = ident;
  let suffix = 2;
  while (used.has(candidate)) {
    candidate = `${ident}_${suffix}`;
    suffix += 1;
  }
  used.add(candidate);
  return candidate;
}

function findSpecialFile(functionsDir: string, baseName: "schema" | "http" | "crons"): string | null {
  for (const ext of SPECIAL_EXTENSIONS) {
    const fileName = `${baseName}${ext}`;
    const full = join(functionsDir, fileName);
    if (existsSync(full)) {
      try {
        if (statSync(full).isFile()) {
          return fileName;
        }
      } catch {
        // Ignore race
      }
    }
  }
  return null;
}

/**
 * Recursively discover `schema`, `http`, `crons`, and function module files under `functionsDir`.
 */
export function discoverFunctionFiles(functionsDir: string): DiscoveredFunctionFiles {
  const root = resolve(functionsDir);
  if (!isDirectory(root)) {
    return { schemaFile: null, httpFile: null, cronsFile: null, modules: [] };
  }

  const schemaFile = findSpecialFile(root, "schema");
  const httpFile = findSpecialFile(root, "http");
  const cronsFile = findSpecialFile(root, "crons");
  const specialRootNames = new Set(
    [
      ...SPECIAL_EXTENSIONS.map((ext) => `schema${ext}`),
      ...SPECIAL_EXTENSIONS.map((ext) => `http${ext}`),
      ...SPECIAL_EXTENSIONS.map((ext) => `crons${ext}`),
    ],
  );

  const rawModules: Array<{ relPath: string; modulePath: string }> = [];

  const walk = (absDir: string, relPrefix: string) => {
    const entries = readdirSync(absDir, { withFileTypes: true }).sort((a, b) =>
      a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
    );

    for (const entry of entries) {
      if (entry.name.startsWith(".")) continue;
      if (entry.isDirectory()) {
        if (SKIP_DIRS.has(entry.name)) continue;
        const nextRel = relPrefix ? posix.join(relPrefix, entry.name) : entry.name;
        walk(join(absDir, entry.name), nextRel);
        continue;
      }
      if (!entry.isFile()) continue;
      if (isIgnoredSourceFile(entry.name)) continue;
      if (!hasSourceExtension(entry.name)) continue;

      const relPath = relPrefix ? posix.join(relPrefix, entry.name) : entry.name;
      if (!relPrefix && specialRootNames.has(entry.name)) {
        continue;
      }

      const modulePath = stripSourceExtension(relPath);
      rawModules.push({ relPath, modulePath });
    }
  };

  walk(root, "");

  rawModules.sort((a, b) =>
    a.modulePath < b.modulePath
      ? -1
      : a.modulePath > b.modulePath
        ? 1
        : a.relPath < b.relPath
          ? -1
          : a.relPath > b.relPath
            ? 1
            : 0,
  );

  const usedIdents = new Set<string>();
  const modules: DiscoveredModule[] = rawModules.map((m) => ({
    relPath: m.relPath,
    modulePath: m.modulePath,
    importIdent: toImportIdent(m.modulePath, usedIdents),
  }));

  return {
    schemaFile,
    httpFile,
    cronsFile,
    modules,
  };
}

function formatImportTarget(baseSpecifier: string, relSourceFile: string | null, ext: "" | ".js"): string {
  if (relSourceFile && relSourceFile.endsWith(".mjs")) {
    return `${baseSpecifier}.mjs`;
  }
  return `${baseSpecifier}${ext}`;
}

/**
 * Generate deterministic TypeScript files for `<functionsDir>/_generated/*`.
 */
export function generateCodegenFiles(
  functionsDir: string,
  opts?: { importExtension?: "" | ".js" },
): Record<string, string> {
  const ext: "" | ".js" = opts?.importExtension ?? "";
  const discovered = discoverFunctionFiles(functionsDir);
  const header = [
    "/* eslint-disable */",
    "// Generated by `andromedus codegen`. Do not edit by hand.",
    "",
  ].join("\n");

  // 1. _generated/dataModel.ts
  let dataModelContent: string;
  if (discovered.schemaFile) {
    const schemaTarget = formatImportTarget("../schema", discovered.schemaFile, ext);
    dataModelContent = [
      header,
      `import type {`,
      `  DataModelFromSchema,`,
      `  Doc as GenericDoc,`,
      `  GenericDataModel,`,
      `  Id as GenericId,`,
      `  TableNamesInDataModel,`,
      `} from "andromedus/schema";`,
      `import type schema from "${schemaTarget}";`,
      ``,
      `export type DataModel = DataModelFromSchema<typeof schema>;`,
      `export type TableNames = TableNamesInDataModel<DataModel>;`,
      `export type Doc<TableName extends TableNames> = GenericDoc<DataModel, TableName>;`,
      `export type Id<TableName extends TableNames> = GenericId<TableName>;`,
      `export type { GenericDataModel };`,
      ``,
    ].join("\n");
  } else {
    dataModelContent = [
      header,
      `import type {`,
      `  DataModelFromSchema,`,
      `  Doc as GenericDoc,`,
      `  GenericDataModel,`,
      `  Id as GenericId,`,
      `  TableNamesInDataModel,`,
      `} from "andromedus/schema";`,
      ``,
      `export type DataModel = GenericDataModel;`,
      `export type TableNames = TableNamesInDataModel<DataModel>;`,
      `export type Doc<TableName extends TableNames> = GenericDoc<DataModel, TableName>;`,
      `export type Id<TableName extends TableNames> = GenericId<TableName>;`,
      `export type { DataModelFromSchema };`,
      ``,
    ].join("\n");
  }

  // 2. _generated/server.ts
  const serverContent = [
    header,
    `import { createFunctionBuilders } from "andromedus/server";`,
    `import type { DataModel } from "./dataModel${ext}";`,
    ``,
    `const builders = createFunctionBuilders<DataModel>();`,
    ``,
    `export const query = builders.query;`,
    `export const mutation = builders.mutation;`,
    `export const action = builders.action;`,
    `export const compute = builders.compute;`,
    `export const internalCompute = builders.internalCompute;`,
    `export const httpAction = builders.httpAction;`,
    `export const internalQuery = builders.internalQuery;`,
    `export const internalMutation = builders.internalMutation;`,
    `export const internalAction = builders.internalAction;`,
    `export const defineQueue = builders.defineQueue;`,
    `export const defineWorkflow = builders.defineWorkflow;`,
    ``,
  ].join("\n");

  // 3. _generated/api.ts
  const apiLines: string[] = [
    header,
    `import { anyApi, type ApiFromModules, type FilterApi } from "andromedus/functions";`,
  ];

  for (const mod of discovered.modules) {
    const target = formatImportTarget(`../${mod.modulePath}`, mod.relPath, ext);
    apiLines.push(`import type * as ${mod.importIdent} from "${target}";`);
  }

  apiLines.push("");
  if (discovered.modules.length === 0) {
    apiLines.push(`declare const fullApi: ApiFromModules<Record<string, never>>;`);
  } else {
    apiLines.push(`declare const fullApi: ApiFromModules<{`);
    for (const mod of discovered.modules) {
      apiLines.push(`  ${JSON.stringify(mod.modulePath)}: typeof ${mod.importIdent};`);
    }
    apiLines.push(`}>;`);
  }

  apiLines.push("");
  apiLines.push(`export const api: FilterApi<typeof fullApi, "public"> = anyApi as any;`);
  apiLines.push(`export const internal: FilterApi<typeof fullApi, "internal"> = anyApi as any;`);
  apiLines.push("");

  return {
    "_generated/dataModel.ts": dataModelContent,
    "_generated/server.ts": serverContent,
    "_generated/api.ts": apiLines.join("\n"),
  };
}

/**
 * Run codegen for `functionsDir`, writing only files whose content changed (unless `check: true`).
 */
export function runCodegen(functionsDir: string, opts?: CodegenOptions): CodegenResult {
  const dir = resolve(functionsDir);
  const discovered = discoverFunctionFiles(dir);
  const generated = generateCodegenFiles(dir, {
    importExtension: opts?.importExtension,
  });

  const files = Object.keys(generated).sort();
  const changedFiles: string[] = [];

  for (const relPath of files) {
    const content = generated[relPath]!;
    const absPath = join(dir, relPath);
    let existing: string | null = null;
    if (existsSync(absPath)) {
      try {
        existing = readFileSync(absPath, "utf8");
      } catch {
        existing = null;
      }
    }

    if (existing !== content) {
      changedFiles.push(relPath);
      if (!opts?.check) {
        mkdirSync(join(dir, "_generated"), { recursive: true });
        writeFileSync(absPath, content, "utf8");
      }
    }
  }

  return {
    dir,
    files,
    changedFiles,
    upToDate: changedFiles.length === 0,
    moduleCount: discovered.modules.length,
    hasSchema: discovered.schemaFile !== null,
  };
}

function starterFiles(access: AccessMode): Array<[string, string]> {
  const secure = access !== "public";
  const check = `requireAccess(ctx, ${JSON.stringify(access)})`;
  const schema = `import { defineSchema, defineTable } from "andromedus/schema";
import { v } from "andromedus/values";

export default defineSchema({
  tasks: defineTable({
    title: v.string(),
    done: v.boolean(),
    createdBy: ${secure ? "v.string(),\n    scopeId: v.string()," : "v.optional(v.string()),"}
    roomId: v.string(),
  }).index("by_room", [${secure ? '"scopeId", ' : ""}"roomId"]),
});
`;

  const tasks = `${secure ? 'import { requireAccess, requireRow } from "andromedus/access";\n' : ""}import { v } from "andromedus/values";
import { mutation, query } from "./_generated/server";

export const list = query({
  args: { roomId: v.string() },
  handler: async (ctx, { roomId }) => {
    ${secure ? "const { scopeId } = " + check + ";\n    " : ""}return ctx.db
      .query("tasks")
      .withIndex("by_room", (q) => q.${secure ? 'eq("scopeId", scopeId).' : ""}eq("roomId", roomId))
      .order("desc", "_creationTime")
      .collect();
  },
});

export const create = mutation({
  args: { title: v.string(), roomId: v.string() },
  handler: async (ctx, { title, roomId }) => {
    ${secure ? "const { scopeId, userId } = " + check + ";" : "const user = ctx.auth.getUser();"}
    const id = await ctx.db.insert("tasks", {
      title,
      done: false,
      roomId,
      ${secure ? "scopeId,\n      createdBy: userId," : "...(user ? { createdBy: user.id } : {}),"}
    });
    return id;
  },
});

export const toggle = mutation({
  args: { id: v.id("tasks") },
  handler: async (ctx, { id }) => {
    ${secure ? `const { scopeId } = ${check};
    const task = requireRow(scopeId, await ctx.db.get("tasks", id));` :
    `const task = await ctx.db.get("tasks", id);
    if (!task) return null;`}
    const nextDone = !task.done;
    await ctx.db.patch("tasks", id, { done: nextDone });
    return { _id: id, done: nextDone };
  },
});

export const remove = mutation({
  args: { id: v.id("tasks") },
  handler: async (ctx, { id }) => {
    ${secure ? `const { scopeId } = ${check};
    requireRow(scopeId, await ctx.db.get("tasks", id));
    ` : ""}return ctx.db.delete("tasks", id);
  },
});
`;
  return [["schema.ts", schema], ["tasks.ts", tasks]];
}

/**
 * Scaffold a starter Andromedus backend project (`schema.ts`, `tasks.ts`, and `_generated/*`).
 */
export function scaffoldBackendProject(
  cwd: string,
  opts?: ScaffoldBackendProjectOptions,
): ScaffoldBackendProjectResult {
  const dirArg = opts?.dir ?? DEFAULT_FUNCTIONS_DIR;
  const functionsDir = isAbsolute(dirArg) ? resolve(dirArg) : resolve(cwd, dirArg);
  const force = opts?.force ?? false;

  mkdirSync(functionsDir, { recursive: true });

  const createdFiles: string[] = [];
  const skippedFiles: string[] = [];

  for (const [relPath, content] of starterFiles(opts?.access ?? "public")) {
    const absPath = join(functionsDir, relPath);
    if (existsSync(absPath) && !force) {
      skippedFiles.push(relPath);
      continue;
    }
    writeFileSync(absPath, content, "utf8");
    createdFiles.push(relPath);
  }

  const codegen = runCodegen(functionsDir);
  for (const relPath of codegen.files) {
    if (codegen.changedFiles.includes(relPath)) {
      createdFiles.push(relPath);
    } else {
      skippedFiles.push(relPath);
    }
  }

  return {
    functionsDir,
    createdFiles,
    skippedFiles,
  };
}
